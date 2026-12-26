package s3

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/OpenListTeam/OpenList/v4/drivers/local"
	"github.com/OpenListTeam/OpenList/v4/internal/conf"
	"github.com/OpenListTeam/OpenList/v4/internal/db"
	"github.com/OpenListTeam/OpenList/v4/internal/driver"
	"github.com/OpenListTeam/OpenList/v4/internal/model"
	"github.com/OpenListTeam/OpenList/v4/internal/op"
)

func (b *s3Backend) getPersistedMetaForTest(fp string) (*model.S3ObjectMeta, error) {
	return db.GetS3ObjectMeta(fp)
}

func TestMarshalUnmarshalS3MetaSnapshotAndTamperDetection(t *testing.T) {
	rows := []model.S3ObjectMeta{
		{Path: "/z/b.txt", ETag: `"222"`, Size: 20, RemoteHash: "gcid:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"},
		{Path: "/a/a.txt", ETag: `"111"`, Size: 10, RemoteHash: "gcid:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"},
	}

	gz, recSHA, fileSHA, fileGCID, err := MarshalS3MetaSnapshot(rows, 7)
	if err != nil {
		t.Fatalf("MarshalS3MetaSnapshot: %v", err)
	}
	if recSHA == "" || fileSHA == "" || len(fileGCID) != 40 {
		t.Fatalf("unexpected hashes: recSHA=%q fileSHA=%q fileGCID=%q", recSHA, fileSHA, fileGCID)
	}

	snap, decoded, err := UnmarshalAndVerifyS3MetaSnapshot(gz)
	if err != nil {
		t.Fatalf("UnmarshalAndVerifyS3MetaSnapshot: %v", err)
	}
	if snap.Revision != 7 || len(decoded) != 2 || decoded[0].Path != "/a/a.txt" || decoded[1].Path != "/z/b.txt" {
		t.Fatalf("decoded = (%+v, %+v)", snap, decoded)
	}

	// Tamper with a record without updating records_sha256 -> must fail verification.
	snap.Records[0].ETag = `"tampered"`
	badJSON, _ := json.Marshal(snap)
	var badBuf bytes.Buffer
	gw := gzip.NewWriter(&badBuf)
	_, _ = gw.Write(badJSON)
	_ = gw.Close()
	if _, _, err := UnmarshalAndVerifyS3MetaSnapshot(badBuf.Bytes()); err == nil {
		t.Fatal("expected tampered snapshot to fail SHA-256 verification")
	}
}

func TestS3MetaBackupSyncWipeAndAutoRestore(t *testing.T) {
	ctx := context.Background()
	b, _ := setupMultipartBackend(t)

	// Clear any rows left by earlier tests in shared in-memory DB.
	if err := db.ReplaceAllS3ObjectMeta(nil); err != nil {
		t.Fatal(err)
	}

	// Mount a separate storage outside the S3 bucket to hold the metadata snapshot.
	backupRoot := t.TempDir()
	backupMount := "/" + sanitizeTestName(t.Name()) + "_meta"
	addition, _ := json.Marshal(struct {
		RootFolderPath string `json:"root_folder_path"`
	}{RootFolderPath: backupRoot})
	storageID, err := op.CreateStorage(ctx, model.Storage{
		Driver:    "Local",
		MountPath: backupMount,
		Addition:  string(addition),
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = op.DeleteStorageById(ctx, storageID) })

	// Upload two files through S3 so metadata is populated.
	if _, err := b.PutObject(ctx, "mp", "one.txt", map[string]string{"X-Amz-Meta-Mtime": "111"}, strings.NewReader("first"), 5); err != nil {
		t.Fatal(err)
	}
	if _, err := b.PutObject(ctx, "mp", "dir/two.txt", map[string]string{"X-Amz-Meta-Mtime": "222"}, strings.NewReader("second"), 6); err != nil {
		t.Fatal(err)
	}

	backupPath := backupMount + "/snapshots/s3_meta.json.gz"
	mgr := newS3MetaBackupManager(conf.S3MetaBackup{
		Enable:          true,
		Path:            backupPath,
		DebounceSeconds: 1,
		MaxIntervalSec:  2,
		AutoRestore:     true,
	})
	if err := mgr.SyncNow(ctx); err != nil {
		t.Fatalf("SyncNow: %+v", err)
	}

	// Snapshot file must exist on the backup storage outside the S3 bucket.
	snapOnDisk := filepath.Join(backupRoot, "snapshots", "s3_meta.json.gz")
	if info, err := os.Stat(snapOnDisk); err != nil || info.Size() == 0 {
		t.Fatalf("expected snapshot file on disk: info=%v err=%v", info, err)
	}

	// MaybeAutoRestore must NOT overwrite when DB is non-empty.
	if _, restored, err := mgr.MaybeAutoRestore(ctx); err != nil || restored {
		t.Fatalf("MaybeAutoRestore on non-empty DB = (restored=%v, err=%v), want (false, nil)", restored, err)
	}

	// Simulate total DB loss (wipe table), then auto-restore from cloud snapshot.
	if err := db.ReplaceAllS3ObjectMeta(nil); err != nil {
		t.Fatal(err)
	}
	n, restored, err := mgr.MaybeAutoRestore(ctx)
	if err != nil || !restored || n != 2 {
		t.Fatalf("MaybeAutoRestore on empty DB = (n=%d, restored=%v, err=%v), want (2, true, nil)", n, restored, err)
	}

	// Fresh backend reads restored ETags and user metadata seamlessly.
	restarted := newBackend().(*s3Backend)
	head1, err := restarted.HeadObject(ctx, "mp", "one.txt")
	if err != nil {
		t.Fatal(err)
	}
	if head1.ETag != md5Quoted("first") || head1.Metadata["X-Amz-Meta-Mtime"] != "111" {
		t.Fatalf("restored one.txt head = ETag:%q meta:%#v", head1.ETag, head1.Metadata)
	}
	head2, err := restarted.HeadObject(ctx, "mp", "dir/two.txt")
	if err != nil {
		t.Fatal(err)
	}
	if head2.ETag != md5Quoted("second") || head2.Metadata["X-Amz-Meta-Mtime"] != "222" {
		t.Fatalf("restored dir/two.txt head = ETag:%q meta:%#v", head2.ETag, head2.Metadata)
	}

	// Test debounced background sync triggers automatically after NotifyChanged.
	mgr2 := newS3MetaBackupManager(conf.S3MetaBackup{
		Enable:          true,
		Path:            backupMount + "/debounced/s3_meta.json.gz",
		DebounceSeconds: 1,
		MaxIntervalSec:  2,
		AutoRestore:     false,
	})
	mgr2.Start(ctx)
	t.Cleanup(func() { mgr2.Stop() })

	mgr2.NotifyChanged()
	mgr2.NotifyChanged()

	debouncedDisk := filepath.Join(backupRoot, "debounced", "s3_meta.json.gz")
	deadline := time.Now().Add(4 * time.Second)
	for time.Now().Before(deadline) {
		if _, err := os.Stat(debouncedDisk); err == nil {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("debounced backup did not create %s within timeout", debouncedDisk)
}

type pauseOnLinkDriver struct {
	local.Local
	entered chan struct{}
	release chan struct{}
}

func (d *pauseOnLinkDriver) Config() driver.Config {
	c := d.Local.Config()
	c.Name = "TestPauseOnLinkDriver"
	return c
}

func (d *pauseOnLinkDriver) Link(ctx context.Context, file model.Obj, args model.LinkArgs) (*model.Link, error) {
	select {
	case d.entered <- struct{}{}:
	default:
	}
	<-d.release
	return d.Local.Link(ctx, file, args)
}

func TestS3MetaAutoRestorePreservesConcurrentWrites(t *testing.T) {
	ctx := context.Background()
	b, _ := setupMultipartBackend(t)
	if err := db.ReplaceAllS3ObjectMeta(nil); err != nil {
		t.Fatal(err)
	}

	entered := make(chan struct{}, 1)
	release := make(chan struct{})
	op.RegisterDriver(func() driver.Driver {
		return &pauseOnLinkDriver{entered: entered, release: release}
	})

	backupRoot := t.TempDir()
	backupMount := "/" + sanitizeTestName(t.Name()) + "_backup"
	addition, _ := json.Marshal(struct {
		RootFolderPath string `json:"root_folder_path"`
		Thumbnail      bool   `json:"thumbnail"`
	}{RootFolderPath: backupRoot, Thumbnail: false})
	if _, err := op.CreateStorage(ctx, model.Storage{
		Driver:    "TestPauseOnLinkDriver",
		MountPath: backupMount,
		Addition:  string(addition),
	}); err != nil {
		t.Fatalf("create backup storage: %+v", err)
	}

	// Populate initial records and back them up to cloud snapshot.
	if _, err := b.PutObject(ctx, "mp", "old.txt", map[string]string{"X-Amz-Meta-Tag": "from-snap"}, strings.NewReader("old"), 3); err != nil {
		t.Fatal(err)
	}
	if _, err := b.PutObject(ctx, "mp", "overwrite.txt", map[string]string{"X-Amz-Meta-Tag": "v1"}, strings.NewReader("v1"), 2); err != nil {
		t.Fatal(err)
	}
	if _, err := b.PutObject(ctx, "mp", "gone.txt", map[string]string{"X-Amz-Meta-Tag": "doomed"}, strings.NewReader("bye"), 3); err != nil {
		t.Fatal(err)
	}
	mgr := newS3MetaBackupManager(conf.S3MetaBackup{
		Enable:      true,
		Path:        backupMount + "/snap.json.gz",
		AutoRestore: true,
	})
	b.metaBackup = mgr
	b.onMetaChanged = mgr.NotifyChanged
	if err := mgr.SyncNow(ctx); err != nil {
		t.Fatalf("initial SyncNow: %v", err)
	}

	// Wipe local DB and start MaybeAutoRestore (pauses mid-download inside Link).
	if err := db.ReplaceAllS3ObjectMeta(nil); err != nil {
		t.Fatal(err)
	}
	mgr.setRestorePending(true)

	doneCh := make(chan error, 1)
	go func() {
		_, _, err := mgr.MaybeAutoRestore(ctx)
		doneCh <- err
	}()

	<-entered

	// Perform concurrent mutations while snapshot download is paused:
	// 1. Insert a brand-new key
	if _, err := b.PutObject(ctx, "mp", "new.txt", map[string]string{"X-Amz-Meta-Tag": "concurrent"}, strings.NewReader("brand-new"), 9); err != nil {
		close(release)
		t.Fatalf("concurrent PutObject new.txt: %v", err)
	}
	// 2. Overwrite an existing snapshot key with newer content/metadata
	if _, err := b.PutObject(ctx, "mp", "overwrite.txt", map[string]string{"X-Amz-Meta-Tag": "v2"}, strings.NewReader("v2-updated"), 10); err != nil {
		close(release)
		t.Fatalf("concurrent PutObject overwrite.txt: %v", err)
	}
	// 3. Delete an existing snapshot key
	if _, err := b.DeleteObject(ctx, "mp", "gone.txt"); err != nil {
		close(release)
		t.Fatalf("concurrent DeleteObject gone.txt: %v", err)
	}

	// Resume snapshot download and wait for auto-restore to finish.
	close(release)
	if err := <-doneCh; err != nil {
		t.Fatalf("MaybeAutoRestore: %v", err)
	}

	// Unmodified snapshot record must be restored.
	hOld, err := b.HeadObject(ctx, "mp", "old.txt")
	if err != nil || hOld.ETag != md5Quoted("old") || hOld.Metadata["X-Amz-Meta-Tag"] != "from-snap" {
		t.Fatalf("old.txt after merge restore = (%+v, %v)", hOld, err)
	}
	// Concurrent new key must be preserved.
	hNew, err := b.HeadObject(ctx, "mp", "new.txt")
	if err != nil || hNew.ETag != md5Quoted("brand-new") || hNew.Metadata["X-Amz-Meta-Tag"] != "concurrent" {
		t.Fatalf("concurrently written new.txt lost during auto-restore: (%+v, %v)", hNew, err)
	}
	// Concurrent overwrite must win over stale snapshot row.
	hOver, err := b.HeadObject(ctx, "mp", "overwrite.txt")
	if err != nil || hOver.ETag != md5Quoted("v2-updated") || hOver.Metadata["X-Amz-Meta-Tag"] != "v2" {
		t.Fatalf("concurrently overwritten overwrite.txt clobbered by snapshot: (%+v, %v)", hOver, err)
	}
	// Concurrent delete must NOT be resurrected into s3_object_meta.
	gonePath := "/" + sanitizeTestName(t.Name()) + "/gone.txt"
	if meta, err := db.GetS3ObjectMeta(gonePath); err == nil && meta != nil {
		t.Fatalf("concurrently deleted gone.txt was resurrected in DB: %+v", meta)
	}
}

func TestMarshalS3MetaSnapshotEnforcesSizeLimits(t *testing.T) {
	prevUncomp := maxS3MetaSnapshotUncompressed
	prevComp := maxS3MetaSnapshotCompressed
	t.Cleanup(func() {
		maxS3MetaSnapshotUncompressed = prevUncomp
		maxS3MetaSnapshotCompressed = prevComp
	})

	bigMeta := `{"X-Amz-Meta-Pad":"` + strings.Repeat("A", 4096) + `"}`
	rows := []model.S3ObjectMeta{
		{Path: "/b/1.txt", ETag: `"1"`, MetadataJSON: bigMeta, Size: 1, UpdatedAt: time.Now().UTC()},
	}

	// Uncompressed limit exceeded (even though gzip would compress 4KB of 'A's to <100 bytes).
	maxS3MetaSnapshotUncompressed = 512
	if _, _, _, _, err := MarshalS3MetaSnapshot(rows, 1); err == nil {
		t.Fatal("expected MarshalS3MetaSnapshot to reject snapshot exceeding uncompressed size limit")
	}

	// Compressed limit exceeded.
	maxS3MetaSnapshotUncompressed = prevUncomp
	maxS3MetaSnapshotCompressed = 16
	if _, _, _, _, err := MarshalS3MetaSnapshot(rows, 1); err == nil {
		t.Fatal("expected MarshalS3MetaSnapshot to reject snapshot exceeding compressed size limit")
	}
}
