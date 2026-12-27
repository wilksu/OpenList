package s3

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/OpenListTeam/OpenList/v4/drivers/local"
	"github.com/OpenListTeam/OpenList/v4/internal/conf"
	"github.com/OpenListTeam/OpenList/v4/internal/db"
	"github.com/OpenListTeam/OpenList/v4/internal/driver"
	"github.com/OpenListTeam/OpenList/v4/internal/errs"
	"github.com/OpenListTeam/OpenList/v4/internal/model"
)

func TestMarshalUnmarshalS3MetaSnapshotAndTamperDetection(t *testing.T) {
	rows := []model.S3ObjectMeta{
		{Path: "/z/b.txt", ETag: `"222"`, Size: 20, RemoteHash: "gcid:" + strings.Repeat("b", 40)},
		{Path: "/a/a.txt", ETag: `"111"`, Size: 10, RemoteHash: "gcid:" + strings.Repeat("a", 40)},
	}

	gz, recSHA, fileSHA, fileGCID, err := MarshalS3MetaSnapshot(rows, 7)
	if err != nil || recSHA == "" || fileSHA == "" || len(fileGCID) != 40 {
		t.Fatalf("MarshalS3MetaSnapshot = (rec=%q file=%q gcid=%q err=%v)", recSHA, fileSHA, fileGCID, err)
	}

	snap, decoded, err := UnmarshalAndVerifyS3MetaSnapshot(gz)
	if err != nil || snap.Revision != 7 || len(decoded) != 2 || decoded[0].Path != "/a/a.txt" || decoded[1].Path != "/z/b.txt" {
		t.Fatalf("UnmarshalAndVerifyS3MetaSnapshot = (%+v, %+v, %v)", snap, decoded, err)
	}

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
	if err := db.ReplaceAllS3ObjectMeta(nil); err != nil {
		t.Fatal(err)
	}

	backupMount := "/" + sanitizeTestName(t.Name()) + "_meta"
	backupRoot := mountLocalStorage(t, "Local", backupMount, true)

	if _, err := b.PutObject(ctx, "mp", "one.txt", map[string]string{"X-Amz-Meta-Mtime": "111"}, strings.NewReader("first"), 5); err != nil {
		t.Fatal(err)
	}
	if _, err := b.PutObject(ctx, "mp", "dir/two.txt", map[string]string{"X-Amz-Meta-Mtime": "222"}, strings.NewReader("second"), 6); err != nil {
		t.Fatal(err)
	}

	mgr := newS3MetaBackupManager(conf.S3MetaBackup{
		Enable: true, Path: backupMount + "/snapshots/s3_meta.json.gz",
		DebounceSeconds: 1, MaxIntervalSec: 2, AutoRestore: true,
	})
	if err := mgr.SyncNow(ctx); err != nil {
		t.Fatalf("SyncNow: %+v", err)
	}
	if info, err := os.Stat(filepath.Join(backupRoot, "snapshots", "s3_meta.json.gz")); err != nil || info.Size() == 0 {
		t.Fatalf("expected snapshot file on disk: info=%v err=%v", info, err)
	}
	if _, restored, err := mgr.MaybeAutoRestore(ctx); err != nil || restored {
		t.Fatalf("MaybeAutoRestore on non-empty DB = (restored=%v, err=%v), want (false, nil)", restored, err)
	}

	if err := db.ReplaceAllS3ObjectMeta(nil); err != nil {
		t.Fatal(err)
	}
	if n, restored, err := mgr.MaybeAutoRestore(ctx); err != nil || !restored || n != 2 {
		t.Fatalf("MaybeAutoRestore on empty DB = (n=%d, restored=%v, err=%v), want (2, true, nil)", n, restored, err)
	}

	restarted := newBackend().(*s3Backend)
	if h, err := restarted.HeadObject(ctx, "mp", "one.txt"); err != nil || h.ETag != md5Quoted("first") || h.Metadata["X-Amz-Meta-Mtime"] != "111" {
		t.Fatalf("restored one.txt = (%+v, %v)", h, err)
	}
	if h, err := restarted.HeadObject(ctx, "mp", "dir/two.txt"); err != nil || h.ETag != md5Quoted("second") || h.Metadata["X-Amz-Meta-Mtime"] != "222" {
		t.Fatalf("restored dir/two.txt = (%+v, %v)", h, err)
	}

	mgr2 := newS3MetaBackupManager(conf.S3MetaBackup{
		Enable: true, Path: backupMount + "/debounced/s3_meta.json.gz",
		DebounceSeconds: 1, MaxIntervalSec: 2,
	})
	mgr2.Start(ctx)
	t.Cleanup(mgr2.Stop)
	mgr2.NotifyChanged()
	mgr2.NotifyChanged()

	debouncedDisk := filepath.Join(backupRoot, "debounced", "s3_meta.json.gz")
	for deadline := time.Now().Add(4 * time.Second); time.Now().Before(deadline); time.Sleep(50 * time.Millisecond) {
		if _, err := os.Stat(debouncedDisk); err == nil {
			return
		}
	}
	t.Fatalf("debounced backup did not create %s within timeout", debouncedDisk)
}

func TestS3MetaAutoRestorePreservesConcurrentWrites(t *testing.T) {
	ctx := context.Background()
	b, _ := setupMultipartBackend(t)
	if err := db.ReplaceAllS3ObjectMeta(nil); err != nil {
		t.Fatal(err)
	}

	var armed atomic.Bool
	entered, release := make(chan struct{}, 1), make(chan struct{})
	backupMount, _ := mountHookStorage(t, "TestPauseOnLinkDriver", "_backup", localDriverHooks{
		link: func(ctx context.Context, d *local.Local, file model.Obj, args model.LinkArgs) (*model.Link, error) {
			if armed.Load() {
				select {
				case entered <- struct{}{}:
				default:
				}
				<-release
			}
			return d.Link(ctx, file, args)
		},
	})

	for _, obj := range [][3]string{
		{"old.txt", "from-snap", "old"},
		{"overwrite.txt", "v1", "v1"},
		{"gone.txt", "doomed", "bye"},
	} {
		if _, err := b.PutObject(ctx, "mp", obj[0], map[string]string{"X-Amz-Meta-Tag": obj[1]}, strings.NewReader(obj[2]), int64(len(obj[2]))); err != nil {
			t.Fatal(err)
		}
	}
	mgr := newS3MetaBackupManager(conf.S3MetaBackup{Enable: true, Path: backupMount + "/snap.json.gz", AutoRestore: true})
	b.metaBackup = mgr
	b.onMetaChanged = mgr.NotifyChanged
	if err := mgr.SyncNow(ctx); err != nil {
		t.Fatalf("initial SyncNow: %v", err)
	}

	if err := db.ReplaceAllS3ObjectMeta(nil); err != nil {
		t.Fatal(err)
	}
	armed.Store(true)
	mgr.setRestorePending(true)

	doneCh := make(chan error, 1)
	go func() { _, _, err := mgr.MaybeAutoRestore(ctx); doneCh <- err }()
	<-entered

	if _, err := b.PutObject(ctx, "mp", "new.txt", map[string]string{"X-Amz-Meta-Tag": "concurrent"}, strings.NewReader("brand-new"), 9); err != nil {
		close(release)
		t.Fatalf("concurrent PutObject new.txt: %v", err)
	}
	if _, err := b.PutObject(ctx, "mp", "overwrite.txt", map[string]string{"X-Amz-Meta-Tag": "v2"}, strings.NewReader("v2-updated"), 10); err != nil {
		close(release)
		t.Fatalf("concurrent PutObject overwrite.txt: %v", err)
	}
	if _, err := b.DeleteObject(ctx, "mp", "gone.txt"); err != nil {
		close(release)
		t.Fatalf("concurrent DeleteObject gone.txt: %v", err)
	}

	close(release)
	if err := <-doneCh; err != nil {
		t.Fatalf("MaybeAutoRestore: %v", err)
	}

	for _, want := range [][3]string{
		{"old.txt", "old", "from-snap"},
		{"new.txt", "brand-new", "concurrent"},
		{"overwrite.txt", "v2-updated", "v2"},
	} {
		h, err := b.HeadObject(ctx, "mp", want[0])
		if err != nil || h.ETag != md5Quoted(want[1]) || h.Metadata["X-Amz-Meta-Tag"] != want[2] {
			t.Fatalf("%s after merge restore = (%+v, %v)", want[0], h, err)
		}
	}
	if meta, err := db.GetS3ObjectMeta("/" + sanitizeTestName(t.Name()) + "/gone.txt"); err == nil && meta != nil {
		t.Fatalf("concurrently deleted gone.txt was resurrected in DB: %+v", meta)
	}
}

func TestMarshalS3MetaSnapshotEnforcesSizeLimits(t *testing.T) {
	prevUncomp, prevComp := maxS3MetaSnapshotUncompressed, maxS3MetaSnapshotCompressed
	t.Cleanup(func() {
		maxS3MetaSnapshotUncompressed = prevUncomp
		maxS3MetaSnapshotCompressed = prevComp
	})

	rows := []model.S3ObjectMeta{{
		Path: "/b/1.txt", ETag: `"1"`,
		MetadataJSON: `{"X-Amz-Meta-Pad":"` + strings.Repeat("A", 4096) + `"}`,
		Size:         1, UpdatedAt: time.Now().UTC(),
	}}

	maxS3MetaSnapshotUncompressed = 512
	if _, _, _, _, err := MarshalS3MetaSnapshot(rows, 1); err == nil {
		t.Fatal("expected MarshalS3MetaSnapshot to reject snapshot exceeding uncompressed size limit")
	}
	maxS3MetaSnapshotUncompressed = prevUncomp
	maxS3MetaSnapshotCompressed = 16
	if _, _, _, _, err := MarshalS3MetaSnapshot(rows, 1); err == nil {
		t.Fatal("expected MarshalS3MetaSnapshot to reject snapshot exceeding compressed size limit")
	}
}

func TestS3MetaAutoRestoreRetryWithConcurrentPutPreservesCloudHistory(t *testing.T) {
	ctx := context.Background()
	b, _ := setupMultipartBackend(t)
	if err := db.ReplaceAllS3ObjectMeta(nil); err != nil {
		t.Fatal(err)
	}

	prevBackoff, prevAttempts, prevTimeout := defaultMetaBackupRestoreBackoff, defaultMetaBackupRestoreAttempts, defaultMetaBackupRestoreTimeout
	defaultMetaBackupRestoreBackoff = 50 * time.Millisecond
	defaultMetaBackupRestoreAttempts = 3
	defaultMetaBackupRestoreTimeout = 5 * time.Second
	t.Cleanup(func() {
		defaultMetaBackupRestoreBackoff = prevBackoff
		defaultMetaBackupRestoreAttempts = prevAttempts
		defaultMetaBackupRestoreTimeout = prevTimeout
	})

	var calls atomic.Int64
	firstFailed, allowSecond := make(chan struct{}, 1), make(chan struct{})
	backupMount, backupRoot := mountHookStorage(t, "TestFailFirstLinkDriver", "_backup", localDriverHooks{
		link: func(ctx context.Context, d *local.Local, file model.Obj, args model.LinkArgs) (*model.Link, error) {
			if calls.Add(1) == 1 {
				select {
				case firstFailed <- struct{}{}:
				default:
				}
				return nil, context.DeadlineExceeded
			}
			<-allowSecond
			return d.Link(ctx, file, args)
		},
	})

	if _, err := b.PutObject(ctx, "mp", "history.txt", map[string]string{"X-Amz-Meta-Tag": "hist"}, strings.NewReader("historical-data"), 15); err != nil {
		t.Fatal(err)
	}
	rows, err := db.ListAllS3ObjectMeta()
	if err != nil {
		t.Fatal(err)
	}
	gzSeed, _, _, _, err := MarshalS3MetaSnapshot(rows, 1)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(backupRoot, "snap.json.gz"), gzSeed, 0o644); err != nil {
		t.Fatal(err)
	}

	if err := db.ReplaceAllS3ObjectMeta(nil); err != nil {
		t.Fatal(err)
	}
	conf.SendStoragesLoadedSignal()

	mgr := newS3MetaBackupManager(conf.S3MetaBackup{
		Enable: true, Path: backupMount + "/snap.json.gz",
		DebounceSeconds: 1, MaxIntervalSec: 2, AutoRestore: true,
	})
	b.metaBackup = mgr
	b.onMetaChanged = mgr.NotifyChanged
	mgr.Start(ctx)
	t.Cleanup(mgr.Stop)

	<-firstFailed
	if _, err := b.PutObject(ctx, "mp", "fresh.txt", map[string]string{"X-Amz-Meta-Tag": "new"}, strings.NewReader("fresh-upload"), 12); err != nil {
		close(allowSecond)
		t.Fatalf("concurrent PutObject during backoff: %v", err)
	}
	if err := mgr.SyncNow(ctx); err != errMetaBackupRestorePending {
		close(allowSecond)
		t.Fatalf("SyncNow during restore backoff err = %v, want errMetaBackupRestorePending", err)
	}

	close(allowSecond)
	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline) && mgr.isRestorePending(); time.Sleep(20 * time.Millisecond) {
	}
	if mgr.isRestorePending() {
		t.Fatal("auto-restore did not complete after second attempt was released")
	}

	if h, err := b.HeadObject(ctx, "mp", "history.txt"); err != nil || h.ETag != md5Quoted("historical-data") || h.Metadata["X-Amz-Meta-Tag"] != "hist" {
		t.Fatalf("history.txt missing after retry restore: (%+v, %v)", h, err)
	}
	if h, err := b.HeadObject(ctx, "mp", "fresh.txt"); err != nil || h.ETag != md5Quoted("fresh-upload") || h.Metadata["X-Amz-Meta-Tag"] != "new" {
		t.Fatalf("fresh.txt missing after retry restore: (%+v, %v)", h, err)
	}

	if err := mgr.SyncNow(ctx); err != nil {
		t.Fatalf("post-restore SyncNow: %v", err)
	}
	cloudBytes, err := os.ReadFile(filepath.Join(backupRoot, "snap.json.gz"))
	if err != nil {
		t.Fatalf("read final cloud snapshot: %v", err)
	}
	if _, cloudRecs, err := UnmarshalAndVerifyS3MetaSnapshot(cloudBytes); err != nil || len(cloudRecs) != 2 {
		t.Fatalf("final cloud snapshot = (%d, %v), want 2 records", len(cloudRecs), err)
	}
}

func TestS3MetaBackupSyncNowRejectsCorruptWriteBehindTempCacheAndPreservesOldSnapshot(t *testing.T) {
	ctx := context.Background()
	b, _ := setupMultipartBackend(t)
	if err := db.ReplaceAllS3ObjectMeta(nil); err != nil {
		t.Fatal(err)
	}

	var corruptPut atomic.Bool
	backupMount, backupRoot := mountHookStorage(t, "TestCorruptPutCachedDriver", "_corrupt", localDriverHooks{
		config: func(c driver.Config) driver.Config { c.NoCache = false; return c },
		get:    func(context.Context, *local.Local, string) (model.Obj, error) { return nil, errs.NotImplement },
		put: func(ctx context.Context, d *local.Local, dstDir model.Obj, st model.FileStreamer, up driver.UpdateProgress) error {
			if corruptPut.Load() {
				garbage := bytes.Repeat([]byte("X"), int(st.GetSize()))
				return os.WriteFile(filepath.Join(dstDir.GetPath(), st.GetName()), garbage, 0o644)
			}
			return d.Put(ctx, dstDir, st, up)
		},
	})

	if _, err := b.PutObject(ctx, "mp", "v1.txt", nil, strings.NewReader("v1-data"), 7); err != nil {
		t.Fatal(err)
	}
	mgr := newS3MetaBackupManager(conf.S3MetaBackup{Enable: true, Path: backupMount + "/snap.json.gz"})
	if err := mgr.SyncNow(ctx); err != nil {
		t.Fatalf("healthy v1 SyncNow: %v", err)
	}
	goodV1Bytes, err := os.ReadFile(filepath.Join(backupRoot, "snap.json.gz"))
	if err != nil {
		t.Fatal(err)
	}

	if _, err := b.PutObject(ctx, "mp", "v2.txt", nil, strings.NewReader("v2-data"), 7); err != nil {
		t.Fatal(err)
	}
	corruptPut.Store(true)
	if err := mgr.SyncNow(ctx); err == nil {
		t.Fatal("expected SyncNow to fail when driver writes equal-length corrupted snapshot behind model.Temp cache")
	}

	afterBytes, err := os.ReadFile(filepath.Join(backupRoot, "snap.json.gz"))
	if err != nil || !bytes.Equal(afterBytes, goodV1Bytes) {
		t.Fatalf("previous healthy cloud snapshot was lost or modified: err=%v", err)
	}
	if _, recs, err := UnmarshalAndVerifyS3MetaSnapshot(afterBytes); err != nil || len(recs) != 1 {
		t.Fatalf("preserved v1 snapshot unreadable: (%+v, %v)", recs, err)
	}
	if _, err := os.Stat(filepath.Join(backupRoot, "snap.json.gz.tmp")); !os.IsNotExist(err) {
		t.Fatalf("failed staging file snap.json.gz.tmp should have been cleaned up, stat err=%v", err)
	}

	corruptPut.Store(false)
	if err := mgr.SyncNow(ctx); err != nil {
		t.Fatalf("2nd healthy SyncNow on cached driver failed: %v", err)
	}
	v2Bytes, err := os.ReadFile(filepath.Join(backupRoot, "snap.json.gz"))
	if err != nil {
		t.Fatal(err)
	}
	if _, recs, err := UnmarshalAndVerifyS3MetaSnapshot(v2Bytes); err != nil || len(recs) != 2 {
		t.Fatalf("v2 snapshot after 2nd SyncNow = (%+v, %v), want 2 records", recs, err)
	}
	for _, leftover := range []string{"snap.json.gz.tmp", "snap.json.gz.bak"} {
		if _, err := os.Stat(filepath.Join(backupRoot, leftover)); !os.IsNotExist(err) {
			t.Fatalf("leftover temp file %s remained after successful SyncNow", leftover)
		}
	}
}
