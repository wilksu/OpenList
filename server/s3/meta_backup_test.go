package s3

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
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

func listDiskStoreFiles(t *testing.T, dir, prefix string) []string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		t.Fatalf("ReadDir(%s): %v", dir, err)
	}
	var out []string
	for _, e := range entries {
		if !e.IsDir() && strings.HasPrefix(e.Name(), prefix) && strings.HasSuffix(e.Name(), ".json.gz") {
			out = append(out, e.Name())
		}
	}
	sort.Strings(out)
	return out
}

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

func TestMarshalUnmarshalS3MetaDeltaAndTamperDetection(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)
	ops := []s3MetaDeltaOp{
		{
			Op:   s3MetaOpPut,
			Path: "/bucket/a.txt",
			Record: &s3MetaSnapshotRecord{
				Path:         "/bucket/a.txt",
				ETag:         `"111"`,
				MD5:          "111",
				MetadataJSON: `{"X-Amz-Meta-Tag":"v1"}`,
				Size:         10,
				UpdatedAt:    now,
			},
		},
		{
			Op:   s3MetaOpDelete,
			Path: "/bucket/gone.txt",
		},
	}

	gz, opsSHA, fileSHA, fileGCID, err := MarshalS3MetaDelta(ops, 42)
	if err != nil || opsSHA == "" || fileSHA == "" || len(fileGCID) != 40 {
		t.Fatalf("MarshalS3MetaDelta = (opsSHA=%q fileSHA=%q gcid=%q err=%v)", opsSHA, fileSHA, fileGCID, err)
	}

	seg, err := UnmarshalAndVerifyS3MetaDelta(gz)
	if err != nil || seg.Seq != 42 || seg.OpCount != 2 || len(seg.Ops) != 2 {
		t.Fatalf("UnmarshalAndVerifyS3MetaDelta = (%+v, %v)", seg, err)
	}
	if seg.Ops[0].Op != s3MetaOpPut || seg.Ops[0].Record == nil || seg.Ops[0].Record.ETag != `"111"` {
		t.Fatalf("decoded put op = %+v", seg.Ops[0])
	}
	if seg.Ops[1].Op != s3MetaOpDelete || seg.Ops[1].Path != "/bucket/gone.txt" {
		t.Fatalf("decoded delete op = %+v", seg.Ops[1])
	}

	// Tampering with an op must fail SHA-256 verification.
	seg.Ops[0].Record.ETag = `"tampered"`
	badJSON, _ := json.Marshal(seg)
	var badBuf bytes.Buffer
	gw := gzip.NewWriter(&badBuf)
	_, _ = gw.Write(badJSON)
	_ = gw.Close()
	if _, err := UnmarshalAndVerifyS3MetaDelta(badBuf.Bytes()); err == nil {
		t.Fatal("expected tampered delta segment to fail SHA-256 verification")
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
	snapDir := filepath.Join(backupRoot, "snapshots", "s3_meta.d")
	snaps := listDiskStoreFiles(t, snapDir, "snapshot-")
	if len(snaps) != 1 {
		t.Fatalf("expected 1 snapshot file in %s, got %v", snapDir, snaps)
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

	debouncedDir := filepath.Join(backupRoot, "debounced", "s3_meta.d")
	for deadline := time.Now().Add(4 * time.Second); time.Now().Before(deadline); time.Sleep(50 * time.Millisecond) {
		if len(listDiskStoreFiles(t, debouncedDir, "snapshot-")) > 0 {
			return
		}
	}
	t.Fatalf("debounced compaction did not create snapshot-* in %s within timeout", debouncedDir)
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
			if armed.Load() && strings.HasPrefix(file.GetName(), "snapshot-") {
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
			if file.GetName() == "snap.json.gz" || strings.HasPrefix(file.GetName(), "snapshot-") {
				if calls.Add(1) == 1 {
					select {
					case firstFailed <- struct{}{}:
					default:
					}
					return nil, context.DeadlineExceeded
				}
				<-allowSecond
			}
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
	seedDir := filepath.Join(backupRoot, "snap.d")
	if err := os.MkdirAll(seedDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(seedDir, snapshotFilename(1)), gzSeed, 0o644); err != nil {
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
	deltas := listDiskStoreFiles(t, filepath.Join(backupRoot, "snap.d"), "delta-")
	if len(deltas) != 1 || deltas[0] == "delta-00000000000000000001.json.gz" {
		close(allowSecond)
		t.Fatalf("expected immutable delta with seq > 1 during backoff, got %v", deltas)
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
	storeDir := filepath.Join(backupRoot, "snap.d")
	snaps := listDiskStoreFiles(t, storeDir, "snapshot-")
	if len(snaps) != 1 {
		t.Fatalf("expected 1 compacted snapshot in %s, got %v", storeDir, snaps)
	}
	cloudBytes, err := os.ReadFile(filepath.Join(storeDir, snaps[0]))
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
	storeDir := filepath.Join(backupRoot, "snap.d")
	v1Snaps := listDiskStoreFiles(t, storeDir, "snapshot-")
	if len(v1Snaps) != 1 {
		t.Fatalf("expected 1 v1 snapshot, got %v", v1Snaps)
	}
	goodV1Bytes, err := os.ReadFile(filepath.Join(storeDir, v1Snaps[0]))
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

	afterSnaps := listDiskStoreFiles(t, storeDir, "snapshot-")
	if len(afterSnaps) != 1 || afterSnaps[0] != v1Snaps[0] {
		t.Fatalf("corrupt new snapshot should have been removed and v1 preserved: got %v want [%s]", afterSnaps, v1Snaps[0])
	}
	afterBytes, err := os.ReadFile(filepath.Join(storeDir, v1Snaps[0]))
	if err != nil || !bytes.Equal(afterBytes, goodV1Bytes) {
		t.Fatalf("previous healthy cloud snapshot was lost or modified: err=%v", err)
	}
	if _, recs, err := UnmarshalAndVerifyS3MetaSnapshot(afterBytes); err != nil || len(recs) != 1 {
		t.Fatalf("preserved v1 snapshot unreadable: (%+v, %v)", recs, err)
	}

	corruptPut.Store(false)
	if err := mgr.SyncNow(ctx); err != nil {
		t.Fatalf("2nd healthy SyncNow on cached driver failed: %v", err)
	}
	v2Snaps := listDiskStoreFiles(t, storeDir, "snapshot-")
	if len(v2Snaps) != 1 || v2Snaps[0] == v1Snaps[0] {
		t.Fatalf("expected 1 new compacted snapshot after 2nd SyncNow, got %v", v2Snaps)
	}
	v2Bytes, err := os.ReadFile(filepath.Join(storeDir, v2Snaps[0]))
	if err != nil {
		t.Fatal(err)
	}
	if _, recs, err := UnmarshalAndVerifyS3MetaSnapshot(v2Bytes); err != nil || len(recs) != 2 {
		t.Fatalf("v2 snapshot after 2nd SyncNow = (%+v, %v), want 2 records", recs, err)
	}
	if leftover := listDiskStoreFiles(t, storeDir, "delta-"); len(leftover) != 0 {
		t.Fatalf("compacted deltas remained after SyncNow: %v", leftover)
	}
}

func TestS3MetaCommitLogDurabilityAndFailurePropagation(t *testing.T) {
	ctx := context.Background()
	b, _ := setupMultipartBackend(t)
	if err := db.ReplaceAllS3ObjectMeta(nil); err != nil {
		t.Fatal(err)
	}

	var failPut atomic.Bool
	putErr := errors.New("cloud delta write failed")
	backupMount, backupRoot := mountHookStorage(t, "TestDeltaFailureDriver", "_faildelta", localDriverHooks{
		put: func(ctx context.Context, d *local.Local, dstDir model.Obj, st model.FileStreamer, up driver.UpdateProgress) error {
			if failPut.Load() {
				return putErr
			}
			return d.Put(ctx, dstDir, st, up)
		},
	})

	mgr := newS3MetaBackupManager(conf.S3MetaBackup{
		Enable: true, Path: backupMount + "/store", AutoRestore: true, CompactDeltas: 32,
	})
	b.metaBackup = mgr
	b.onMetaChanged = mgr.NotifyChanged

	if _, err := b.PutObject(ctx, "mp", "a.txt", map[string]string{"X-Amz-Meta-K": "va"}, strings.NewReader("alpha"), 5); err != nil {
		t.Fatalf("PutObject a.txt: %v", err)
	}
	if _, err := b.PutObject(ctx, "mp", "b.txt", map[string]string{"X-Amz-Meta-K": "vb"}, strings.NewReader("beta"), 4); err != nil {
		t.Fatalf("PutObject b.txt: %v", err)
	}
	if _, err := b.DeleteObject(ctx, "mp", "a.txt"); err != nil {
		t.Fatalf("DeleteObject a.txt: %v", err)
	}

	storeDir := filepath.Join(backupRoot, "store")
	if snaps := listDiskStoreFiles(t, storeDir, "snapshot-"); len(snaps) != 0 {
		t.Fatalf("expected 0 snapshots before compaction, got %v", snaps)
	}
	deltas := listDiskStoreFiles(t, storeDir, "delta-")
	if len(deltas) != 3 {
		t.Fatalf("expected 3 immutable delta files, got %v", deltas)
	}

	// Wipe SQLite without ever running SyncNow compaction; MaybeAutoRestore must replay deltas.
	if err := db.ReplaceAllS3ObjectMeta(nil); err != nil {
		t.Fatal(err)
	}
	restoreMgr := newS3MetaBackupManager(conf.S3MetaBackup{
		Enable: true, Path: backupMount + "/store", AutoRestore: true,
	})
	n, restored, err := restoreMgr.MaybeAutoRestore(ctx)
	if err != nil || !restored || n != 1 {
		t.Fatalf("MaybeAutoRestore replay = (n=%d, restored=%v, err=%v), want (1, true, nil)", n, restored, err)
	}
	bucket, _ := getBucketByName("mp")
	if _, err := db.GetS3ObjectMeta(bucket.Path + "/a.txt"); err == nil {
		t.Fatal("deleted a.txt should not be present after delta replay")
	}
	if metaB, err := db.GetS3ObjectMeta(bucket.Path + "/b.txt"); err != nil || metaB.ETag != md5Quoted("beta") {
		t.Fatalf("replayed b.txt = (%+v, %v), want ETag=%q", metaB, err, md5Quoted("beta"))
	}

	// Cloud backup write failure must propagate to both PutObject and DeleteObject.
	failPut.Store(true)
	if _, err := b.PutObject(ctx, "mp", "c.txt", nil, strings.NewReader("charlie"), 7); err == nil {
		t.Fatal("expected PutObject to return error when cloud delta log write fails")
	}
	if _, err := b.DeleteObject(ctx, "mp", "b.txt"); err == nil {
		t.Fatal("expected DeleteObject to return error when cloud delta log write fails")
	}

	// Retry DeleteObject after recovery should still emit the delete delta.
	failPut.Store(false)
	if _, err := b.DeleteObject(ctx, "mp", "b.txt"); err != nil {
		t.Fatalf("retry DeleteObject after cloud recovery: %v", err)
	}
	if err := db.ReplaceAllS3ObjectMeta(nil); err != nil {
		t.Fatal(err)
	}
	restoreMgr2 := newS3MetaBackupManager(conf.S3MetaBackup{
		Enable: true, Path: backupMount + "/store", AutoRestore: true,
	})
	if n2, restored2, err := restoreMgr2.MaybeAutoRestore(ctx); err != nil || !restored2 || n2 != 0 {
		t.Fatalf("replay after retry delete = (n=%d, restored=%v, err=%v), want (0, true, nil)", n2, restored2, err)
	}
}

func TestS3MetaGroupCommitBatchesConcurrentWrites(t *testing.T) {
	ctx := context.Background()
	b, _ := setupMultipartBackend(t)
	if err := db.ReplaceAllS3ObjectMeta(nil); err != nil {
		t.Fatal(err)
	}

	backupMount, backupRoot := mountHookStorage(t, "TestGroupCommitLatencyDriver", "_group", localDriverHooks{
		put: func(ctx context.Context, d *local.Local, dstDir model.Obj, st model.FileStreamer, up driver.UpdateProgress) error {
			time.Sleep(25 * time.Millisecond)
			return d.Put(ctx, dstDir, st, up)
		},
	})

	mgr := newS3MetaBackupManager(conf.S3MetaBackup{
		Enable: true, Path: backupMount + "/groupstore", AutoRestore: true, CompactDeltas: 100,
	})
	b.metaBackup = mgr
	b.onMetaChanged = mgr.NotifyChanged

	const total = 20
	var wg sync.WaitGroup
	errsCh := make(chan error, total)
	for i := 0; i < total; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			key := fmt.Sprintf("obj-%02d.txt", idx)
			payload := fmt.Sprintf("payload-%02d", idx)
			_, err := b.PutObject(ctx, "mp", key, map[string]string{"X-Amz-Meta-Idx": fmt.Sprintf("%d", idx)}, strings.NewReader(payload), int64(len(payload)))
			if err != nil {
				errsCh <- err
			}
		}(i)
	}
	wg.Wait()
	close(errsCh)
	for err := range errsCh {
		t.Fatalf("concurrent PutObject failed: %v", err)
	}

	deltas := listDiskStoreFiles(t, filepath.Join(backupRoot, "groupstore"), "delta-")
	if len(deltas) == 0 || len(deltas) >= total {
		t.Fatalf("expected Group Commit to batch 20 concurrent writes into < 20 delta files, got %d (%v)", len(deltas), deltas)
	}

	if err := db.ReplaceAllS3ObjectMeta(nil); err != nil {
		t.Fatal(err)
	}
	restoreMgr := newS3MetaBackupManager(conf.S3MetaBackup{
		Enable: true, Path: backupMount + "/groupstore", AutoRestore: true,
	})
	n, restored, err := restoreMgr.MaybeAutoRestore(ctx)
	if err != nil || !restored || n != total {
		t.Fatalf("MaybeAutoRestore after group commit = (n=%d, restored=%v, err=%v), want (%d, true, nil)", n, restored, err, total)
	}
	for i := 0; i < total; i++ {
		key := fmt.Sprintf("obj-%02d.txt", i)
		payload := fmt.Sprintf("payload-%02d", i)
		h, err := b.HeadObject(ctx, "mp", key)
		if err != nil || h.ETag != md5Quoted(payload) || h.Metadata["X-Amz-Meta-Idx"] != fmt.Sprintf("%d", i) {
			t.Fatalf("HeadObject(%s) = (%+v, %v)", key, h, err)
		}
	}
}

func TestS3MetaCompactionCreatesNewSnapshotWithoutOverwritingOldOnFailure(t *testing.T) {
	ctx := context.Background()
	b, _ := setupMultipartBackend(t)
	if err := db.ReplaceAllS3ObjectMeta(nil); err != nil {
		t.Fatal(err)
	}

	var corruptPut atomic.Bool
	backupMount, backupRoot := mountHookStorage(t, "TestCompactPreserveOldDriver", "_compact", localDriverHooks{
		config: func(c driver.Config) driver.Config { c.NoCache = false; return c },
		get:    func(context.Context, *local.Local, string) (model.Obj, error) { return nil, errs.NotImplement },
		put: func(ctx context.Context, d *local.Local, dstDir model.Obj, st model.FileStreamer, up driver.UpdateProgress) error {
			if corruptPut.Load() {
				garbage := bytes.Repeat([]byte("Z"), int(st.GetSize()))
				return os.WriteFile(filepath.Join(dstDir.GetPath(), st.GetName()), garbage, 0o644)
			}
			return d.Put(ctx, dstDir, st, up)
		},
	})

	mgr := newS3MetaBackupManager(conf.S3MetaBackup{
		Enable: true, Path: backupMount + "/store", AutoRestore: true, CompactDeltas: 3,
	})
	b.metaBackup = mgr
	b.onMetaChanged = mgr.NotifyChanged

	if _, err := b.PutObject(ctx, "mp", "one.txt", nil, strings.NewReader("one"), 3); err != nil {
		t.Fatal(err)
	}
	if err := mgr.SyncNow(ctx); err != nil {
		t.Fatalf("initial SyncNow: %v", err)
	}
	storeDir := filepath.Join(backupRoot, "store")
	snap1 := listDiskStoreFiles(t, storeDir, "snapshot-")
	if len(snap1) != 1 {
		t.Fatalf("expected 1 snapshot, got %v", snap1)
	}

	if _, err := b.PutObject(ctx, "mp", "two.txt", nil, strings.NewReader("two"), 3); err != nil {
		t.Fatal(err)
	}
	if _, err := b.PutObject(ctx, "mp", "three.txt", nil, strings.NewReader("three"), 5); err != nil {
		t.Fatal(err)
	}
	deltasBeforeFail := listDiskStoreFiles(t, storeDir, "delta-")
	if len(deltasBeforeFail) != 2 {
		t.Fatalf("expected 2 deltas before failed compaction, got %v", deltasBeforeFail)
	}

	// Failed compaction must delete the corrupt new snapshot and keep old snapshot + deltas intact.
	corruptPut.Store(true)
	if err := mgr.SyncNow(ctx); err == nil {
		t.Fatal("expected SyncNow to fail on corrupt snapshot write")
	}
	corruptPut.Store(false)

	snapsAfterFail := listDiskStoreFiles(t, storeDir, "snapshot-")
	deltasAfterFail := listDiskStoreFiles(t, storeDir, "delta-")
	if len(snapsAfterFail) != 1 || snapsAfterFail[0] != snap1[0] {
		t.Fatalf("old snapshot changed after failed compaction: got %v want %v", snapsAfterFail, snap1)
	}
	if len(deltasAfterFail) != 2 {
		t.Fatalf("deltas lost after failed compaction: got %v want %v", deltasAfterFail, deltasBeforeFail)
	}

	// Verify wiping DB + MaybeAutoRestore recovers all 3 objects from old snapshot + preserved deltas!
	if err := db.ReplaceAllS3ObjectMeta(nil); err != nil {
		t.Fatal(err)
	}
	restoreMgr := newS3MetaBackupManager(conf.S3MetaBackup{
		Enable: true, Path: backupMount + "/store", AutoRestore: true,
	})
	if n, restored, err := restoreMgr.MaybeAutoRestore(ctx); err != nil || !restored || n != 3 {
		t.Fatalf("restore from preserved snapshot+deltas = (n=%d, restored=%v, err=%v), want (3, true, nil)", n, restored, err)
	}

	// Healthy compaction writes a new snapshot and prunes old snapshot + deltas.
	if err := mgr.SyncNow(ctx); err != nil {
		t.Fatalf("healthy SyncNow: %v", err)
	}
	snap2 := listDiskStoreFiles(t, storeDir, "snapshot-")
	if len(snap2) != 1 || snap2[0] == snap1[0] {
		t.Fatalf("expected 1 new snapshot after compaction, got %v", snap2)
	}
	if leftover := listDiskStoreFiles(t, storeDir, "delta-"); len(leftover) != 0 {
		t.Fatalf("expected 0 leftover deltas after compaction, got %v", leftover)
	}
}

func TestS3ExternalDeleteDoesNotResurrectStaleMetadata(t *testing.T) {
	ctx := context.Background()
	b, localRoot := setupMultipartBackend(t)

	payload := []byte("identical-reupload-bytes")
	if _, err := b.PutObject(ctx, "mp", "a.txt", map[string]string{"X-Amz-Meta-Secret": "old"}, bytes.NewReader(payload), int64(len(payload))); err != nil {
		t.Fatalf("PutObject: %v", err)
	}

	// Delete directly on underlying storage (outside S3, e.g. Web UI/WebDAV).
	diskPath := filepath.Join(localRoot, "a.txt")
	if err := os.Remove(diskPath); err != nil {
		t.Fatal(err)
	}

	// HeadObject returns KeyNotFound and lazily deletes the orphaned DB row.
	if _, err := b.HeadObject(ctx, "mp", "a.txt"); err == nil {
		t.Fatal("expected HeadObject on externally deleted file to return error")
	}
	bucket, _ := getBucketByName("mp")
	if rec, err := db.GetS3ObjectMeta(bucket.Path + "/a.txt"); err == nil && rec != nil {
		t.Fatalf("expected orphaned DB row to be lazily deleted, got %+v", rec)
	}

	// Re-create a file with identical bytes directly on underlying storage.
	if err := os.WriteFile(diskPath, payload, 0o644); err != nil {
		t.Fatal(err)
	}
	head, err := b.HeadObject(ctx, "mp", "a.txt")
	if err != nil {
		t.Fatalf("HeadObject after external recreate: %v", err)
	}
	if head.Metadata["X-Amz-Meta-Secret"] != "" {
		t.Fatalf("stale X-Amz-Meta-Secret resurrected after external delete+recreate: %q", head.Metadata["X-Amz-Meta-Secret"])
	}
}

func TestS3ManagedServerShutdownCompactsAndStopsWorkers(t *testing.T) {
	ctx := context.Background()
	_, _ = setupMultipartBackend(t)
	if err := db.ReplaceAllS3ObjectMeta(nil); err != nil {
		t.Fatal(err)
	}

	backupMount := "/" + sanitizeTestName(t.Name()) + "_shutdown"
	backupRoot := mountLocalStorage(t, "Local", backupMount, true)

	prevMetaCfg := conf.Conf.S3.MetaBackup
	conf.Conf.S3.MetaBackup = conf.S3MetaBackup{
		Enable:          true,
		Path:            backupMount + "/store",
		DebounceSeconds: 60,
		MaxIntervalSec:  600,
		AutoRestore:     false,
		CompactDeltas:   32,
	}
	t.Cleanup(func() {
		conf.Conf.S3.MetaBackup = prevMetaCfg
	})

	if _, err := NewManagedServer(ctx); err != nil {
		t.Fatalf("NewManagedServer: %v", err)
	}
	managedBackendsMu.Lock()
	b := managedBackends[len(managedBackends)-1]
	managedBackendsMu.Unlock()

	if _, err := b.PutObject(ctx, "mp", "shut.txt", map[string]string{"X-Amz-Meta-S": "1"}, strings.NewReader("shutdown-test"), 13); err != nil {
		t.Fatalf("PutObject: %v", err)
	}
	storeDir := filepath.Join(backupRoot, "store")
	if len(listDiskStoreFiles(t, storeDir, "delta-")) != 1 {
		t.Fatalf("expected 1 delta before Shutdown, got %v", listDiskStoreFiles(t, storeDir, "delta-"))
	}

	shutCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	Shutdown(shutCtx)

	if snaps := listDiskStoreFiles(t, storeDir, "snapshot-"); len(snaps) != 1 {
		t.Fatalf("expected Shutdown to compact uncompacted deltas into 1 snapshot, got %v", snaps)
	}
	if deltas := listDiskStoreFiles(t, storeDir, "delta-"); len(deltas) != 0 {
		t.Fatalf("expected 0 deltas after Shutdown compaction, got %v", deltas)
	}
}

func TestS3MetaSyncNowDoesNotPruneInFlightDeltaDuringVerification(t *testing.T) {
	ctx := context.Background()
	b, _ := setupMultipartBackend(t)
	if err := db.ReplaceAllS3ObjectMeta(nil); err != nil {
		t.Fatal(err)
	}

	deltaLinkEntered := make(chan struct{})
	releaseDeltaLink := make(chan struct{})
	var enterOnce sync.Once

	backupMount, backupRoot := mountHookStorage(t, "TestInFlightDeltaPruneDriver", "_inflight", localDriverHooks{
		link: func(ctx context.Context, d *local.Local, file model.Obj, args model.LinkArgs) (*model.Link, error) {
			if strings.HasPrefix(file.GetName(), "delta-") {
				enterOnce.Do(func() { close(deltaLinkEntered) })
				<-releaseDeltaLink
			}
			return d.Link(ctx, file, args)
		},
	})

	mgr := newS3MetaBackupManager(conf.S3MetaBackup{
		Enable:        true,
		Path:          backupMount + "/store",
		AutoRestore:   false,
		CompactDeltas: 32,
	})
	b.metaBackup = mgr

	// Seed a failed delete entry so we also verify SyncNow clears covered pendingDeletes.
	mgr.mu.Lock()
	mgr.deleteEpoch++
	mgr.pendingDeletes["/stale/deleted"] = mgr.deleteEpoch
	mgr.mu.Unlock()

	putErrCh := make(chan error, 1)
	go func() {
		_, err := b.PutObject(ctx, "mp", "race.txt", map[string]string{"X-Amz-Meta-R": "1"}, strings.NewReader("in-flight-delta"), 15)
		putErrCh <- err
	}()

	select {
	case <-deltaLinkEntered:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for delta verification Link")
	}

	// Run SyncNow while delta-1 is paused right before downloadMeta verification.
	// Without inFlightDeltaSeq protection, SyncNow would prune delta-1 and fail PutObject with 500.
	if err := mgr.SyncNow(ctx); err != nil {
		close(releaseDeltaLink)
		t.Fatalf("concurrent SyncNow failed: %v", err)
	}
	storeDir := filepath.Join(backupRoot, "store")
	if deltas := listDiskStoreFiles(t, storeDir, "delta-"); len(deltas) != 1 {
		close(releaseDeltaLink)
		t.Fatalf("expected SyncNow to preserve in-flight delta, got %v", deltas)
	}
	if snaps := listDiskStoreFiles(t, storeDir, "snapshot-"); len(snaps) != 1 {
		close(releaseDeltaLink)
		t.Fatalf("expected 1 snapshot after SyncNow, got %v", snaps)
	}

	close(releaseDeltaLink)
	if err := <-putErrCh; err != nil {
		t.Fatalf("PutObject failed because concurrent SyncNow pruned in-flight delta: %v", err)
	}

	mgr.mu.Lock()
	_, stillPending := mgr.pendingDeletes["/stale/deleted"]
	mgr.mu.Unlock()
	if stillPending {
		t.Fatal("expected SyncNow to clear covered pendingDeletes entry")
	}

	// A subsequent compaction (after in-flight delta finished) cleans up the superseded delta.
	if _, err := b.PutObject(ctx, "mp", "after.txt", nil, strings.NewReader("after"), 5); err != nil {
		t.Fatalf("2nd PutObject: %v", err)
	}
	if err := mgr.SyncNow(ctx); err != nil {
		t.Fatalf("2nd SyncNow: %v", err)
	}
	if deltas := listDiskStoreFiles(t, storeDir, "delta-"); len(deltas) != 0 {
		t.Fatalf("expected 0 deltas after 2nd SyncNow, got %v", deltas)
	}
}

func TestS3MetaUploadAndVerifyCleansUpOnCanceledContext(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	backupMount, backupRoot := mountHookStorage(t, "TestCanceledVerifyCleanupDriver", "_cancelcleanup", localDriverHooks{
		link: func(linkCtx context.Context, d *local.Local, file model.Obj, args model.LinkArgs) (*model.Link, error) {
			cancel()
			return nil, context.Canceled
		},
	})

	mgr := newS3MetaBackupManager(conf.S3MetaBackup{
		Enable: true,
		Path:   backupMount + "/store",
	})
	storeDir := filepath.Join(backupRoot, "store")
	if err := os.MkdirAll(storeDir, 0o755); err != nil {
		t.Fatal(err)
	}

	gz, _, fSHA, fGCID, err := MarshalS3MetaDelta([]s3MetaDeltaOp{{Op: s3MetaOpDelete, Path: "/mp/a.txt"}}, 1)
	if err != nil {
		t.Fatal(err)
	}
	target := backupMount + "/store/" + deltaFilename(1)
	if err := mgr.uploadAndVerifyMeta(ctx, target, gz, fGCID, fSHA, nil); err == nil {
		t.Fatal("expected uploadAndVerifyMeta to fail when context cancels during verification")
	}
	if leftover := listDiskStoreFiles(t, storeDir, "delta-"); len(leftover) != 0 {
		t.Fatalf("expected failed delta to be cleaned up even when opCtx was canceled, leftover=%v", leftover)
	}
}

func TestS3DeleteMultiBatchesMetadataIntoSingleDelta(t *testing.T) {
	ctx := context.Background()
	b, _ := setupMultipartBackend(t)
	if err := db.ReplaceAllS3ObjectMeta(nil); err != nil {
		t.Fatal(err)
	}

	backupMount := "/" + sanitizeTestName(t.Name()) + "_delmulti"
	backupRoot := mountLocalStorage(t, "Local", backupMount, true)

	mgr := newS3MetaBackupManager(conf.S3MetaBackup{
		Enable:        true,
		Path:          backupMount + "/store",
		AutoRestore:   true,
		CompactDeltas: 32,
	})
	b.metaBackup = mgr

	const nKeys = 8
	keys := make([]string, nKeys)
	for i := 0; i < nKeys; i++ {
		keys[i] = fmt.Sprintf("batch/f-%02d.txt", i)
		if _, err := b.PutObject(ctx, "mp", keys[i], map[string]string{"X-Amz-Meta-I": fmt.Sprintf("%d", i)}, strings.NewReader("payload"), 7); err != nil {
			t.Fatalf("PutObject %s: %v", keys[i], err)
		}
	}
	if err := mgr.SyncNow(ctx); err != nil {
		t.Fatalf("SyncNow before DeleteMulti: %v", err)
	}
	storeDir := filepath.Join(backupRoot, "store")
	if deltas := listDiskStoreFiles(t, storeDir, "delta-"); len(deltas) != 0 {
		t.Fatalf("expected 0 deltas after SyncNow, got %v", deltas)
	}

	res, err := b.DeleteMulti(ctx, "mp", keys...)
	if err != nil {
		t.Fatalf("DeleteMulti: %v", err)
	}
	if len(res.Error) != 0 || len(res.Deleted) != nKeys {
		t.Fatalf("DeleteMulti result = (deleted=%d, errors=%+v), want %d deleted and 0 errors", len(res.Deleted), res.Error, nKeys)
	}

	// All 8 metadata deletions must be batched into a single cloud delta file.
	deltas := listDiskStoreFiles(t, storeDir, "delta-")
	if len(deltas) != 1 {
		t.Fatalf("expected DeleteMulti to emit exactly 1 delta segment for %d keys, got %v", nKeys, deltas)
	}
	if cnt, err := db.CountS3ObjectMeta(); err != nil || cnt != 0 {
		t.Fatalf("CountS3ObjectMeta after DeleteMulti = (%d, %v), want (0, nil)", cnt, err)
	}

	// Replaying snapshot + single delete delta onto a fresh DB must yield 0 rows.
	mgr2 := newS3MetaBackupManager(conf.S3MetaBackup{
		Enable:      true,
		Path:        backupMount + "/store",
		AutoRestore: true,
	})
	restored, ok, err := mgr2.MaybeAutoRestore(ctx)
	if err != nil || !ok || restored != 0 {
		t.Fatalf("MaybeAutoRestore after DeleteMulti = (%d, %v, %v), want (0, true, nil)", restored, ok, err)
	}
	if cnt, err := db.CountS3ObjectMeta(); err != nil || cnt != 0 {
		t.Fatalf("CountS3ObjectMeta after restore = (%d, %v), want (0, nil)", cnt, err)
	}
}

func TestS3MetaBackupShutdownCancelsBackgroundSync(t *testing.T) {
	if err := db.ReplaceAllS3ObjectMeta(nil); err != nil {
		t.Fatal(err)
	}
	entered := make(chan struct{})
	var once sync.Once

	backupMount, _ := mountHookStorage(t, "TestShutdownCancelDriver", "_shutcancel", localDriverHooks{
		list: func(ctx context.Context, d *local.Local, dir model.Obj, args model.ListArgs) ([]model.Obj, error) {
			once.Do(func() { close(entered) })
			<-ctx.Done()
			return nil, ctx.Err()
		},
	})

	mgr := newS3MetaBackupManager(conf.S3MetaBackup{
		Enable:        true,
		Path:          backupMount + "/store",
		AutoRestore:   false,
		CompactDeltas: 1,
	})
	mgr.Start(context.Background())
	signalCh(mgr.compactCh)

	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for background SyncNow to start")
	}

	shutCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	mgr.Shutdown(shutCtx)

	select {
	case <-mgr.doneCh:
	case <-time.After(time.Second):
		t.Fatal("expected Shutdown to cancel background run() goroutine promptly")
	}
}
