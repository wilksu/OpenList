package s3

import (
	"bytes"
	"context"
	"crypto/md5"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/OpenListTeam/OpenList/v4/drivers/local"
	"github.com/OpenListTeam/OpenList/v4/internal/conf"
	"github.com/OpenListTeam/OpenList/v4/internal/db"
	"github.com/OpenListTeam/OpenList/v4/internal/driver"
	"github.com/OpenListTeam/OpenList/v4/internal/errs"
	"github.com/OpenListTeam/OpenList/v4/internal/model"
	"github.com/OpenListTeam/OpenList/v4/internal/op"
	"github.com/OpenListTeam/OpenList/v4/pkg/utils"
	hash_extend "github.com/OpenListTeam/OpenList/v4/pkg/utils/hash"
	"github.com/OpenListTeam/gofakes3"
)

func md5Quoted(data string) string {
	sum := md5.Sum([]byte(data))
	return `"` + hex.EncodeToString(sum[:]) + `"`
}

func TestS3PersistentMetaAndETagAcrossRestart(t *testing.T) {
	ctx := context.Background()
	b, localRoot := setupMultipartBackend(t)

	content := "hello persistent s3 metadata"
	wantETag := md5Quoted(content)
	meta := map[string]string{
		"Content-Type":     "text/plain",
		"X-Amz-Meta-Mtime": "1700001234.5",
		"X-Amz-Meta-Tag":   "sync-test",
	}

	if _, err := b.PutObject(ctx, "mp", "sub/doc.txt", meta, strings.NewReader(content), int64(len(content))); err != nil {
		t.Fatalf("PutObject: %+v", err)
	}

	// Simulate an OpenList process restart by constructing a brand-new backend instance.
	restarted := newBackend().(*s3Backend)

	head, err := restarted.HeadObject(ctx, "mp", "sub/doc.txt")
	if err != nil {
		t.Fatalf("HeadObject after restart: %+v", err)
	}
	if head.ETag != wantETag {
		t.Fatalf("HeadObject ETag = %q, want %q", head.ETag, wantETag)
	}
	if head.Metadata["X-Amz-Meta-Mtime"] != "1700001234.5" || head.Metadata["X-Amz-Meta-Tag"] != "sync-test" {
		t.Fatalf("HeadObject Metadata = %#v, missing persisted user metadata", head.Metadata)
	}

	gotObj, err := restarted.GetObject(ctx, "mp", "sub/doc.txt", nil)
	if err != nil {
		t.Fatalf("GetObject after restart: %+v", err)
	}
	defer gotObj.Contents.Close()
	if gotObj.ETag != wantETag {
		t.Fatalf("GetObject ETag = %q, want %q", gotObj.ETag, wantETag)
	}
	if gotObj.Metadata["X-Amz-Meta-Mtime"] != "1700001234.5" {
		t.Fatalf("GetObject Metadata = %#v", gotObj.Metadata)
	}

	list, err := restarted.ListBucket(ctx, "mp", &gofakes3.Prefix{Prefix: "sub/", HasPrefix: true}, gofakes3.ListBucketPage{MaxKeys: 10})
	if err != nil {
		t.Fatalf("ListBucket after restart: %+v", err)
	}
	if len(list.Contents) != 1 || list.Contents[0].ETag != wantETag {
		t.Fatalf("ListBucket Contents = %+v, want 1 object with ETag %q", list.Contents, wantETag)
	}

	// Simulate external modification outside S3 (same size, different mtime).
	diskPath := filepath.Join(localRoot, "sub", "doc.txt")
	newTime := time.Now().Add(2 * time.Hour)
	if err := os.WriteFile(diskPath, []byte("HELLO PERSISTENT S3 METADATA"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Chtimes(diskPath, newTime, newTime); err != nil {
		t.Fatal(err)
	}

	staleHead, err := restarted.HeadObject(ctx, "mp", "sub/doc.txt")
	if err != nil {
		t.Fatalf("HeadObject after external modify: %+v", err)
	}
	if staleHead.ETag != "" {
		t.Fatalf("expected stale metadata to be invalidated (empty ETag on non-MD5 local driver), got %q", staleHead.ETag)
	}
	if staleHead.Metadata["X-Amz-Meta-Tag"] != "" {
		t.Fatalf("expected stale user metadata to be ignored, got %#v", staleHead.Metadata)
	}
}

func TestS3MultipartETagPersistsAcrossRestart(t *testing.T) {
	ctx := context.Background()
	b, _ := setupMultipartBackend(t)

	meta := map[string]string{
		"Content-Type":     "application/octet-stream",
		"X-Amz-Meta-Mtime": "1700009999",
	}
	uploadID, err := b.CreateMultipartUpload(ctx, "mp", "mp/big.bin", meta)
	if err != nil {
		t.Fatalf("CreateMultipartUpload: %+v", err)
	}
	e1, err := b.UploadPart(ctx, "mp", "mp/big.bin", uploadID, 1, 5, strings.NewReader("12345"))
	if err != nil {
		t.Fatal(err)
	}
	e2, err := b.UploadPart(ctx, "mp", "mp/big.bin", uploadID, 2, 5, strings.NewReader("67890"))
	if err != nil {
		t.Fatal(err)
	}
	_, completeETag, err := b.CompleteMultipartUpload(ctx, "mp", "mp/big.bin", uploadID, &gofakes3.CompleteMultipartUploadRequest{
		Parts: []gofakes3.CompletedPart{
			{PartNumber: 1, ETag: e1},
			{PartNumber: 2, ETag: e2},
		},
	})
	if err != nil {
		t.Fatalf("CompleteMultipartUpload: %+v", err)
	}

	restarted := newBackend().(*s3Backend)
	head, err := restarted.HeadObject(ctx, "mp", "mp/big.bin")
	if err != nil {
		t.Fatalf("HeadObject: %+v", err)
	}
	if head.ETag != completeETag {
		t.Fatalf("HeadObject ETag = %q, want %q", head.ETag, completeETag)
	}
	if head.Metadata["X-Amz-Meta-Mtime"] != "1700009999" {
		t.Fatalf("HeadObject Metadata = %#v", head.Metadata)
	}

	list, err := restarted.ListBucket(ctx, "mp", &gofakes3.Prefix{Prefix: "mp/", HasPrefix: true}, gofakes3.ListBucketPage{MaxKeys: 10})
	if err != nil {
		t.Fatal(err)
	}
	if len(list.Contents) != 1 || list.Contents[0].ETag != completeETag {
		t.Fatalf("ListBucket = %+v, want ETag %q", list.Contents, completeETag)
	}
}

func TestS3DeleteCleansMetaAndEmptyParentDirs(t *testing.T) {
	ctx := context.Background()
	b, localRoot := setupMultipartBackend(t)

	prevClean := conf.Conf.S3.CleanEmptyDirs
	conf.Conf.S3.CleanEmptyDirs = true
	t.Cleanup(func() { conf.Conf.S3.CleanEmptyDirs = prevClean })

	if _, err := b.PutObject(ctx, "mp", "a/b/c.txt", nil, strings.NewReader("x"), 1); err != nil {
		t.Fatal(err)
	}
	if _, err := b.PutObject(ctx, "mp", "a/keep.txt", nil, strings.NewReader("y"), 1); err != nil {
		t.Fatal(err)
	}

	if _, err := b.DeleteObject(ctx, "mp", "a/b/c.txt"); err != nil {
		t.Fatalf("DeleteObject: %+v", err)
	}

	// Empty dir a/b should be removed, while a (containing keep.txt) must remain.
	if _, err := os.Stat(filepath.Join(localRoot, "a", "b")); !os.IsNotExist(err) {
		t.Fatalf("expected empty parent dir a/b to be removed, stat err = %v", err)
	}
	if _, err := os.Stat(filepath.Join(localRoot, "a", "keep.txt")); err != nil {
		t.Fatalf("expected sibling file a/keep.txt to remain, err = %v", err)
	}

	// Deleting last file under a/ cleans a/ as well, but never removes bucket root.
	if _, err := b.DeleteObject(ctx, "mp", "a/keep.txt"); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(localRoot, "a")); !os.IsNotExist(err) {
		t.Fatalf("expected empty parent dir a to be removed, stat err = %v", err)
	}
	if _, err := os.Stat(localRoot); err != nil {
		t.Fatalf("bucket root must never be deleted, err = %v", err)
	}

	// DB metadata should be gone.
	bucket, _ := getBucketByName("mp")
	if _, err := db.GetS3ObjectMeta(bucket.Path + "/a/b/c.txt"); err == nil {
		t.Fatal("expected deleted object metadata to be removed from DB")
	}
}

func TestS3CopyObjectSelfSameStorageAndCrossStorage(t *testing.T) {
	ctx := context.Background()
	b, _ := setupMultipartBackend(t)

	body := "copy object payload"
	wantETag := md5Quoted(body)
	if _, err := b.PutObject(ctx, "mp", "orig.txt", map[string]string{
		"Content-Type":     "text/plain",
		"X-Amz-Meta-Mtime": "100",
		"X-Amz-Meta-Keep":  "yes",
	}, strings.NewReader(body), int64(len(body))); err != nil {
		t.Fatal(err)
	}

	// 1. Self-copy with REPLACE updates metadata in place and preserves ETag.
	selfRes, err := b.CopyObject(ctx, "mp", "orig.txt", "mp", "orig.txt", map[string]string{
		"X-Amz-Metadata-Directive": "REPLACE",
		"Content-Type":             "text/markdown",
		"X-Amz-Meta-Mtime":         "200",
	})
	if err != nil {
		t.Fatalf("self CopyObject: %+v", err)
	}
	if selfRes.ETag != wantETag {
		t.Fatalf("self CopyObject ETag = %q, want %q", selfRes.ETag, wantETag)
	}
	head, err := b.HeadObject(ctx, "mp", "orig.txt")
	if err != nil {
		t.Fatal(err)
	}
	if head.Metadata["X-Amz-Meta-Mtime"] != "200" || head.Metadata["X-Amz-Meta-Keep"] != "" || head.Metadata["Content-Type"] != "text/markdown" {
		t.Fatalf("after REPLACE self-copy metadata = %#v", head.Metadata)
	}

	// 2. Same-storage copy to a new nested key preserves content, ETag, and metadata.
	sameRes, err := b.CopyObject(ctx, "mp", "orig.txt", "mp", "nested/copied.txt", map[string]string{})
	if err != nil {
		t.Fatalf("same-storage CopyObject: %+v", err)
	}
	if sameRes.ETag != wantETag {
		t.Fatalf("same-storage CopyObject ETag = %q, want %q", sameRes.ETag, wantETag)
	}
	copiedHead, err := b.HeadObject(ctx, "mp", "nested/copied.txt")
	if err != nil {
		t.Fatal(err)
	}
	if copiedHead.ETag != wantETag || copiedHead.Metadata["X-Amz-Meta-Mtime"] != "200" {
		t.Fatalf("copied HeadObject ETag=%q meta=%#v", copiedHead.ETag, copiedHead.Metadata)
	}

	// 3. Cross-storage copy between two distinct buckets/mounts.
	otherRoot := t.TempDir()
	otherMount := "/" + sanitizeTestName(t.Name()) + "_dst"
	addition, _ := json.Marshal(struct {
		RootFolderPath string `json:"root_folder_path"`
	}{RootFolderPath: otherRoot})
	if _, err := op.CreateStorage(ctx, model.Storage{
		Driver:    "Local",
		MountPath: otherMount,
		Addition:  string(addition),
	}); err != nil {
		t.Fatal(err)
	}
	srcBucket, _ := getBucketByName("mp")
	if err := op.SaveSettingItem(&model.SettingItem{
		Key:   conf.S3Buckets,
		Value: `[{"name":"mp","path":"` + srcBucket.Path + `"},{"name":"dst","path":"` + otherMount + `"}]`,
	}); err != nil {
		t.Fatal(err)
	}

	crossRes, err := b.CopyObject(ctx, "mp", "orig.txt", "dst", "cross/file.txt", map[string]string{})
	if err != nil {
		t.Fatalf("cross-storage CopyObject: %+v", err)
	}
	if crossRes.ETag != wantETag {
		t.Fatalf("cross-storage CopyObject ETag = %q, want %q", crossRes.ETag, wantETag)
	}
	crossObj, err := b.GetObject(ctx, "dst", "cross/file.txt", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer crossObj.Contents.Close()
	gotBytes, _ := io.ReadAll(crossObj.Contents)
	if string(gotBytes) != body {
		t.Fatalf("cross-storage content = %q, want %q", gotBytes, body)
	}
}

func TestEmptyDirMarkerDisabledByDefault(t *testing.T) {
	prev := conf.Conf.S3.EmptyDirMarker
	t.Cleanup(func() { conf.Conf.S3.EmptyDirMarker = prev })

	b := &s3Backend{
		listDir: func(_ context.Context, _ string) ([]model.Obj, error) {
			return nil, nil
		},
	}

	conf.Conf.S3.EmptyDirMarker = false
	got, err := b.listPage(context.Background(), "/bucket", "empty", "", false, gofakes3.ListBucketPage{MaxKeys: 10})
	if err != nil {
		t.Fatal(err)
	}
	if len(got.Contents) != 0 {
		t.Fatalf("expected 0 items for empty dir when EmptyDirMarker=false, got %+v", got.Contents)
	}

	conf.Conf.S3.EmptyDirMarker = true
	got, err = b.listPage(context.Background(), "/bucket", "empty", "", false, gofakes3.ListBucketPage{MaxKeys: 10})
	if err != nil {
		t.Fatal(err)
	}
	if len(got.Contents) != 1 || got.Contents[0].Key != "empty/"+emptyObjectName {
		t.Fatalf("expected legacy marker when EmptyDirMarker=true, got %+v", got.Contents)
	}
}

func (b *s3Backend) getPersistedMetaForTest(fp string) (*model.S3ObjectMeta, error) {
	return db.GetS3ObjectMeta(fp)
}

type redirectTestDriver struct {
	local.Local
}

func (d *redirectTestDriver) Config() driver.Config {
	c := d.Local.Config()
	c.Name = "S3RedirectTestLocal"
	c.OnlyProxy = false
	c.NoLinkURL = false
	return c
}

func (d *redirectTestDriver) Link(context.Context, model.Obj, model.LinkArgs) (*model.Link, error) {
	return &model.Link{URL: "https://cdn.example.com/direct-object"}, nil
}

func TestRedirectHandlerRespectsDisableRedirect(t *testing.T) {
	ctx := context.Background()
	op.RegisterDriver(func() driver.Driver { return &redirectTestDriver{} })

	root := t.TempDir()
	if err := os.WriteFile(filepath.Join(root, "f.txt"), []byte("hi"), 0o600); err != nil {
		t.Fatal(err)
	}
	addition, _ := json.Marshal(struct {
		RootFolderPath string `json:"root_folder_path"`
	}{RootFolderPath: root})
	mount := "/" + sanitizeTestName(t.Name())
	if _, err := op.CreateStorage(ctx, model.Storage{
		Driver:    "S3RedirectTestLocal",
		MountPath: mount,
		Addition:  string(addition),
	}); err != nil {
		t.Fatal(err)
	}
	if err := op.SaveSettingItem(&model.SettingItem{
		Key:   conf.S3Buckets,
		Value: `[{"name":"redir","path":"` + mount + `"}]`,
	}); err != nil {
		t.Fatal(err)
	}

	next := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("proxied"))
	})
	handler := redirectHandler(next, nil)

	prev := conf.Conf.S3.DisableRedirect
	t.Cleanup(func() { conf.Conf.S3.DisableRedirect = prev })

	// Default (DisableRedirect=false): 302 redirect.
	conf.Conf.S3.DisableRedirect = false
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/redir/f.txt", nil))
	if rec.Code != http.StatusFound || rec.Header().Get("Location") != "https://cdn.example.com/direct-object" {
		t.Fatalf("with DisableRedirect=false: status=%d location=%q, want 302", rec.Code, rec.Header().Get("Location"))
	}

	// DisableRedirect=true: falls through to next handler (proxy).
	conf.Conf.S3.DisableRedirect = true
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/redir/f.txt", nil))
	if rec.Code != http.StatusOK || !bytes.Equal(rec.Body.Bytes(), []byte("proxied")) {
		t.Fatalf("with DisableRedirect=true: status=%d body=%q, want 200 proxied", rec.Code, rec.Body.String())
	}
}

func TestAnchorValidationWithGCIDHash(t *testing.T) {
	objV1 := &model.Object{
		Name:     "video.mp4",
		Size:     1000,
		HashInfo: utils.NewHashInfo(hash_extend.GCID, "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"),
	}
	objV2 := &model.Object{
		Name:     "video.mp4",
		Size:     1000,
		HashInfo: utils.NewHashInfo(hash_extend.GCID, "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"),
	}

	rec := &model.S3ObjectMeta{
		Path:       "/thunder/video.mp4",
		ETag:       `"0123456789abcdef0123456789abcdef"`,
		Size:       1000,
		RemoteHash: extractRemoteHash(objV1),
	}

	if !isMetaValidForObj(rec, objV1) {
		t.Fatal("expected record to match objV1")
	}
	if isMetaValidForObj(rec, objV2) {
		t.Fatal("expected record to be invalidated when GCID changes even with identical size")
	}
	// Fallback ETag for a GCID-only driver must be empty (Option A: never forge MD5).
	if got := fallbackETag(objV2); got != "" {
		t.Fatalf("fallbackETag(GCID-only) = %q, want empty", got)
	}
	// Fallback ETag when driver exposes real MD5 must return quoted MD5.
	objWithMD5 := &model.Object{
		Name:     "a.bin",
		Size:     10,
		HashInfo: utils.NewHashInfo(utils.MD5, "ABCDEF0123456789ABCDEF0123456789"),
	}
	if got := fallbackETag(objWithMD5); got != `"abcdef0123456789abcdef0123456789"` {
		t.Fatalf("fallbackETag(MD5) = %q", got)
	}
}

func TestS3DeleteCleanEmptyDirsPreservesHiddenDotfile(t *testing.T) {
	ctx := context.Background()
	prevClean := conf.Conf.S3.CleanEmptyDirs
	conf.Conf.S3.CleanEmptyDirs = true
	t.Cleanup(func() { conf.Conf.S3.CleanEmptyDirs = prevClean })

	localRoot := t.TempDir()
	mount := "/" + sanitizeTestName(t.Name())
	addition, _ := json.Marshal(struct {
		RootFolderPath string `json:"root_folder_path"`
		ShowHidden     bool   `json:"show_hidden"`
		Thumbnail      bool   `json:"thumbnail"`
	}{
		RootFolderPath: localRoot,
		ShowHidden:     false, // dotfiles are hidden from fs.List
		Thumbnail:      false,
	})
	if _, err := op.CreateStorage(ctx, model.Storage{
		Driver:    "Local",
		MountPath: mount,
		Addition:  string(addition),
	}); err != nil {
		t.Fatalf("create local storage: %+v", err)
	}
	if err := op.SaveSettingItem(&model.SettingItem{
		Key:   conf.S3Buckets,
		Value: `[{"name":"hidb","path":"` + mount + `"}]`,
	}); err != nil {
		t.Fatal(err)
	}

	b := newBackend().(*s3Backend)
	if _, err := b.PutObject(ctx, "hidb", "sub/visible.txt", nil, strings.NewReader("hi"), 2); err != nil {
		t.Fatalf("PutObject: %+v", err)
	}
	dotfilePath := filepath.Join(localRoot, "sub", ".keep")
	if err := os.WriteFile(dotfilePath, []byte("keep"), 0o644); err != nil {
		t.Fatal(err)
	}

	if _, err := b.DeleteObject(ctx, "hidb", "sub/visible.txt"); err != nil {
		t.Fatalf("DeleteObject: %+v", err)
	}

	// .keep and its parent directory MUST remain intact even though fs.List hides dotfiles.
	if got, err := os.ReadFile(dotfilePath); err != nil || string(got) != "keep" {
		t.Fatalf("hidden dotfile .keep was lost after deleting visible sibling: got=(%q, %v)", got, err)
	}
}

// cachedGCIDDriver simulates a driver like Thunder: NoCache=false, Put returns
// nil without returning an object (so op.Put inserts a hashless model.Temp into
// dirCache), while List returns the real object carrying its GCID hash.
type cachedGCIDDriver struct {
	local.Local
	listCalls int
}

func (d *cachedGCIDDriver) Config() driver.Config {
	c := d.Local.Config()
	c.NoCache = false
	return c
}

func (d *cachedGCIDDriver) List(ctx context.Context, dir model.Obj, args model.ListArgs) ([]model.Obj, error) {
	d.listCalls++
	objs, err := d.Local.List(ctx, dir, args)
	if err != nil {
		return nil, err
	}
	out := make([]model.Obj, len(objs))
	for i, o := range objs {
		if o.IsDir() {
			out[i] = o
			continue
		}
		data, rerr := os.ReadFile(o.GetPath())
		if rerr != nil {
			return nil, rerr
		}
		h := hash_extend.NewGcid(int64(len(data)))
		_, _ = h.Write(data)
		out[i] = &model.Object{
			ID:       o.GetID(),
			Path:     o.GetPath(),
			Name:     o.GetName(),
			Size:     o.GetSize(),
			Modified: o.ModTime(),
			HashInfo: utils.NewHashInfo(hash_extend.GCID, hex.EncodeToString(h.Sum(nil))),
		}
	}
	return out, nil
}

type namedCachedGCIDDriver struct {
	cachedGCIDDriver
}

func (d *namedCachedGCIDDriver) Config() driver.Config {
	c := d.cachedGCIDDriver.Config()
	c.Name = "TestNamedCachedGCID"
	return c
}

func (d *namedCachedGCIDDriver) Get(ctx context.Context, p string) (model.Obj, error) {
	return nil, errs.NotImplement
}

func TestS3PersistMetaSurvivesCacheRefreshWithTempPlaceholder(t *testing.T) {
	ctx := context.Background()
	op.RegisterDriver(func() driver.Driver { return &namedCachedGCIDDriver{} })

	root := t.TempDir()
	mount := "/" + sanitizeTestName(t.Name())
	addition, _ := json.Marshal(struct {
		RootFolderPath string `json:"root_folder_path"`
		Thumbnail      bool   `json:"thumbnail"`
	}{RootFolderPath: root, Thumbnail: false})
	if _, err := op.CreateStorage(ctx, model.Storage{
		Driver:    "TestNamedCachedGCID",
		MountPath: mount,
		Addition:  string(addition),
	}); err != nil {
		t.Fatalf("create storage: %+v", err)
	}
	if err := op.SaveSettingItem(&model.SettingItem{
		Key:   conf.S3Buckets,
		Value: `[{"name":"cacheb","path":"` + mount + `"}]`,
	}); err != nil {
		t.Fatal(err)
	}

	b := newBackend().(*s3Backend)
	// Warm dirCache on the bucket root so op.Put inserts a model.Temp placeholder.
	if _, err := b.ListBucket(ctx, "cacheb", nil, gofakes3.ListBucketPage{MaxKeys: 10}); err != nil {
		t.Fatalf("warm ListBucket: %+v", err)
	}

	payload := "thunder-cached-content"
	if _, err := b.PutObject(ctx, "cacheb", "doc.txt", map[string]string{
		"X-Amz-Meta-Tag": "keep-after-refresh",
	}, strings.NewReader(payload), int64(len(payload))); err != nil {
		t.Fatalf("PutObject: %+v", err)
	}

	// Explicitly refresh the directory cache (simulating cache expiry / refresh).
	storage, _, err := op.GetStorageAndActualPath(mount)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := op.List(ctx, storage, "/", model.ListArgs{Refresh: true}); err != nil {
		t.Fatalf("refresh op.List: %+v", err)
	}

	head, err := b.HeadObject(ctx, "cacheb", "doc.txt")
	if err != nil {
		t.Fatalf("HeadObject after refresh: %+v", err)
	}
	if head.ETag != md5Quoted(payload) {
		t.Fatalf("ETag after cache refresh = %q, want %q", head.ETag, md5Quoted(payload))
	}
	if head.Metadata["X-Amz-Meta-Tag"] != "keep-after-refresh" {
		t.Fatalf("Metadata after cache refresh = %#v, lost user metadata", head.Metadata)
	}
}

type failingReadDriver struct {
	local.Local
}

func (d *failingReadDriver) Config() driver.Config {
	c := d.Local.Config()
	c.Name = "TestFailingReadDriver"
	return c
}

func (d *failingReadDriver) Get(ctx context.Context, p string) (model.Obj, error) {
	return nil, os.ErrDeadlineExceeded
}

func (d *failingReadDriver) List(ctx context.Context, dir model.Obj, args model.ListArgs) ([]model.Obj, error) {
	return nil, os.ErrDeadlineExceeded
}

func TestS3ListBucketPropagatesStorageError(t *testing.T) {
	ctx := context.Background()
	op.RegisterDriver(func() driver.Driver { return &failingReadDriver{} })

	root := t.TempDir()
	mount := "/" + sanitizeTestName(t.Name())
	addition, _ := json.Marshal(struct {
		RootFolderPath string `json:"root_folder_path"`
		Thumbnail      bool   `json:"thumbnail"`
	}{RootFolderPath: root, Thumbnail: false})
	if _, err := op.CreateStorage(ctx, model.Storage{
		Driver:    "TestFailingReadDriver",
		MountPath: mount,
		Addition:  string(addition),
	}); err != nil {
		t.Fatalf("create storage: %+v", err)
	}
	if err := op.SaveSettingItem(&model.SettingItem{
		Key:   conf.S3Buckets,
		Value: `[{"name":"failb","path":"` + mount + `"}]`,
	}); err != nil {
		t.Fatal(err)
	}

	b := newBackend().(*s3Backend)
	if res, err := b.ListBucket(ctx, "failb", nil, gofakes3.ListBucketPage{MaxKeys: 10}); err == nil {
		t.Fatalf("expected ListBucket to propagate storage error, got nil err and list=%+v", res)
	}
}

func TestS3SelfCopyPropagatesMetaPersistError(t *testing.T) {
	ctx := context.Background()
	b, _ := setupMultipartBackend(t)

	if _, err := b.PutObject(ctx, "mp", "self.txt", map[string]string{
		"X-Amz-Meta-Tag": "v1",
	}, strings.NewReader("data"), 4); err != nil {
		t.Fatalf("PutObject: %+v", err)
	}

	prevUpsert := upsertS3ObjectMetaFn
	upsertS3ObjectMetaFn = func(*model.S3ObjectMeta) error {
		return os.ErrPermission
	}
	t.Cleanup(func() { upsertS3ObjectMetaFn = prevUpsert })

	if _, err := b.CopyObject(ctx, "mp", "self.txt", "mp", "self.txt", map[string]string{
		"X-Amz-Metadata-Directive": "REPLACE",
		"X-Amz-Meta-Tag":           "v2",
	}); err == nil {
		t.Fatal("expected self CopyObject(REPLACE) to fail when metadata DB write fails")
	}
}
