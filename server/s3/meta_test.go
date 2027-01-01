package s3

import (
	"bytes"
	"context"
	"crypto/md5"
	"encoding/base64"
	"io"
	"net/http"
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
	if head.ETag != wantETag || head.Metadata["X-Amz-Meta-Mtime"] != "1700001234.5" || head.Metadata["X-Amz-Meta-Tag"] != "sync-test" {
		t.Fatalf("HeadObject = (ETag=%q, Meta=%#v), want ETag=%q", head.ETag, head.Metadata, wantETag)
	}

	gotObj, err := restarted.GetObject(ctx, "mp", "sub/doc.txt", nil)
	if err != nil {
		t.Fatalf("GetObject after restart: %+v", err)
	}
	defer gotObj.Contents.Close()
	if gotObj.ETag != wantETag || gotObj.Metadata["X-Amz-Meta-Mtime"] != "1700001234.5" {
		t.Fatalf("GetObject = (ETag=%q, Meta=%#v), want ETag=%q", gotObj.ETag, gotObj.Metadata, wantETag)
	}

	list, err := restarted.ListBucket(ctx, "mp", &gofakes3.Prefix{Prefix: "sub/", HasPrefix: true}, gofakes3.ListBucketPage{MaxKeys: 10})
	if err != nil || len(list.Contents) != 1 || list.Contents[0].ETag != wantETag {
		t.Fatalf("ListBucket = (%+v, %v), want 1 object with ETag %q", list, err, wantETag)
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
	if staleHead.ETag != "" || staleHead.Metadata["X-Amz-Meta-Tag"] != "" {
		t.Fatalf("expected stale metadata to be invalidated, got ETag=%q Meta=%#v", staleHead.ETag, staleHead.Metadata)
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
		Parts: []gofakes3.CompletedPart{{PartNumber: 1, ETag: e1}, {PartNumber: 2, ETag: e2}},
	})
	if err != nil {
		t.Fatalf("CompleteMultipartUpload: %+v", err)
	}

	restarted := newBackend().(*s3Backend)
	head, err := restarted.HeadObject(ctx, "mp", "mp/big.bin")
	if err != nil || head.ETag != completeETag || head.Metadata["X-Amz-Meta-Mtime"] != "1700009999" {
		t.Fatalf("HeadObject = (%+v, %v), want ETag=%q", head, err, completeETag)
	}
	list, err := restarted.ListBucket(ctx, "mp", &gofakes3.Prefix{Prefix: "mp/", HasPrefix: true}, gofakes3.ListBucketPage{MaxKeys: 10})
	if err != nil || len(list.Contents) != 1 || list.Contents[0].ETag != completeETag {
		t.Fatalf("ListBucket = (%+v, %v), want ETag %q", list, err, completeETag)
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
	if _, err := os.Stat(filepath.Join(localRoot, "a", "b")); !os.IsNotExist(err) {
		t.Fatalf("expected empty parent dir a/b to be removed, stat err = %v", err)
	}
	if _, err := os.Stat(filepath.Join(localRoot, "a", "keep.txt")); err != nil {
		t.Fatalf("expected sibling file a/keep.txt to remain, err = %v", err)
	}

	if _, err := b.DeleteObject(ctx, "mp", "a/keep.txt"); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(localRoot, "a")); !os.IsNotExist(err) {
		t.Fatalf("expected empty parent dir a to be removed, stat err = %v", err)
	}
	if _, err := os.Stat(localRoot); err != nil {
		t.Fatalf("bucket root must never be deleted, err = %v", err)
	}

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
	if err != nil || selfRes.ETag != wantETag {
		t.Fatalf("self CopyObject = (%+v, %v), want ETag %q", selfRes, err, wantETag)
	}
	head, err := b.HeadObject(ctx, "mp", "orig.txt")
	if err != nil || head.Metadata["X-Amz-Meta-Mtime"] != "200" || head.Metadata["X-Amz-Meta-Keep"] != "" || head.Metadata["Content-Type"] != "text/markdown" {
		t.Fatalf("after REPLACE self-copy head = (%+v, %v)", head, err)
	}

	// 2. Same-storage copy to a new nested key preserves content, ETag, and metadata.
	sameRes, err := b.CopyObject(ctx, "mp", "orig.txt", "mp", "nested/copied.txt", map[string]string{})
	if err != nil || sameRes.ETag != wantETag {
		t.Fatalf("same-storage CopyObject = (%+v, %v), want ETag %q", sameRes, err, wantETag)
	}
	copiedHead, err := b.HeadObject(ctx, "mp", "nested/copied.txt")
	if err != nil || copiedHead.ETag != wantETag || copiedHead.Metadata["X-Amz-Meta-Mtime"] != "200" {
		t.Fatalf("copied HeadObject = (%+v, %v)", copiedHead, err)
	}

	// 3. Cross-storage copy between two distinct buckets/mounts.
	otherMount := "/" + sanitizeTestName(t.Name()) + "_dst"
	mountLocalStorage(t, "Local", otherMount, true)
	srcBucket, _ := getBucketByName("mp")
	setS3Buckets(t, [][2]string{{"mp", srcBucket.Path}, {"dst", otherMount}})

	crossRes, err := b.CopyObject(ctx, "mp", "orig.txt", "dst", "cross/file.txt", map[string]string{})
	if err != nil || crossRes.ETag != wantETag {
		t.Fatalf("cross-storage CopyObject = (%+v, %v), want ETag %q", crossRes, err, wantETag)
	}
	crossObj, err := b.GetObject(ctx, "dst", "cross/file.txt", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer crossObj.Contents.Close()
	if gotBytes, _ := io.ReadAll(crossObj.Contents); string(gotBytes) != body {
		t.Fatalf("cross-storage content = %q, want %q", gotBytes, body)
	}
}

func TestEmptyDirMarkerDisabledByDefault(t *testing.T) {
	prev := conf.Conf.S3.EmptyDirMarker
	t.Cleanup(func() { conf.Conf.S3.EmptyDirMarker = prev })

	b := &s3Backend{listDir: func(context.Context, string) ([]model.Obj, error) { return nil, nil }}

	conf.Conf.S3.EmptyDirMarker = false
	got, err := b.listPage(context.Background(), "/bucket", "empty", "", false, gofakes3.ListBucketPage{MaxKeys: 10})
	if err != nil || len(got.Contents) != 0 {
		t.Fatalf("EmptyDirMarker=false got (%+v, %v), want 0 items", got, err)
	}

	conf.Conf.S3.EmptyDirMarker = true
	got, err = b.listPage(context.Background(), "/bucket", "empty", "", false, gofakes3.ListBucketPage{MaxKeys: 10})
	if err != nil || len(got.Contents) != 1 || got.Contents[0].Key != "empty/"+emptyObjectName {
		t.Fatalf("EmptyDirMarker=true got (%+v, %v), want legacy marker", got, err)
	}
}

func TestRedirectHandlerRespectsDisableRedirect(t *testing.T) {
	_, root := setupHookBucket(t, "S3RedirectTestLocal", "redir", localDriverHooks{
		config: func(c driver.Config) driver.Config {
			c.OnlyProxy = false
			c.NoLinkURL = false
			return c
		},
		link: func(context.Context, *local.Local, model.Obj, model.LinkArgs) (*model.Link, error) {
			return &model.Link{URL: "https://cdn.example.com/direct-object"}, nil
		},
	})
	if err := os.WriteFile(filepath.Join(root, "f.txt"), []byte("hi"), 0o600); err != nil {
		t.Fatal(err)
	}

	handler := redirectHandler(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("proxied"))
	}))

	prev := conf.Conf.S3.DisableRedirect
	t.Cleanup(func() { conf.Conf.S3.DisableRedirect = prev })

	conf.Conf.S3.DisableRedirect = false
	rec := doHTTP(handler, http.MethodGet, "/redir/f.txt", "", nil)
	if rec.Code != http.StatusFound || rec.Header().Get("Location") != "https://cdn.example.com/direct-object" {
		t.Fatalf("with DisableRedirect=false: status=%d location=%q, want 302", rec.Code, rec.Header().Get("Location"))
	}

	conf.Conf.S3.DisableRedirect = true
	rec = doHTTP(handler, http.MethodGet, "/redir/f.txt", "", nil)
	if rec.Code != http.StatusOK || !bytes.Equal(rec.Body.Bytes(), []byte("proxied")) {
		t.Fatalf("with DisableRedirect=true: status=%d body=%q, want 200 proxied", rec.Code, rec.Body.String())
	}
}

func TestAnchorValidationWithGCIDHash(t *testing.T) {
	objV1 := &model.Object{Name: "video.mp4", Size: 1000, HashInfo: utils.NewHashInfo(hash_extend.GCID, strings.Repeat("a", 40))}
	objV2 := &model.Object{Name: "video.mp4", Size: 1000, HashInfo: utils.NewHashInfo(hash_extend.GCID, strings.Repeat("b", 40))}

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
	if got := fallbackETag(objV2); got != "" {
		t.Fatalf("fallbackETag(GCID-only) = %q, want empty", got)
	}
	objWithMD5 := &model.Object{Name: "a.bin", Size: 10, HashInfo: utils.NewHashInfo(utils.MD5, "ABCDEF0123456789ABCDEF0123456789")}
	if got := fallbackETag(objWithMD5); got != `"abcdef0123456789abcdef0123456789"` {
		t.Fatalf("fallbackETag(MD5) = %q", got)
	}
}

func TestS3DeleteCleanEmptyDirsPreservesHiddenDotfile(t *testing.T) {
	ctx := context.Background()
	prevClean := conf.Conf.S3.CleanEmptyDirs
	conf.Conf.S3.CleanEmptyDirs = true
	t.Cleanup(func() { conf.Conf.S3.CleanEmptyDirs = prevClean })

	mount := "/" + sanitizeTestName(t.Name())
	localRoot := mountLocalStorage(t, "Local", mount, false)
	setS3Buckets(t, [][2]string{{"hidb", mount}})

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
	if got, err := os.ReadFile(dotfilePath); err != nil || string(got) != "keep" {
		t.Fatalf("hidden dotfile .keep was lost after deleting visible sibling: got=(%q, %v)", got, err)
	}
}

func TestS3PersistMetaSurvivesCacheRefreshWithTempPlaceholder(t *testing.T) {
	ctx := context.Background()
	mount, _ := mountHookStorage(t, "TestNamedCachedGCID", "", localDriverHooks{
		config: func(c driver.Config) driver.Config { c.NoCache = false; return c },
		get:    func(context.Context, *local.Local, string) (model.Obj, error) { return nil, errs.NotImplement },
		list: func(ctx context.Context, d *local.Local, dir model.Obj, args model.ListArgs) ([]model.Obj, error) {
			objs, err := d.List(ctx, dir, args)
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
				out[i] = &model.Object{
					ID: o.GetID(), Path: o.GetPath(), Name: o.GetName(),
					Size: o.GetSize(), Modified: o.ModTime(),
					HashInfo: utils.NewHashInfo(hash_extend.GCID, gcidHex(string(data))),
				}
			}
			return out, nil
		},
	})
	setS3Buckets(t, [][2]string{{"cacheb", mount}})

	b := newBackend().(*s3Backend)
	if _, err := b.ListBucket(ctx, "cacheb", nil, gofakes3.ListBucketPage{MaxKeys: 10}); err != nil {
		t.Fatalf("warm ListBucket: %+v", err)
	}
	payload := "thunder-cached-content"
	if _, err := b.PutObject(ctx, "cacheb", "doc.txt", map[string]string{
		"X-Amz-Meta-Tag": "keep-after-refresh",
	}, strings.NewReader(payload), int64(len(payload))); err != nil {
		t.Fatalf("PutObject: %+v", err)
	}

	storage, _, err := op.GetStorageAndActualPath(mount)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := op.List(ctx, storage, "/", model.ListArgs{Refresh: true}); err != nil {
		t.Fatalf("refresh op.List: %+v", err)
	}
	head, err := b.HeadObject(ctx, "cacheb", "doc.txt")
	if err != nil || head.ETag != md5Quoted(payload) || head.Metadata["X-Amz-Meta-Tag"] != "keep-after-refresh" {
		t.Fatalf("HeadObject after cache refresh = (%+v, %v), want ETag=%q", head, err, md5Quoted(payload))
	}
}

func TestS3ListBucketPropagatesStorageError(t *testing.T) {
	ctx := context.Background()
	b, _ := setupHookBucket(t, "TestFailingReadDriver", "failb", localDriverHooks{
		get: func(context.Context, *local.Local, string) (model.Obj, error) { return nil, os.ErrDeadlineExceeded },
		list: func(context.Context, *local.Local, model.Obj, model.ListArgs) ([]model.Obj, error) {
			return nil, os.ErrDeadlineExceeded
		},
	})
	if res, err := b.ListBucket(ctx, "failb", nil, gofakes3.ListBucketPage{MaxKeys: 10}); err == nil {
		t.Fatalf("expected ListBucket to propagate storage error, got nil err and list=%+v", res)
	}
}

func TestS3SelfCopyPropagatesMetaPersistError(t *testing.T) {
	ctx := context.Background()
	b, _ := setupMultipartBackend(t)

	if _, err := b.PutObject(ctx, "mp", "self.txt", map[string]string{"X-Amz-Meta-Tag": "v1"}, strings.NewReader("data"), 4); err != nil {
		t.Fatalf("PutObject: %+v", err)
	}
	prevUpsert := upsertS3ObjectMetaFn
	upsertS3ObjectMetaFn = func(*model.S3ObjectMeta) error { return os.ErrPermission }
	t.Cleanup(func() { upsertS3ObjectMetaFn = prevUpsert })

	if _, err := b.CopyObject(ctx, "mp", "self.txt", "mp", "self.txt", map[string]string{
		"X-Amz-Metadata-Directive": "REPLACE",
		"X-Amz-Meta-Tag":           "v2",
	}); err == nil {
		t.Fatal("expected self CopyObject(REPLACE) to fail when metadata DB write fails")
	}
}

func TestS3WritePathsPropagateMetaPersistErrorAndMultipartStaysRetryable(t *testing.T) {
	ctx := context.Background()
	b, _ := setupMultipartBackend(t)

	if _, err := b.PutObject(ctx, "mp", "src.txt", map[string]string{"X-Amz-Meta-Tag": "seed"}, strings.NewReader("hello-copy"), 10); err != nil {
		t.Fatalf("seed PutObject: %+v", err)
	}
	uploadID, err := b.CreateMultipartUpload(ctx, "mp", "mp-retry.bin", map[string]string{"X-Amz-Meta-Tag": "retry-ok"})
	if err != nil {
		t.Fatalf("CreateMultipartUpload: %+v", err)
	}
	e1, err := b.UploadPart(ctx, "mp", "mp-retry.bin", uploadID, 1, 5, strings.NewReader("12345"))
	if err != nil {
		t.Fatal(err)
	}
	e2, err := b.UploadPart(ctx, "mp", "mp-retry.bin", uploadID, 2, 5, strings.NewReader("67890"))
	if err != nil {
		t.Fatal(err)
	}
	completeReq := &gofakes3.CompleteMultipartUploadRequest{
		Parts: []gofakes3.CompletedPart{{PartNumber: 1, ETag: e1}, {PartNumber: 2, ETag: e2}},
	}

	prevUpsert := upsertS3ObjectMetaFn
	upsertS3ObjectMetaFn = func(*model.S3ObjectMeta) error { return os.ErrPermission }
	t.Cleanup(func() { upsertS3ObjectMetaFn = prevUpsert })

	if _, err := b.PutObject(ctx, "mp", "put-fail.txt", nil, strings.NewReader("abc"), 3); err == nil {
		t.Fatal("expected PutObject to fail when metadata DB write fails")
	}
	if _, err := b.CopyObject(ctx, "mp", "src.txt", "mp", "copy-fail.txt", map[string]string{}); err == nil {
		t.Fatal("expected native CopyObject to fail when metadata DB write fails")
	}
	if _, _, err := b.CompleteMultipartUpload(ctx, "mp", "mp-retry.bin", uploadID, completeReq); err == nil {
		t.Fatal("expected CompleteMultipartUpload to fail when metadata DB write fails")
	}

	upsertS3ObjectMetaFn = prevUpsert
	_, finalETag, err := b.CompleteMultipartUpload(ctx, "mp", "mp-retry.bin", uploadID, completeReq)
	if err != nil {
		t.Fatalf("retry CompleteMultipartUpload after DB recovery failed: %+v", err)
	}
	head, err := b.HeadObject(ctx, "mp", "mp-retry.bin")
	if err != nil || head.ETag != finalETag || head.Metadata["X-Amz-Meta-Tag"] != "retry-ok" {
		t.Fatalf("HeadObject after multipart retry = (%+v, %v), want ETag=%q tag=retry-ok", head, err, finalETag)
	}
}

func TestHTTPPutOverwriteWithBadContentMD5PreservesOriginal(t *testing.T) {
	ctx := context.Background()
	_, _ = setupMultipartBackend(t)

	h, err := NewServer(ctx)
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}

	orig := "original-content-preserved"
	origSum := md5.Sum([]byte(orig))
	origMD5B64 := base64.StdEncoding.EncodeToString(origSum[:])
	putOrig := doHTTP(h, http.MethodPut, "/mp/md5-safe.txt", orig, map[string]string{
		"Content-MD5":     origMD5B64,
		"X-Amz-Meta-Keep": "yes",
	})
	if putOrig.Code != http.StatusOK {
		t.Fatalf("initial PUT status = %d body=%s", putOrig.Code, putOrig.Body.String())
	}
	origETag := putOrig.Header().Get("ETag")

	// Overwrite with mismatched Content-MD5 must fail with 400 BadDigest and leave original intact.
	wrongSum := md5.Sum([]byte("completely-different"))
	badOverwrite := doHTTP(h, http.MethodPut, "/mp/md5-safe.txt", "corrupted-overwrite-payload", map[string]string{
		"Content-MD5":     base64.StdEncoding.EncodeToString(wrongSum[:]),
		"X-Amz-Meta-Keep": "no",
	})
	if badOverwrite.Code != http.StatusBadRequest || !strings.Contains(badOverwrite.Body.String(), "BadDigest") {
		t.Fatalf("bad Content-MD5 overwrite = (%d, %s), want 400 BadDigest", badOverwrite.Code, badOverwrite.Body.String())
	}

	getRec := doHTTP(h, http.MethodGet, "/mp/md5-safe.txt", "", nil)
	if getRec.Code != http.StatusOK {
		t.Fatalf("GET after rejected overwrite = %d body=%s", getRec.Code, getRec.Body.String())
	}
	if getRec.Body.String() != orig {
		t.Fatalf("GET body = %q, want original %q", getRec.Body.String(), orig)
	}
	if getRec.Header().Get("ETag") != origETag {
		t.Fatalf("GET ETag = %q, want original %q", getRec.Header().Get("ETag"), origETag)
	}
	if getRec.Header().Get("X-Amz-Meta-Keep") != "yes" {
		t.Fatalf("GET X-Amz-Meta-Keep = %q, want yes", getRec.Header().Get("X-Amz-Meta-Keep"))
	}
}
