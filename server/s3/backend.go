// Credits: https://pkg.go.dev/github.com/rclone/rclone@v1.65.2/cmd/serve/s3
// Package s3 implements a fake s3 server for openlist
package s3

import (
	"context"
	"crypto/md5"
	"encoding/hex"
	"fmt"
	"io"
	"path"
	"strings"
	"sync"
	"time"

	"github.com/pkg/errors"

	"github.com/OpenListTeam/OpenList/v4/internal/conf"
	"github.com/OpenListTeam/OpenList/v4/internal/db"
	"github.com/OpenListTeam/OpenList/v4/internal/driver"
	"github.com/OpenListTeam/OpenList/v4/internal/errs"
	"github.com/OpenListTeam/OpenList/v4/internal/fs"
	"github.com/OpenListTeam/OpenList/v4/internal/model"
	"github.com/OpenListTeam/OpenList/v4/internal/op"
	"github.com/OpenListTeam/OpenList/v4/internal/setting"
	"github.com/OpenListTeam/OpenList/v4/internal/stream"
	"github.com/OpenListTeam/OpenList/v4/pkg/http_range"
	"github.com/OpenListTeam/OpenList/v4/pkg/utils"
	hash_extend "github.com/OpenListTeam/OpenList/v4/pkg/utils/hash"
	"github.com/OpenListTeam/gofakes3"
	"github.com/ncw/swift/v2"
	log "github.com/sirupsen/logrus"
)

var (
	emptyPrefix = &gofakes3.Prefix{}
	timeFormat  = "Mon, 2 Jan 2006 15:04:05 GMT"
)

// s3Backend implements the gofakes3.Backend interface to make an S3
// backend for gofakes3. It also implements gofakes3.MultipartBackend so that
// multipart uploads are streamed to local temp files part-by-part and
// assembled into storage on completion, instead of being buffered in memory.
type s3Backend struct {
	listDir       func(context.Context, string) ([]model.Obj, error)
	uploads       *sync.Map // map[gofakes3.UploadID]*multipartState
	dirMu         sync.RWMutex
	onMetaChanged func()
	onReapUpload  func(bucket, object string, uploadID gofakes3.UploadID)
	metaBackup    *s3MetaBackupManager
	stopReaper    context.CancelFunc
}

// newBackend creates a new SimpleBucketBackend.
func newBackend() gofakes3.Backend {
	return newBackendWithContext(context.Background())
}

func newBackendWithContext(ctx context.Context) gofakes3.Backend {
	if ctx == nil {
		ctx = context.Background()
	}
	reaperCtx, cancelReaper := context.WithCancel(ctx)
	b := &s3Backend{
		uploads:    new(sync.Map),
		listDir:    getDirEntries,
		stopReaper: cancelReaper,
	}
	b.startReaper(reaperCtx)
	if conf.Conf != nil && conf.Conf.S3.MetaBackup.Enable && strings.TrimSpace(conf.Conf.S3.MetaBackup.Path) != "" {
		mgr := newS3MetaBackupManager(conf.Conf.S3.MetaBackup)
		b.metaBackup = mgr
		b.onMetaChanged = mgr.NotifyChanged
		mgr.Start(ctx)
	}
	return b
}

// Shutdown stops background workers (multipart reaper and metadata backup
// compaction/commit workers) gracefully before the database is closed.
func (b *s3Backend) Shutdown(ctx context.Context) {
	if b == nil {
		return
	}
	if b.stopReaper != nil {
		b.stopReaper()
	}
	if b.metaBackup != nil {
		b.metaBackup.Shutdown(ctx)
	}
}

// ListBuckets returns the buckets visible to the authenticated S3 credential.
func (b *s3Backend) ListBuckets(ctx context.Context) ([]gofakes3.BucketInfo, error) {
	buckets, err := getAndParseBuckets()
	if err != nil {
		return nil, err
	}
	key := s3AccessKeyFromContext(ctx)
	var response []gofakes3.BucketInfo
	for _, b := range buckets {
		if !allowsBucket(key, b.Name) {
			continue
		}
		node, _ := fs.Get(ctx, b.Path, &fs.GetArgs{})
		var modTime time.Time
		if node != nil {
			modTime = node.ModTime()
		}
		response = append(response, gofakes3.BucketInfo{
			// Name:         gofakes3.URLEncode(b.Name),
			Name:         b.Name,
			CreationDate: gofakes3.NewContentTime(modTime),
		})
	}
	return response, nil
}

// ListBucket lists the objects in the given bucket.
func (b *s3Backend) ListBucket(ctx context.Context, bucketName string, prefix *gofakes3.Prefix, page gofakes3.ListBucketPage) (*gofakes3.ObjectList, error) {
	bucket, err := getBucketByName(bucketName)
	if err != nil {
		return nil, err
	}
	bucketPath := bucket.Path

	if prefix == nil {
		prefix = emptyPrefix
	}

	// workaround
	if strings.TrimSpace(prefix.Prefix) == "" {
		prefix.HasPrefix = false
	}
	if strings.TrimSpace(prefix.Delimiter) == "" {
		prefix.HasDelimiter = false
	}

	p, remaining := prefixParser(prefix)
	if p != "" {
		if _, err := resolveBucketPrefixPath(bucketPath, p); err != nil {
			return nil, err
		}
	}

	response, err := b.listPage(ctx, bucketPath, p, remaining, prefix.HasDelimiter, page)
	if err == gofakes3.ErrNoSuchKey {
		// AWS just returns an empty list
		response = gofakes3.NewObjectList()
	} else if err != nil {
		return nil, err
	}

	return response, nil
}

// HeadObject returns the fileinfo for the given object name.
func (b *s3Backend) HeadObject(ctx context.Context, bucketName, objectName string) (*gofakes3.Object, error) {
	bucket, err := getBucketByName(bucketName)
	if err != nil {
		return nil, err
	}
	bucketPath := bucket.Path

	fp, err := resolveBucketObjectPath(bucketPath, objectName)
	if err != nil {
		return nil, err
	}
	node, err := fs.Get(withNearestMeta(ctx, fp), fp, &fs.GetArgs{})
	if err != nil {
		if errs.IsObjectNotFound(err) {
			_ = db.DeleteS3ObjectMeta(fp)
		}
		return nil, gofakes3.KeyNotFound(objectName)
	}

	if node.IsDir() {
		return nil, gofakes3.KeyNotFound(objectName)
	}

	size := node.GetSize()
	etag, storedMeta := resolveObjectMeta(fp, node, nil, false)

	meta := map[string]string{
		"Last-Modified": node.ModTime().Format(timeFormat),
		"Content-Type":  utils.GetMimeType(fp),
	}
	for k, v := range storedMeta {
		meta[k] = v
	}

	return &gofakes3.Object{
		Name:     objectName,
		ETag:     etag,
		Metadata: meta,
		Size:     size,
		Contents: noOpReadCloser{},
	}, nil
}

// GetObject fetchs the object from the filesystem.
func (b *s3Backend) GetObject(ctx context.Context, bucketName, objectName string, rangeRequest *gofakes3.ObjectRangeRequest) (s3Obj *gofakes3.Object, err error) {
	defer func() { err = mapBackendError(err) }()

	bucket, err := getBucketByName(bucketName)
	if err != nil {
		return nil, err
	}
	bucketPath := bucket.Path

	fp, err := resolveBucketObjectPath(bucketPath, objectName)
	if err != nil {
		return nil, err
	}
	metaCtx := withNearestMeta(ctx, fp)
	node, err := fs.Get(metaCtx, fp, &fs.GetArgs{})
	if err != nil {
		if errs.IsObjectNotFound(err) {
			_ = db.DeleteS3ObjectMeta(fp)
		}
		return nil, gofakes3.KeyNotFound(objectName)
	}

	if node.IsDir() {
		return nil, gofakes3.KeyNotFound(objectName)
	}

	link, file, err := fs.Link(metaCtx, fp, model.LinkArgs{})
	if err != nil {
		return nil, err
	}
	defer func() {
		if s3Obj == nil {
			_ = link.Close()
		}
	}()

	size := link.ContentLength
	if size <= 0 {
		size = file.GetSize()
	}
	rnge, err := rangeRequest.Range(size)
	if err != nil {
		return nil, err
	}

	rrf, err := stream.GetRangeReaderFromLink(size, link)
	if err != nil {
		return nil, fmt.Errorf("the remote storage driver need to be enhanced to support s3")
	}

	var rd io.ReadCloser
	if rnge != nil {
		rd, err = rrf.RangeRead(ctx, http_range.Range(*rnge))
	} else {
		rd, err = rrf.RangeRead(ctx, http_range.Range{Length: -1})
	}
	if err != nil {
		return nil, err
	}

	etag, storedMeta := resolveObjectMeta(fp, node, nil, false)
	meta := map[string]string{
		"Last-Modified":       node.ModTime().Format(timeFormat),
		"Content-Disposition": utils.GenerateContentDisposition(file.GetName()),
		"Content-Type":        utils.GetMimeType(fp),
	}
	for k, v := range storedMeta {
		meta[k] = v
	}
	closers := utils.NewClosers(rd, link)

	return &gofakes3.Object{
		// Name: gofakes3.URLEncode(objectName),
		Name:     objectName,
		ETag:     etag,
		Metadata: meta,
		Size:     size,
		Range:    rnge,
		Contents: utils.ReadCloser{Reader: rd, Closer: &closers},
	}, nil
}

// TouchObject creates or updates meta on specified object.
func (b *s3Backend) TouchObject(ctx context.Context, fp string, meta map[string]string) (result gofakes3.PutObjectResult, err error) {
	//TODO: implement
	return result, gofakes3.ErrNotImplemented
}

// PutObject creates or overwrites the object with the given name.
func (b *s3Backend) PutObject(
	ctx context.Context, bucketName, objectName string,
	meta map[string]string,
	input io.Reader, size int64,
) (result gofakes3.PutObjectResult, err error) {
	isDir := strings.HasSuffix(objectName, "/")
	body := input
	md5Hasher := md5.New()
	var (
		md5Hex       string
		verifiedGCID string
		staged       *stagedUpload
	)
	if !isDir && size >= 0 {
		if suppliedGCID := extractSuppliedGCID(meta, size); suppliedGCID != "" {
			staged, err = stageAndVerifyPutBody(input, size, suppliedGCID)
		} else if strings.TrimSpace(getMetaValueCaseInsensitive(meta, "Content-Md5")) != "" {
			staged, err = stageStreamToFile(input, size, md5Hasher)
		}
		if err != nil {
			return result, err
		}
		if staged != nil {
			defer func() { _ = staged.Close() }()
			body, verifiedGCID = staged.file, staged.gcid
			if staged.md5Hex != "" {
				md5Hex = staged.md5Hex
			} else {
				md5Hex = hex.EncodeToString(md5Hasher.Sum(nil))
			}
		}
	}
	if staged == nil && input != nil {
		body = io.TeeReader(input, md5Hasher)
	}
	fp, isDir, err := b.putStream(ctx, bucketName, objectName, meta, body, size, verifiedGCID)
	if err != nil {
		return result, err
	}
	if !isDir {
		if staged == nil {
			if body != nil {
				if _, err := utils.CopyWithBuffer(io.Discard, body); err != nil {
					return result, err
				}
			}
			md5Hex = hex.EncodeToString(md5Hasher.Sum(nil))
		}
		if err := b.persistObjectMeta(ctx, fp, fmt.Sprintf("%q", md5Hex), md5Hex, meta, size); err != nil {
			return result, err
		}
	}
	return result, nil
}

// putStream stores the given object into the underlying storage. It is shared
// by PutObject and the multipart-upload Complete step so both paths apply the
// same directory creation, metadata and ignore rules. Callers MUST only pass a
// verifiedGCID whose value has been verified against the exact payload bytes.
func (b *s3Backend) putStream(
	ctx context.Context, bucketName, objectName string,
	meta map[string]string,
	input io.Reader, size int64, verifiedGCID string,
) (string, bool, error) {
	bucket, err := getBucketByName(bucketName)
	if err != nil {
		return "", false, err
	}
	bucketPath := bucket.Path

	isDir := strings.HasSuffix(objectName, "/")
	log.Debugf("isDir: %v", isDir)

	fp, err := resolveBucketObjectPath(bucketPath, objectName)
	if err != nil {
		return "", false, err
	}
	log.Debugf("fp: %s, bucketPath: %s, objectName: %s", fp, bucketPath, objectName)

	var reqPath string
	if isDir {
		reqPath = fp + "/"
	} else {
		reqPath = path.Dir(fp)
	}
	log.Debugf("reqPath: %s", reqPath)
	ctx = withNearestMeta(ctx, fp)

	// Hold dirMu.RLock across directory creation and upload so concurrent
	// uploads still run in parallel while never racing with cleanEmptyParentDirs.
	b.dirMu.RLock()
	defer b.dirMu.RUnlock()

	_, err = fs.Get(ctx, reqPath, &fs.GetArgs{})
	if err != nil {
		if errs.IsObjectNotFound(err) && strings.Contains(objectName, "/") {
			log.Debugf("reqPath: %s not found and objectName contains /, need to makeDir", reqPath)
			err = fs.MakeDir(ctx, reqPath)
			if err != nil {
				return "", false, errors.WithMessagef(err, "failed to makeDir, reqPath: %s", reqPath)
			}
		} else {
			return "", false, gofakes3.KeyNotFound(objectName)
		}
	}

	if isDir {
		return fp, true, nil
	}

	var ti time.Time

	if val, ok := meta["X-Amz-Meta-Mtime"]; ok {
		ti, _ = swift.FloatStringToTime(val)
	}

	if val, ok := meta["mtime"]; ok {
		ti, _ = swift.FloatStringToTime(val)
	}

	// If Modified is not set, use current time
	if ti.IsZero() {
		ti = time.Now()
	}

	var hashInfo utils.HashInfo
	if size >= 0 && verifiedGCID != "" {
		hashInfo = utils.NewHashInfo(hash_extend.GCID, verifiedGCID)
	}

	obj := model.Object{
		Name:     path.Base(fp),
		Size:     size,
		Modified: ti,
		Ctime:    time.Now(),
		HashInfo: hashInfo,
	}
	// Check if system file should be ignored
	if setting.GetBool(conf.IgnoreSystemFiles) && utils.IsSystemFile(obj.Name) {
		return "", false, errs.IgnoredSystemFile
	}
	fsStream := &stream.FileStream{
		Obj:      &obj,
		Reader:   input,
		Mimetype: meta["Content-Type"],
	}
	if fsStream.Mimetype == "" {
		fsStream.Mimetype = "application/octet-stream"
	}

	err = fs.PutDirectly(ctx, reqPath, fsStream)
	if err != nil {
		return "", false, err
	}

	return fp, false, nil
}

// DeleteMulti deletes multiple objects in a single request, batching persisted
// metadata deletions into one DB transaction and one cloud delta segment.
func (b *s3Backend) DeleteMulti(ctx context.Context, bucketName string, objects ...string) (result gofakes3.MultiDeleteResult, rerr error) {
	bucket, err := getBucketByName(bucketName)
	if err != nil {
		return result, err
	}
	type pendingDeleted struct {
		key, fp string
		existed bool
	}
	pending := make([]pendingDeleted, 0, len(objects))
	fps := make([]string, 0, len(objects))
	for _, object := range objects {
		fp, existed, err := b.deleteStorageObject(ctx, bucket.Path, object)
		if err != nil {
			log.Errorf("delete object failed: %v", err)
			result.Error = append(result.Error, gofakes3.ErrorResult{Code: gofakes3.ErrInternal, Message: gofakes3.ErrInternal.Message(), Key: object})
			continue
		}
		pending = append(pending, pendingDeleted{key: object, fp: fp, existed: existed})
		fps = append(fps, fp)
	}
	if len(pending) == 0 {
		return result, nil
	}
	if err := b.deleteObjectMeta(ctx, fps...); err != nil {
		log.Errorf("delete objects metadata failed: %v", err)
		for _, item := range pending {
			result.Error = append(result.Error, gofakes3.ErrorResult{Code: gofakes3.ErrInternal, Message: gofakes3.ErrInternal.Message(), Key: item.key})
		}
		return result, nil
	}
	cleanDirs := conf.Conf != nil && conf.Conf.S3.CleanEmptyDirs
	for _, item := range pending {
		result.Deleted = append(result.Deleted, gofakes3.ObjectID{Key: item.key})
		if cleanDirs && item.existed {
			b.cleanEmptyParentDirs(withNearestMeta(ctx, item.fp), bucket.Path, item.fp)
		}
	}
	return result, nil
}

// DeleteObject deletes the object with the given name.
func (b *s3Backend) DeleteObject(ctx context.Context, bucketName, objectName string) (result gofakes3.ObjectDeleteResult, rerr error) {
	return result, b.deleteObject(ctx, bucketName, objectName)
}

func (b *s3Backend) deleteStorageObject(ctx context.Context, bucketPath, objectName string) (fp string, existed bool, err error) {
	fp, err = resolveBucketObjectPath(bucketPath, objectName)
	if err != nil {
		return "", false, err
	}
	metaCtx := withNearestMeta(ctx, fp)
	// S3 does not report an error when attempting to delete a key that does not exist, so
	// we need to skip IsNotExist errors.
	if _, err := fs.Get(metaCtx, fp, &fs.GetArgs{}); err != nil {
		if errs.IsObjectNotFound(err) {
			return fp, false, nil
		}
		return "", false, err
	}
	if err := fs.Remove(metaCtx, fp); err != nil && !errs.IsObjectNotFound(err) {
		return "", false, err
	}
	return fp, true, nil
}

// deleteObject deletes the object from the filesystem.
func (b *s3Backend) deleteObject(ctx context.Context, bucketName, objectName string) error {
	bucket, err := getBucketByName(bucketName)
	if err != nil {
		return err
	}
	fp, existed, err := b.deleteStorageObject(ctx, bucket.Path, objectName)
	if err != nil {
		return err
	}
	if err := b.deleteObjectMeta(ctx, fp); err != nil {
		return err
	}
	if existed && conf.Conf != nil && conf.Conf.S3.CleanEmptyDirs {
		b.cleanEmptyParentDirs(withNearestMeta(ctx, fp), bucket.Path, fp)
	}
	return nil
}

// cleanEmptyParentDirs removes parent directories left genuinely empty after
// deleting an object, stopping strictly before the bucket root path and never
// removing any storage mountpoint. Only drivers implementing
// driver.RemoveEmptyDir (atomic non-recursive rmdir) are cleaned so hidden
// files (such as dotfiles filtered by fs.List) are never recursively deleted.
func (b *s3Backend) cleanEmptyParentDirs(ctx context.Context, bucketPath, deletedPath string) {
	b.dirMu.Lock()
	defer b.dirMu.Unlock()

	root := path.Clean("/" + strings.TrimPrefix(bucketPath, "/"))
	dir := path.Dir(path.Clean(deletedPath))
	for dir != root && dir != "/" && dir != "." && (root == "/" || strings.HasPrefix(dir, root+"/")) {
		storage, actualPath, err := op.GetStorageAndActualPath(dir)
		if err != nil || actualPath == "" || actualPath == "/" {
			return
		}
		if err := op.RemoveEmptyDir(ctx, storage, actualPath); err != nil {
			return
		}
		dir = path.Dir(dir)
	}
}

// CreateBucket creates a new bucket.
func (b *s3Backend) CreateBucket(ctx context.Context, name string) error {
	return gofakes3.ErrNotImplemented
}

// DeleteBucket deletes the bucket with the given name.
func (b *s3Backend) DeleteBucket(ctx context.Context, name string) error {
	return gofakes3.ErrNotImplemented
}

// BucketExists checks if the bucket exists and is visible to the caller's key.
func (b *s3Backend) BucketExists(ctx context.Context, name string) (exists bool, err error) {
	if !allowsBucket(s3AccessKeyFromContext(ctx), name) {
		return false, nil
	}
	buckets, err := getAndParseBuckets()
	if err != nil {
		return false, err
	}
	for _, b := range buckets {
		if b.Name == name {
			return true, nil
		}
	}
	return false, nil
}

func storageSupportsNativeCopy(s driver.Driver) bool {
	if s == nil {
		return false
	}
	if _, ok := s.(driver.Copy); ok {
		return true
	}
	if _, ok := s.(driver.CopyResult); ok {
		return true
	}
	return false
}

// CopyObject copies an object from srcBucket/srcKey to dstBucket/dstKey.
// Self-copies update persisted metadata in place (used by sync clients such as
// rclone to update X-Amz-Meta-Mtime), non-overwriting same-storage copies prefer
// server-side native fs.CopyTo, and overwrites or cross-storage copies stream
// via GetObject + PutObject so an existing destination is never deleted before
// the new copy succeeds.
func (b *s3Backend) CopyObject(ctx context.Context, srcBucket, srcKey, dstBucket, dstKey string, meta map[string]string) (result gofakes3.CopyObjectResult, err error) {
	if key := s3AccessKeyFromContext(ctx); key != nil {
		if key.ReadOnly || !allowsBucket(key, srcBucket) || !allowsBucket(key, dstBucket) {
			return result, gofakes3.ErrorMessage(gofakes3.ErrInvalidArgument, "access denied for copy bucket")
		}
	}
	srcB, err := getBucketByName(srcBucket)
	if err != nil {
		return result, err
	}
	dstB, err := getBucketByName(dstBucket)
	if err != nil {
		return result, err
	}

	srcFp, err := resolveBucketObjectPath(srcB.Path, srcKey)
	if err != nil {
		return result, err
	}
	dstFp, err := resolveBucketObjectPath(dstB.Path, dstKey)
	if err != nil {
		return result, err
	}

	srcCtx := withNearestMeta(ctx, srcFp)
	srcNode, err := fs.Get(srcCtx, srcFp, &fs.GetArgs{})
	if err != nil || srcNode.IsDir() {
		return result, gofakes3.KeyNotFound(srcKey)
	}

	srcETag, srcMD5, srcStoredMeta := resolveObjectMetaFull(srcFp, srcNode, nil, false)

	directive := strings.ToUpper(strings.TrimSpace(getMetaValueCaseInsensitive(meta, "X-Amz-Metadata-Directive")))
	dstMeta := make(map[string]string)
	if directive == "REPLACE" {
		for k, v := range filterStoredMetadata(meta) {
			dstMeta[k] = v
		}
	} else {
		for k, v := range srcStoredMeta {
			dstMeta[k] = v
		}
	}
	if getMetaValueCaseInsensitive(dstMeta, "Content-Type") == "" {
		dstMeta["Content-Type"] = utils.GetMimeType(dstFp)
	}

	// Self-copy updates metadata in place without re-uploading object data.
	if srcFp == dstFp {
		if err := b.persistObjectMeta(srcCtx, dstFp, srcETag, srcMD5, dstMeta, srcNode.GetSize()); err != nil {
			return result, err
		}
		return gofakes3.CopyObjectResult{
			ETag:         srcETag,
			LastModified: gofakes3.NewContentTime(srcNode.ModTime()),
		}, nil
	}

	dstCtx := withNearestMeta(ctx, dstFp)

	// Prefer native same-storage server-side copy when both paths reside on the
	// same underlying storage, the driver natively supports copy, and dstFp does
	// not already exist (avoids destructive delete-before-copy on overwrite).
	srcStorage, srcStorageErr := fs.GetStorage(srcFp, &fs.GetStoragesArgs{})
	dstStorage, dstStorageErr := fs.GetStorage(dstFp, &fs.GetStoragesArgs{})
	if srcStorageErr == nil && dstStorageErr == nil &&
		srcStorage.GetStorage() == dstStorage.GetStorage() &&
		storageSupportsNativeCopy(srcStorage) {
		_, dstExistsErr := fs.Get(dstCtx, dstFp, &fs.GetArgs{NoLog: true})
		if errs.IsObjectNotFound(dstExistsErr) {
			b.dirMu.RLock()
			dstDir := path.Dir(dstFp)
			mkErr := ensureParentDir(dstCtx, dstDir)
			var copyErr error
			if mkErr == nil {
				_, copyErr = fs.CopyTo(context.WithValue(dstCtx, conf.NoTaskKey, struct{}{}), srcFp, dstDir, path.Base(dstFp))
			}
			b.dirMu.RUnlock()
			if mkErr != nil {
				return result, errors.WithMessagef(mkErr, "failed to makeDir, reqPath: %s", dstDir)
			}
			if copyErr == nil {
				if err := b.persistObjectMeta(dstCtx, dstFp, srcETag, srcMD5, dstMeta, srcNode.GetSize()); err != nil {
					return result, err
				}
				modTime := srcNode.ModTime()
				if dstNode, getErr := fs.Get(dstCtx, dstFp, &fs.GetArgs{}); getErr == nil && dstNode != nil {
					modTime = dstNode.ModTime()
				}
				return gofakes3.CopyObjectResult{
					ETag:         srcETag,
					LastModified: gofakes3.NewContentTime(modTime),
				}, nil
			}
			if !errs.IsNotImplementError(copyErr) && !errs.IsNotSupportError(copyErr) {
				return result, copyErr
			}
		}
	}

	// Cross-storage, overwrite, or fallback streaming copy.
	c, err := b.GetObject(ctx, srcBucket, srcKey, nil)
	if err != nil {
		return result, err
	}
	defer func() {
		_ = c.Contents.Close()
	}()

	if getMetaValueCaseInsensitive(dstMeta, "mtime") == "" && getMetaValueCaseInsensitive(dstMeta, "X-Amz-Meta-Mtime") == "" {
		dstMeta["mtime"] = swift.TimeToFloatString(srcNode.ModTime())
	}

	_, err = b.PutObject(ctx, dstBucket, dstKey, dstMeta, c.Contents, c.Size)
	if err != nil {
		return result, err
	}

	modTime := srcNode.ModTime()
	dstETag := srcETag
	if dstNode, getErr := fs.Get(dstCtx, dstFp, &fs.GetArgs{}); getErr == nil && dstNode != nil {
		modTime = dstNode.ModTime()
		dstETag, _ = resolveObjectMeta(dstFp, dstNode, nil, false)
	}
	return gofakes3.CopyObjectResult{
		ETag:         dstETag,
		LastModified: gofakes3.NewContentTime(modTime),
	}, nil
}
