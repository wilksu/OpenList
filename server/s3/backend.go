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
	"github.com/OpenListTeam/OpenList/v4/internal/errs"
	"github.com/OpenListTeam/OpenList/v4/internal/fs"
	"github.com/OpenListTeam/OpenList/v4/internal/model"
	"github.com/OpenListTeam/OpenList/v4/internal/op"
	"github.com/OpenListTeam/OpenList/v4/internal/setting"
	"github.com/OpenListTeam/OpenList/v4/internal/stream"
	"github.com/OpenListTeam/OpenList/v4/pkg/http_range"
	"github.com/OpenListTeam/OpenList/v4/pkg/utils"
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
	listDir func(context.Context, string) ([]model.Obj, error)
	uploads *sync.Map // map[gofakes3.UploadID]*multipartState
	dirMu   sync.RWMutex
}

// newBackend creates a new SimpleBucketBackend.
func newBackend() gofakes3.Backend {
	b := &s3Backend{
		uploads: new(sync.Map),
		listDir: getDirEntries,
	}
	b.startReaper()
	return b
}

// ListBuckets always returns the default bucket.
func (b *s3Backend) ListBuckets(ctx context.Context) ([]gofakes3.BucketInfo, error) {
	buckets, err := getAndParseBuckets()
	if err != nil {
		return nil, err
	}
	var response []gofakes3.BucketInfo
	for _, b := range buckets {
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
	md5Hasher := md5.New()
	var body io.Reader = input
	if input != nil {
		body = io.TeeReader(input, md5Hasher)
	}
	fp, isDir, err := b.putStream(ctx, bucketName, objectName, meta, body, size)
	if err != nil {
		return result, err
	}
	if !isDir {
		if body != nil {
			if _, err := utils.CopyWithBuffer(io.Discard, body); err != nil {
				return result, err
			}
		}
		md5Hex := hex.EncodeToString(md5Hasher.Sum(nil))
		etag := fmt.Sprintf("%q", md5Hex)
		if err := b.persistObjectMeta(ctx, fp, etag, md5Hex, meta, size); err != nil {
			return result, err
		}
	}
	return result, nil
}

// putStream stores the given object into the underlying storage. It is shared
// by PutObject and the multipart-upload Complete step so both paths apply the
// same directory creation, metadata and ignore rules.
func (b *s3Backend) putStream(
	ctx context.Context, bucketName, objectName string,
	meta map[string]string,
	input io.Reader, size int64,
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

	obj := model.Object{
		Name:     path.Base(fp),
		Size:     size,
		Modified: ti,
		Ctime:    time.Now(),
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

// DeleteMulti deletes multiple objects in a single request.
func (b *s3Backend) DeleteMulti(ctx context.Context, bucketName string, objects ...string) (result gofakes3.MultiDeleteResult, rerr error) {
	for _, object := range objects {
		if err := b.deleteObject(ctx, bucketName, object); err != nil {
			log.Errorf("delete object failed: %v", err)
			result.Error = append(result.Error, gofakes3.ErrorResult{
				Code:    gofakes3.ErrInternal,
				Message: gofakes3.ErrInternal.Message(),
				Key:     object,
			})
		} else {
			result.Deleted = append(result.Deleted, gofakes3.ObjectID{
				Key: object,
			})
		}
	}

	return result, nil
}

// DeleteObject deletes the object with the given name.
func (b *s3Backend) DeleteObject(ctx context.Context, bucketName, objectName string) (result gofakes3.ObjectDeleteResult, rerr error) {
	return result, b.deleteObject(ctx, bucketName, objectName)
}

// deleteObject deletes the object from the filesystem.
func (b *s3Backend) deleteObject(ctx context.Context, bucketName, objectName string) error {
	bucket, err := getBucketByName(bucketName)
	if err != nil {
		return err
	}
	bucketPath := bucket.Path

	fp, err := resolveBucketObjectPath(bucketPath, objectName)
	if err != nil {
		return err
	}
	metaCtx := withNearestMeta(ctx, fp)
	// S3 does not report an error when attempting to delete a key that does not exist, so
	// we need to skip IsNotExist errors.
	if _, err := fs.Get(metaCtx, fp, &fs.GetArgs{}); err != nil {
		if errs.IsObjectNotFound(err) {
			b.deleteObjectMeta(fp)
			return nil
		}
		return err
	}

	if err := fs.Remove(metaCtx, fp); err != nil && !errs.IsObjectNotFound(err) {
		return err
	}
	b.deleteObjectMeta(fp)
	if conf.Conf != nil && conf.Conf.S3.CleanEmptyDirs {
		b.cleanEmptyParentDirs(metaCtx, bucketPath, fp)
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

// BucketExists checks if the bucket exists.
func (b *s3Backend) BucketExists(ctx context.Context, name string) (exists bool, err error) {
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

// CopyObject copy specified object from srcKey to dstKey.
func (b *s3Backend) CopyObject(ctx context.Context, srcBucket, srcKey, dstBucket, dstKey string, meta map[string]string) (result gofakes3.CopyObjectResult, err error) {
	if srcBucket == dstBucket && srcKey == dstKey {
		//TODO: update meta
		return result, nil
	}

	srcB, err := getBucketByName(srcBucket)
	if err != nil {
		return result, err
	}
	srcBucketPath := srcB.Path

	srcFp := path.Join(srcBucketPath, srcKey)
	fmeta, _ := op.GetNearestMeta(srcFp)
	srcNode, err := fs.Get(context.WithValue(ctx, conf.MetaKey, fmeta), srcFp, &fs.GetArgs{})

	c, err := b.GetObject(ctx, srcBucket, srcKey, nil)
	if err != nil {
		return
	}
	defer func() {
		_ = c.Contents.Close()
	}()

	for k, v := range c.Metadata {
		if _, found := meta[k]; !found && k != "X-Amz-Acl" {
			meta[k] = v
		}
	}
	if _, ok := meta["mtime"]; !ok {
		meta["mtime"] = swift.TimeToFloatString(srcNode.ModTime())
	}

	_, err = b.PutObject(ctx, dstBucket, dstKey, meta, c.Contents, c.Size)
	if err != nil {
		return
	}

	return gofakes3.CopyObjectResult{
		ETag:         `"` + hex.EncodeToString(c.Hash) + `"`,
		LastModified: gofakes3.NewContentTime(srcNode.ModTime()),
	}, nil
}
