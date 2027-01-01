// Credits: https://pkg.go.dev/github.com/rclone/rclone@v1.65.2/cmd/serve/s3
// Package s3 implements a fake s3 server for openlist
package s3

import (
	"context"
	"crypto/md5"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"

	"github.com/OpenListTeam/OpenList/v4/internal/conf"
	"github.com/OpenListTeam/OpenList/v4/pkg/utils"
	"github.com/OpenListTeam/gofakes3"
	log "github.com/sirupsen/logrus"
)

// Compile-time assertions that s3Backend implements both the base Backend and
// the optional MultipartBackend interface from gofakes3.
var (
	_ gofakes3.Backend          = (*s3Backend)(nil)
	_ gofakes3.MultipartBackend = (*s3Backend)(nil)
)

// multipartPart records a single uploaded part on disk.
type multipartPart struct {
	path    string
	size    int64
	md5hex  string // unquoted lowercase hex
	updated time.Time
}

// multipartState tracks one in-progress multipart upload.
//
// Concurrency: gofakes3 does not serialize operations for the same uploadID,
// so concurrent UploadPart/Complete/Abort calls may overlap. The parts map is
// protected by mu. Each part is written to its own file inside dir, so
// concurrent UploadPart calls for different part numbers are safe without
// additional locking. lastActivity is updated under mu on create and on each
// part upload so the reaper can make a consistent expiry decision.
type multipartState struct {
	bucket       string
	object       string
	meta         map[string]string
	dir          string
	created      time.Time
	lastActivity time.Time // updated under mu on create and each part upload

	mu              sync.Mutex
	parts           map[int]*multipartPart
	activeCompletes int
	pendingCleanup  bool
}

// CreateMultipartUpload begins a new multipart upload. Parts are streamed to
// local temp files so that large uploads do not need to be buffered in memory.
//
// It implements gofakes3.MultipartBackend.
func (b *s3Backend) CreateMultipartUpload(ctx context.Context, bucket, object string, meta map[string]string) (gofakes3.UploadID, error) {
	bkt, err := getBucketByName(bucket)
	if err != nil {
		return "", err
	}
	if _, err := resolveBucketObjectPath(bkt.Path, object); err != nil {
		return "", err
	}

	tempDir := conf.Conf.TempDir
	if tempDir == "" {
		tempDir = os.TempDir()
	}
	dir, err := os.MkdirTemp(tempDir, "s3-multipart-*")
	if err != nil {
		return "", fmt.Errorf("create multipart upload dir: %w", err)
	}

	uploadID := gofakes3.UploadID(strings.ReplaceAll(uuid.NewString(), "-", ""))
	now := time.Now()
	state := &multipartState{
		bucket:       bucket,
		object:       object,
		meta:         meta,
		dir:          dir,
		created:      now,
		lastActivity: now,
		parts:        map[int]*multipartPart{},
	}

	b.uploads.Store(uploadID, state)
	log.Debugf("s3 multipart: created upload %s for %s/%s", uploadID, bucket, object)
	return uploadID, nil
}

// loadMultipartUpload retrieves an in-progress upload and verifies that it
// belongs to the requested bucket and object key, preventing cross-bucket
// uploadID tampering under multi-key access control.
func (b *s3Backend) loadMultipartUpload(uploadID gofakes3.UploadID, bucket, object string) (*multipartState, error) {
	val, ok := b.uploads.Load(uploadID)
	if !ok {
		return nil, gofakes3.ErrNoSuchUpload
	}
	state := val.(*multipartState)
	if state.bucket != bucket || state.object != object {
		return nil, gofakes3.ErrNoSuchUpload
	}
	return state, nil
}

// UploadPart writes a single part to disk and returns its (quoted) MD5 etag.
//
// It implements gofakes3.MultipartBackend. The body must contain exactly
// contentLength bytes; a short read is reported as ErrIncompleteBody so a
// truncated client request is never silently stored.
func (b *s3Backend) UploadPart(ctx context.Context, bucket, object string, uploadID gofakes3.UploadID, partNumber int, contentLength int64, body io.Reader) (string, error) {
	if partNumber <= 0 || partNumber > gofakes3.MaxUploadPartNumber {
		return "", gofakes3.ErrInvalidPart
	}

	state, err := b.loadMultipartUpload(uploadID, bucket, object)
	if err != nil {
		return "", err
	}

	f, err := os.CreateTemp(state.dir, fmt.Sprintf("part-%05d-*", partNumber))
	if err != nil {
		return "", fmt.Errorf("create part file: %w", err)
	}
	partPath := f.Name()
	// Remove a half-written file on any failure path.
	partFailed := true
	defer func() {
		if partFailed {
			_ = f.Close()
			_ = os.Remove(partPath)
		}
	}()

	hash := md5.New()
	// io.TeeReader feeds the hasher while the part is streamed to disk, so the
	// etag costs no extra pass over the data.
	n, err := utils.CopyWithBuffer(io.MultiWriter(f, hash), io.LimitReader(body, contentLength))
	if err != nil {
		var s3Err gofakes3.Error
		if errors.As(err, &s3Err) {
			return "", s3Err
		}
		if errors.Is(err, io.ErrUnexpectedEOF) {
			return "", gofakes3.ErrIncompleteBody
		}
		return "", fmt.Errorf("write part %d: %w", partNumber, err)
	}
	if err := f.Close(); err != nil {
		return "", fmt.Errorf("close part %d: %w", partNumber, err)
	}
	if n != contentLength {
		// The client under-delivered (truncated/aborted request). gofakes3 does
		// not validate this for streaming backends, so we must.
		return "", gofakes3.ErrIncompleteBody
	}

	md5hex := hex.EncodeToString(hash.Sum(nil))
	etag := fmt.Sprintf("%q", md5hex)

	now := time.Now()
	var oldPathToRemove string
	state.mu.Lock()
	if state.pendingCleanup {
		state.mu.Unlock()
		return "", gofakes3.ErrNoSuchUpload
	}
	if old := state.parts[partNumber]; old != nil && old.path != partPath && state.activeCompletes == 0 {
		oldPathToRemove = old.path
	}
	state.parts[partNumber] = &multipartPart{
		path:    partPath,
		size:    n,
		md5hex:  md5hex,
		updated: now,
	}
	state.lastActivity = now
	state.mu.Unlock()

	if oldPathToRemove != "" {
		_ = os.Remove(oldPathToRemove)
	}

	partFailed = false
	log.Debugf("s3 multipart: stored part %d for %s (%d bytes)", partNumber, uploadID, n)
	return etag, nil
}

// CompleteMultipartUpload assembles the uploaded parts in ascending part-number
// order and exposes them via multiPartFile (a seekable model.File) so drivers
// that pre-hash uploads (such as Thunder's GCID) do not copy the assembled
// object to a second temp file.
//
// It implements gofakes3.MultipartBackend. Part ordering and etags are
// validated against the parts actually received.
func (b *s3Backend) CompleteMultipartUpload(ctx context.Context, bucket, object string, uploadID gofakes3.UploadID, input *gofakes3.CompleteMultipartUploadRequest) (gofakes3.VersionID, string, error) {
	state, err := b.loadMultipartUpload(uploadID, bucket, object)
	if err != nil {
		return "", "", err
	}

	if input == nil || len(input.Parts) == 0 {
		return "", "", gofakes3.ErrorMessagef(gofakes3.ErrMalformedXML, "complete multipart upload has no parts")
	}
	// S3 requires the parts in a CompleteMultipartUpload request to be listed
	// in ascending part-number order.
	for i := 1; i < len(input.Parts); i++ {
		if input.Parts[i].PartNumber <= input.Parts[i-1].PartNumber {
			return "", "", gofakes3.ErrInvalidPartOrder
		}
	}

	// Validate every requested part exists with a matching etag, and collect
	// them in the order requested by the client (which is sorted ascending).
	state.mu.Lock()
	if state.pendingCleanup {
		state.mu.Unlock()
		return "", "", gofakes3.ErrNoSuchUpload
	}
	partRefs := make([]multipartPartRef, 0, len(input.Parts))
	var concat []byte
	var total int64
	for _, p := range input.Parts {
		stored := state.parts[p.PartNumber]
		if stored == nil {
			state.mu.Unlock()
			return "", "", gofakes3.ErrorMessagef(gofakes3.ErrInvalidPart, "unexpected part number %d in complete request", p.PartNumber)
		}
		if strings.Trim(p.ETag, "\"") != stored.md5hex {
			state.mu.Unlock()
			return "", "", gofakes3.ErrorMessagef(gofakes3.ErrInvalidPart, "unexpected part etag for number %d in complete request", p.PartNumber)
		}
		partRefs = append(partRefs, multipartPartRef{path: stored.path, size: stored.size})
		total += stored.size
		// S3 multipart etag = hex(md5(concat(part_md5_digests)))-N
		concat = append(concat, stored.md5Bytes()...)
	}
	state.activeCompletes++
	state.mu.Unlock()

	combined := newMultiPartFile(partRefs)
	defer func() {
		_ = combined.Close()
		state.mu.Lock()
		state.activeCompletes--
		shouldClean := state.pendingCleanup && state.activeCompletes == 0
		dir := state.dir
		state.mu.Unlock()
		if shouldClean && dir != "" {
			if err := os.RemoveAll(dir); err != nil {
				log.Warnf("s3 multipart: failed to clean up %s: %v", dir, err)
			}
		}
	}()

	var verifiedGCID string
	if !strings.HasSuffix(object, "/") {
		if suppliedGCID := extractSuppliedGCID(state.meta, total); suppliedGCID != "" {
			if err := verifyMultipartGCID(combined, total, suppliedGCID); err != nil {
				return "", "", err
			}
			verifiedGCID = suppliedGCID
		}
	}

	fp, isDir, err := b.putStream(ctx, bucket, object, state.meta, combined, total, verifiedGCID)
	if err != nil {
		// Leave the upload in place so the client may retry completion, per
		// the gofakes3 MultipartBackend contract.
		return "", "", err
	}

	sum := md5.Sum(concat)
	etag := fmt.Sprintf("%q", fmt.Sprintf("%s-%d", hex.EncodeToString(sum[:]), len(partRefs)))
	if !isDir {
		if err := b.persistObjectMeta(ctx, fp, etag, "", state.meta, total); err != nil {
			// Keep upload state intact so the client can safely retry completion
			// after the metadata DB recovers.
			return "", "", err
		}
	}

	// Success: drop bookkeeping and schedule cleanup of part files once closed.
	b.removeUpload(uploadID)
	log.Debugf("s3 multipart: completed upload %s -> %s/%s (%d bytes)", uploadID, bucket, object, total)
	return "", etag, nil
}

// AbortMultipartUpload discards an in-progress upload and its parts.
//
// It implements gofakes3.MultipartBackend and is idempotent: aborting an
// unknown upload succeeds so retries do not fail.
func (b *s3Backend) AbortMultipartUpload(ctx context.Context, bucket, object string, uploadID gofakes3.UploadID) error {
	if _, err := b.loadMultipartUpload(uploadID, bucket, object); err != nil {
		return nil
	}
	b.removeUpload(uploadID)
	return nil
}

// removeUpload deletes the upload's temp directory and drops its bookkeeping.
// Missing uploads are ignored to keep abort/complete idempotent. If a
// CompleteMultipartUpload is currently reading from the part files, directory
// removal is deferred until completion closes its reader.
func (b *s3Backend) removeUpload(uploadID gofakes3.UploadID) bool {
	val, ok := b.uploads.LoadAndDelete(uploadID)
	if !ok {
		return false
	}
	state := val.(*multipartState)
	state.mu.Lock()
	state.pendingCleanup = true
	canCleanNow := state.activeCompletes == 0
	dir := state.dir
	state.mu.Unlock()

	if canCleanNow && dir != "" {
		if err := os.RemoveAll(dir); err != nil {
			log.Warnf("s3 multipart: failed to clean up %s: %v", dir, err)
		}
	}
	return true
}

// md5Bytes returns the raw 16-byte MD5 digest of the part.
func (p *multipartPart) md5Bytes() []byte {
	b, _ := hex.DecodeString(p.md5hex)
	return b
}

// Defaults for reaping abandoned multipart uploads. A client that never sends
// CompleteMultipartUpload or AbortMultipartUpload would otherwise leave part
// files on disk forever; the reaper drops uploads inactive for longer than the
// TTL.
const (
	defaultMultipartTTL = 24 * time.Hour
	multipartDirPrefix  = "s3-multipart-"
)

// multipartTTL returns the configured max idle time for an upload before the
// reaper reclaims it. It parses conf.Conf.S3.MultipartTTL as a Go duration
// (e.g. "24h", "30m"); an empty or invalid value falls back to the default.
func multipartTTL() time.Duration {
	if v := conf.Conf.S3.MultipartTTL; v != "" {
		if d, err := time.ParseDuration(v); err == nil && d > 0 {
			return d
		}
	}
	return defaultMultipartTTL
}

// reapInterval derives the reaper tick interval from the TTL: a quarter of the
// TTL, clamped to [10s, 1h].
func reapInterval(ttl time.Duration) time.Duration {
	d := ttl / 4
	if d < 10*time.Second {
		d = 10 * time.Second
	}
	if d > time.Hour {
		d = time.Hour
	}
	return d
}

// startReaper removes leftover part directories from a previous process crash
// and then launches a background goroutine that periodically reclaims uploads
// inactive for longer than the TTL. The goroutine runs for the lifetime of the
// process; NewServer is called once at startup, so there is one reaper per
// backend instance.
func (b *s3Backend) startReaper(ctx context.Context) {
	b.cleanupStaleDirs(time.Now(), multipartTTL())
	interval := reapInterval(multipartTTL())
	go func() {
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case now := <-ticker.C:
				b.reapExpired(now, multipartTTL())
			}
		}
	}()
}

// reapExpired removes uploads whose lastActivity is older than ttl. It is safe
// to call concurrently with UploadPart/Complete/Abort: each candidate is
// re-checked under its own lock and removed atomically via removeUpload.
func (b *s3Backend) reapExpired(now time.Time, ttl time.Duration) {
	b.uploads.Range(func(key, val any) bool {
		state := val.(*multipartState)
		state.mu.Lock()
		expired := state.activeCompletes == 0 && now.Sub(state.lastActivity) > ttl
		state.mu.Unlock()
		if !expired {
			return true
		}
		uploadID := key.(gofakes3.UploadID)
		if !b.removeUpload(uploadID) {
			return true
		}
		if b.onReapUpload != nil {
			b.onReapUpload(state.bucket, state.object, uploadID)
		}
		log.Infof("s3 multipart: reaped abandoned upload %s (%s/%s)", uploadID, state.bucket, state.object)
		return true
	})
}

// cleanupStaleDirs removes s3-multipart-* directories under TempDir that are
// older than ttl. This reclaims part files left behind by a previous process
// crash; dirs younger than ttl are left alone so a concurrently-starting
// sibling backend instance is never disturbed.
func (b *s3Backend) cleanupStaleDirs(now time.Time, ttl time.Duration) {
	tempDir := conf.Conf.TempDir
	if tempDir == "" {
		tempDir = os.TempDir()
	}
	entries, err := os.ReadDir(tempDir)
	if err != nil {
		return
	}
	cutoff := now.Add(-ttl)
	for _, e := range entries {
		if !e.IsDir() || !strings.HasPrefix(e.Name(), multipartDirPrefix) {
			continue
		}
		info, err := e.Info()
		if err != nil {
			continue
		}
		if info.ModTime().After(cutoff) {
			continue
		}
		if err := os.RemoveAll(filepath.Join(tempDir, e.Name())); err != nil {
			log.Warnf("s3 multipart: failed to clean up stale dir %s: %v", e.Name(), err)
		} else {
			log.Infof("s3 multipart: removed stale multipart dir %s", e.Name())
		}
	}
}
