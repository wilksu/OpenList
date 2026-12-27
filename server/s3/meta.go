package s3

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"sort"
	"strings"
	"time"

	"github.com/OpenListTeam/OpenList/v4/internal/db"
	"github.com/OpenListTeam/OpenList/v4/internal/fs"
	"github.com/OpenListTeam/OpenList/v4/internal/model"
	"github.com/OpenListTeam/OpenList/v4/internal/op"
	"github.com/OpenListTeam/OpenList/v4/pkg/utils"
	log "github.com/sirupsen/logrus"
)

var persistableMetaKeys = map[string]struct{}{
	"content-type":        {},
	"content-disposition": {},
	"content-encoding":    {},
	"content-language":    {},
	"cache-control":       {},
	"expires":             {},
	"mtime":               {},
}

// filterStoredMetadata keeps user metadata (X-Amz-Meta-*) and standard S3
// object content headers while stripping transient HTTP/auth headers.
// Header names are canonicalized so stored metadata never collides with
// Go's canonical header casing on retrieval.
func filterStoredMetadata(meta map[string]string) map[string]string {
	if len(meta) == 0 {
		return nil
	}
	filtered := make(map[string]string)
	for k, v := range meta {
		if v == "" {
			continue
		}
		trimmed := strings.TrimSpace(k)
		lk := strings.ToLower(trimmed)
		if strings.HasPrefix(lk, "x-amz-meta-") {
			filtered[http.CanonicalHeaderKey(trimmed)] = v
			continue
		}
		if _, ok := persistableMetaKeys[lk]; ok {
			if lk == "mtime" {
				filtered["mtime"] = v
			} else {
				filtered[http.CanonicalHeaderKey(trimmed)] = v
			}
		}
	}
	if len(filtered) == 0 {
		return nil
	}
	return filtered
}

func encodeMetadata(meta map[string]string) string {
	filtered := filterStoredMetadata(meta)
	if len(filtered) == 0 {
		return ""
	}
	raw, err := json.Marshal(filtered)
	if err != nil {
		log.Warnf("s3 meta: marshal metadata failed: %v", err)
		return ""
	}
	return string(raw)
}

func decodeMetadata(raw string) map[string]string {
	if strings.TrimSpace(raw) == "" {
		return nil
	}
	var meta map[string]string
	if err := json.Unmarshal([]byte(raw), &meta); err != nil {
		log.Warnf("s3 meta: unmarshal metadata failed: %v", err)
		return nil
	}
	return meta
}

// extractRemoteHash builds a deterministic fingerprint string from all hashes
// reported by the underlying storage driver (for example, Thunder's GCID).
func extractRemoteHash(obj model.Obj) string {
	if obj == nil {
		return ""
	}
	exported := obj.GetHash().Export()
	if len(exported) == 0 {
		return ""
	}
	parts := make([]string, 0, len(exported))
	for ht, val := range exported {
		if ht == nil {
			continue
		}
		val = strings.TrimSpace(val)
		if val == "" {
			continue
		}
		parts = append(parts, strings.ToLower(ht.Name)+":"+strings.ToLower(val))
	}
	if len(parts) == 0 {
		return ""
	}
	sort.Strings(parts)
	return strings.Join(parts, ";")
}

// isMetaValidForObj checks whether a persisted S3ObjectMeta record still
// matches the current underlying storage object. If the object was modified
// outside S3 (size, remote content hash, or local modtime changed), the record
// is treated as stale so we never return outdated ETag/metadata.
func isMetaValidForObj(rec *model.S3ObjectMeta, obj model.Obj) bool {
	if rec == nil || obj == nil {
		return false
	}
	if rec.Size != obj.GetSize() {
		return false
	}
	remoteHash := extractRemoteHash(obj)
	if rec.RemoteHash != "" || remoteHash != "" {
		return rec.RemoteHash == remoteHash
	}
	if rec.RemoteModTime != 0 && obj.ModTime().UnixNano() != rec.RemoteModTime {
		return false
	}
	return true
}

// fallbackETag returns a quoted MD5 ETag ONLY when the underlying storage
// natively reports a real MD5 hash. For drivers without MD5 (such as Thunder,
// which only exposes GCID), it returns empty string rather than forging MD5.
func fallbackETag(obj model.Obj) string {
	if obj == nil {
		return ""
	}
	md5Hex := strings.TrimSpace(obj.GetHash().GetHash(utils.MD5))
	if md5Hex == "" {
		return ""
	}
	return fmt.Sprintf("%q", strings.ToLower(md5Hex))
}

func resolveObjectMeta(fp string, obj model.Obj, preloaded *model.S3ObjectMeta, preloadedKnown bool) (etag string, storedMeta map[string]string) {
	etag, _, storedMeta = resolveObjectMetaFull(fp, obj, preloaded, preloadedKnown)
	return etag, storedMeta
}

func resolveObjectMetaFull(fp string, obj model.Obj, preloaded *model.S3ObjectMeta, preloadedKnown bool) (etag, md5Hex string, storedMeta map[string]string) {
	rec := preloaded
	if !preloadedKnown && rec == nil && fp != "" {
		if loaded, err := db.GetS3ObjectMeta(fp); err == nil {
			rec = loaded
		}
	}
	if isMetaValidForObj(rec, obj) {
		etag = rec.ETag
		md5Hex = rec.MD5
		if etag == "" {
			etag = fallbackETag(obj)
		}
		return etag, md5Hex, decodeMetadata(rec.MetadataJSON)
	}
	etag = fallbackETag(obj)
	if etag != "" {
		md5Hex = strings.Trim(etag, "\"")
	}
	return etag, md5Hex, nil
}

func getMetaValueCaseInsensitive(meta map[string]string, key string) string {
	for k, v := range meta {
		if strings.EqualFold(strings.TrimSpace(k), key) {
			return v
		}
	}
	return ""
}

var upsertS3ObjectMetaFn = db.UpsertS3ObjectMeta

func (b *s3Backend) persistObjectMeta(ctx context.Context, fp, etag, md5Hex string, meta map[string]string, fallbackSize int64) error {
	getCtx := withNearestMeta(ctx, fp)
	size := fallbackSize
	var remoteHash string
	var remoteModTime int64

	var storedObj model.Obj
	if storage, actualPath, err := op.GetStorageAndActualPath(fp); err == nil {
		// Pass excludeTempObj=true so cached drivers that insert a hashless
		// model.Temp placeholder after Put refresh and return the real object
		// with its remote hash (e.g., Thunder GCID) and true ModTime.
		if obj, err := op.Get(getCtx, storage, actualPath, true); err == nil && obj != nil && !model.ObjHasMask(obj, model.Temp) {
			storedObj = obj
		}
	}
	if storedObj == nil {
		if obj, err := fs.Get(getCtx, fp, &fs.GetArgs{}); err == nil && obj != nil && !model.ObjHasMask(obj, model.Temp) {
			storedObj = obj
		}
	}
	if storedObj != nil {
		size = storedObj.GetSize()
		remoteHash = extractRemoteHash(storedObj)
		if !storedObj.ModTime().IsZero() {
			remoteModTime = storedObj.ModTime().UnixNano()
		}
	}
	rec := &model.S3ObjectMeta{
		Path:          fp,
		ETag:          etag,
		MD5:           strings.ToLower(strings.TrimSpace(md5Hex)),
		MetadataJSON:  encodeMetadata(meta),
		Size:          size,
		RemoteHash:    remoteHash,
		RemoteModTime: remoteModTime,
		UpdatedAt:     time.Now().UTC(),
	}
	if b != nil && b.metaBackup != nil {
		b.metaBackup.RLockMetaOp()
		defer b.metaBackup.RUnlockMetaOp()
	}
	if err := upsertS3ObjectMetaFn(rec); err != nil {
		log.Warnf("s3 meta: failed to persist metadata for %s: %v", fp, err)
		return err
	}
	if b != nil && b.metaBackup != nil {
		b.metaBackup.ClearDeletedPath(fp)
	}
	b.notifyMetaChanged()
	return nil
}

func (b *s3Backend) deleteObjectMeta(fp string) {
	if b != nil && b.metaBackup != nil {
		b.metaBackup.RLockMetaOp()
		defer b.metaBackup.RUnlockMetaOp()
		b.metaBackup.RecordDeletedPath(fp)
	}
	if err := db.DeleteS3ObjectMeta(fp); err != nil {
		log.Warnf("s3 meta: failed to delete metadata for %s: %v", fp, err)
		return
	}
	b.notifyMetaChanged()
}

func (b *s3Backend) notifyMetaChanged() {
	if b != nil && b.onMetaChanged != nil {
		b.onMetaChanged()
	}
}
