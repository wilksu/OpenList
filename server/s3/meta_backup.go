package s3

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/md5"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"path"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/OpenListTeam/OpenList/v4/internal/conf"
	"github.com/OpenListTeam/OpenList/v4/internal/db"
	"github.com/OpenListTeam/OpenList/v4/internal/errs"
	"github.com/OpenListTeam/OpenList/v4/internal/fs"
	"github.com/OpenListTeam/OpenList/v4/internal/model"
	"github.com/OpenListTeam/OpenList/v4/internal/op"
	"github.com/OpenListTeam/OpenList/v4/internal/stream"
	"github.com/OpenListTeam/OpenList/v4/pkg/http_range"
	"github.com/OpenListTeam/OpenList/v4/pkg/utils"
	hash_extend "github.com/OpenListTeam/OpenList/v4/pkg/utils/hash"
	"github.com/pkg/errors"
	log "github.com/sirupsen/logrus"
)

const (
	s3MetaSnapshotSchemaVersion  = 1
	defaultMetaBackupDebounceSec = 60
	defaultMetaBackupMaxInterval = 600
	defaultMetaBackupSyncTimeout = 2 * time.Minute
)

var (
	maxS3MetaSnapshotCompressed   int64 = 32 * 1024 * 1024
	maxS3MetaSnapshotUncompressed int64 = 128 * 1024 * 1024
)

type s3MetaSnapshotRecord struct {
	Path          string    `json:"path"`
	ETag          string    `json:"etag"`
	MD5           string    `json:"md5,omitempty"`
	MetadataJSON  string    `json:"metadata_json,omitempty"`
	Size          int64     `json:"size"`
	RemoteHash    string    `json:"remote_hash,omitempty"`
	RemoteModTime int64     `json:"remote_mod_time,omitempty"`
	UpdatedAt     time.Time `json:"updated_at"`
}

type s3MetaSnapshot struct {
	SchemaVersion int                    `json:"schema_version"`
	Revision      uint64                 `json:"revision"`
	GeneratedAt   time.Time              `json:"generated_at"`
	RecordCount   int                    `json:"record_count"`
	RecordsSHA256 string                 `json:"records_sha256"`
	Records       []s3MetaSnapshotRecord `json:"records"`
}

// MarshalS3MetaSnapshot encodes S3ObjectMeta rows into a gzipped JSON snapshot
// with an internal SHA-256 digest over the sorted records, plus the compressed
// file's SHA-256 and Thunder GCID for end-to-end cloud upload verification.
func MarshalS3MetaSnapshot(records []model.S3ObjectMeta, revision uint64) (gzBytes []byte, recordsSHA256, fileSHA256, fileGCID string, err error) {
	items := make([]s3MetaSnapshotRecord, len(records))
	for i, r := range records {
		items[i] = s3MetaSnapshotRecord{
			Path:          r.Path,
			ETag:          r.ETag,
			MD5:           r.MD5,
			MetadataJSON:  r.MetadataJSON,
			Size:          r.Size,
			RemoteHash:    r.RemoteHash,
			RemoteModTime: r.RemoteModTime,
			UpdatedAt:     r.UpdatedAt.UTC(),
		}
	}
	sort.Slice(items, func(i, j int) bool {
		return items[i].Path < items[j].Path
	})

	recordsJSON, err := json.Marshal(items)
	if err != nil {
		return nil, "", "", "", errors.Wrap(err, "marshal s3 meta records")
	}
	recSum := sha256.Sum256(recordsJSON)
	recordsSHA256 = hex.EncodeToString(recSum[:])

	snap := s3MetaSnapshot{
		SchemaVersion: s3MetaSnapshotSchemaVersion,
		Revision:      revision,
		GeneratedAt:   time.Now().UTC(),
		RecordCount:   len(items),
		RecordsSHA256: recordsSHA256,
		Records:       items,
	}
	snapJSON, err := json.Marshal(&snap)
	if err != nil {
		return nil, "", "", "", errors.Wrap(err, "marshal s3 meta snapshot")
	}
	if int64(len(snapJSON)) > maxS3MetaSnapshotUncompressed {
		return nil, "", "", "", fmt.Errorf("s3 meta snapshot uncompressed size %d exceeds limit %d", len(snapJSON), maxS3MetaSnapshotUncompressed)
	}

	var buf bytes.Buffer
	gw := gzip.NewWriter(&buf)
	if _, err := gw.Write(snapJSON); err != nil {
		_ = gw.Close()
		return nil, "", "", "", errors.Wrap(err, "gzip s3 meta snapshot")
	}
	if err := gw.Close(); err != nil {
		return nil, "", "", "", errors.Wrap(err, "close gzip s3 meta snapshot")
	}

	gzBytes = buf.Bytes()
	if int64(len(gzBytes)) > maxS3MetaSnapshotCompressed {
		return nil, "", "", "", fmt.Errorf("s3 meta snapshot compressed size %d exceeds limit %d", len(gzBytes), maxS3MetaSnapshotCompressed)
	}
	fileSum := sha256.Sum256(gzBytes)
	fileSHA256 = hex.EncodeToString(fileSum[:])
	fileGCID = computeGCID(gzBytes)
	return gzBytes, recordsSHA256, fileSHA256, fileGCID, nil
}

// UnmarshalAndVerifyS3MetaSnapshot decompresses, decodes, and verifies the
// internal SHA-256 integrity of an S3 metadata snapshot.
func UnmarshalAndVerifyS3MetaSnapshot(gzBytes []byte) (*s3MetaSnapshot, []model.S3ObjectMeta, error) {
	gr, err := gzip.NewReader(bytes.NewReader(gzBytes))
	if err != nil {
		return nil, nil, errors.Wrap(err, "open gzip s3 meta snapshot")
	}
	defer gr.Close()

	raw, err := io.ReadAll(io.LimitReader(gr, maxS3MetaSnapshotUncompressed+1))
	if err != nil {
		return nil, nil, errors.Wrap(err, "read gzip s3 meta snapshot")
	}
	if int64(len(raw)) > maxS3MetaSnapshotUncompressed {
		return nil, nil, fmt.Errorf("s3 meta snapshot exceeds max uncompressed size (%d bytes)", maxS3MetaSnapshotUncompressed)
	}

	var snap s3MetaSnapshot
	if err := json.Unmarshal(raw, &snap); err != nil {
		return nil, nil, errors.Wrap(err, "decode s3 meta snapshot")
	}
	if snap.SchemaVersion != s3MetaSnapshotSchemaVersion {
		return nil, nil, fmt.Errorf("unsupported s3 meta snapshot schema version: %d", snap.SchemaVersion)
	}
	if snap.RecordCount != len(snap.Records) {
		return nil, nil, fmt.Errorf("s3 meta snapshot record count mismatch: header=%d actual=%d", snap.RecordCount, len(snap.Records))
	}

	recordsJSON, err := json.Marshal(snap.Records)
	if err != nil {
		return nil, nil, errors.Wrap(err, "re-marshal s3 meta records for verification")
	}
	recSum := sha256.Sum256(recordsJSON)
	gotSHA256 := hex.EncodeToString(recSum[:])
	if !strings.EqualFold(gotSHA256, strings.TrimSpace(snap.RecordsSHA256)) {
		return nil, nil, fmt.Errorf("s3 meta snapshot checksum mismatch: got %s want %s", gotSHA256, snap.RecordsSHA256)
	}

	out := make([]model.S3ObjectMeta, len(snap.Records))
	for i, r := range snap.Records {
		out[i] = model.S3ObjectMeta{
			Path:          r.Path,
			PathHash:      model.HashS3ObjectPath(r.Path),
			ETag:          r.ETag,
			MD5:           r.MD5,
			MetadataJSON:  r.MetadataJSON,
			Size:          r.Size,
			RemoteHash:    r.RemoteHash,
			RemoteModTime: r.RemoteModTime,
			UpdatedAt:     r.UpdatedAt,
		}
	}
	return &snap, out, nil
}

func computeGCID(data []byte) string {
	h := hash_extend.NewGcid(int64(len(data)))
	_, _ = h.Write(data)
	return hex.EncodeToString(h.Sum(nil))
}

var (
	defaultMetaBackupRetryInterval   = 30 * time.Second
	defaultMetaBackupRestoreTimeout  = 30 * time.Second
	defaultMetaBackupRestoreAttempts = 3
	defaultMetaBackupRestoreBackoff  = 5 * time.Second
)

var errMetaBackupRestorePending = errors.New("s3 meta backup: initial auto-restore not yet completed")

// s3MetaBackupManager manages debounced async backups of s3_object_meta to a
// configured OpenList path (typically on Thunder outside S3 buckets) and
// verified disaster-recovery restores.
type s3MetaBackupManager struct {
	cfg conf.S3MetaBackup

	syncMu   sync.Mutex   // serializes SyncNow and RestoreFromCloud
	metaOpMu sync.RWMutex // RLock for concurrent meta DB writes/deletes; Lock only during final restore merge+flag flip

	mu                      sync.Mutex
	revision                uint64
	restorePending          bool
	deletedDuringRestore    map[string]struct{}
	lastSyncedRecordsSHA256 string
	lastSyncedFileSHA256    string
	lastSyncedGCID          string
	lastSyncedRevision      uint64

	dirtyCh  chan struct{}
	stopCh   chan struct{}
	stopOnce sync.Once
	doneCh   chan struct{}
}

func (m *s3MetaBackupManager) RLockMetaOp() {
	if m != nil {
		m.metaOpMu.RLock()
	}
}

func (m *s3MetaBackupManager) RUnlockMetaOp() {
	if m != nil {
		m.metaOpMu.RUnlock()
	}
}

func newS3MetaBackupManager(cfg conf.S3MetaBackup) *s3MetaBackupManager {
	if cfg.DebounceSeconds <= 0 {
		cfg.DebounceSeconds = defaultMetaBackupDebounceSec
	}
	if cfg.MaxIntervalSec <= 0 {
		cfg.MaxIntervalSec = defaultMetaBackupMaxInterval
	}
	if cfg.MaxIntervalSec < cfg.DebounceSeconds {
		cfg.MaxIntervalSec = cfg.DebounceSeconds
	}
	return &s3MetaBackupManager{
		cfg:     cfg,
		dirtyCh: make(chan struct{}, 1),
		stopCh:  make(chan struct{}),
		doneCh:  make(chan struct{}),
	}
}

func (m *s3MetaBackupManager) isRestorePending() bool {
	m.mu.Lock()
	pending := m.restorePending
	m.mu.Unlock()
	return pending
}

func (m *s3MetaBackupManager) setRestorePending(pending bool) {
	m.mu.Lock()
	m.restorePending = pending
	if !pending {
		m.deletedDuringRestore = nil
	}
	m.mu.Unlock()
}

// RecordDeletedPath tracks paths deleted while startup auto-restore is still
// in progress so those paths are not resurrected when the downloaded snapshot
// is merged into the local metadata table.
func (m *s3MetaBackupManager) RecordDeletedPath(fp string) {
	if m == nil || fp == "" {
		return
	}
	m.mu.Lock()
	if m.restorePending {
		if m.deletedDuringRestore == nil {
			m.deletedDuringRestore = make(map[string]struct{})
		}
		m.deletedDuringRestore[fp] = struct{}{}
	}
	m.mu.Unlock()
}

// ClearDeletedPath removes a path from the in-flight restore delete set when
// the path is subsequently overwritten before auto-restore finishes.
func (m *s3MetaBackupManager) ClearDeletedPath(fp string) {
	if m == nil || fp == "" {
		return
	}
	m.mu.Lock()
	if m.deletedDuringRestore != nil {
		delete(m.deletedDuringRestore, fp)
	}
	m.mu.Unlock()
}

// Start determines synchronously whether startup auto-restore is required
// (local s3_object_meta is empty at startup) and launches the background
// restore + debounced sync worker. Once startup determines restore is needed,
// that decision persists across all retries until cloud merge succeeds or the
// cloud snapshot is confirmed absent.
func (m *s3MetaBackupManager) Start(ctx context.Context) {
	if ctx == nil {
		ctx = context.Background()
	}
	if m.cfg.AutoRestore {
		count, err := db.CountS3ObjectMeta()
		if err != nil || count == 0 {
			m.setRestorePending(true)
		} else {
			m.setRestorePending(false)
		}
	}
	go m.run(ctx)
}

func (m *s3MetaBackupManager) Stop() {
	m.stopOnce.Do(func() {
		close(m.stopCh)
	})
}

func (m *s3MetaBackupManager) NotifyChanged() {
	m.mu.Lock()
	m.revision++
	m.mu.Unlock()
	select {
	case m.dirtyCh <- struct{}{}:
	default:
	}
}

func (m *s3MetaBackupManager) run(ctx context.Context) {
	defer close(m.doneCh)
	if m.cfg.AutoRestore && m.isRestorePending() {
		m.runAutoRestore(ctx)
	}
	m.loop(ctx)
}

func (m *s3MetaBackupManager) runAutoRestore(ctx context.Context) {
	// Wait for bootstrap.LoadStorages() to finish mounting storages so remote
	// drivers (such as Thunder) are available before attempting auto-restore.
	select {
	case <-conf.StoragesLoadSignal():
	case <-ctx.Done():
		return
	case <-m.stopCh:
		return
	}

	for attempt := 1; attempt <= defaultMetaBackupRestoreAttempts; attempt++ {
		attemptCtx, cancel := context.WithTimeout(ctx, defaultMetaBackupRestoreTimeout)
		n, restored, err := m.restoreAndMerge(attemptCtx)
		cancel()
		if err == nil {
			if restored {
				log.Infof("s3 meta backup: auto-restored %d metadata records from %s", n, m.cfg.Path)
			}
			return
		}
		log.Warnf("s3 meta backup: auto-restore attempt %d/%d failed: %v", attempt, defaultMetaBackupRestoreAttempts, err)
		if attempt < defaultMetaBackupRestoreAttempts {
			timer := time.NewTimer(defaultMetaBackupRestoreBackoff)
			select {
			case <-timer.C:
			case <-ctx.Done():
				timer.Stop()
				return
			case <-m.stopCh:
				timer.Stop()
				return
			}
		}
	}
	log.Warnf("s3 meta backup: auto-restore did not succeed after %d attempts; keeping cloud backup protected until auto-restore completes", defaultMetaBackupRestoreAttempts)
}

func (m *s3MetaBackupManager) loop(ctx context.Context) {
	debounce := time.Duration(m.cfg.DebounceSeconds) * time.Second
	maxWait := time.Duration(m.cfg.MaxIntervalSec) * time.Second
	retryDelay := defaultMetaBackupRetryInterval
	if maxWait < retryDelay {
		retryDelay = maxWait
	}

	var debounceTimer *time.Timer
	var maxTimer *time.Timer
	var retryTimer *time.Timer
	var debounceC <-chan time.Time
	var maxC <-chan time.Time
	var retryC <-chan time.Time

	stopTimers := func() {
		if debounceTimer != nil {
			debounceTimer.Stop()
			debounceTimer = nil
			debounceC = nil
		}
		if maxTimer != nil {
			maxTimer.Stop()
			maxTimer = nil
			maxC = nil
		}
		if retryTimer != nil {
			retryTimer.Stop()
			retryTimer = nil
			retryC = nil
		}
	}
	defer stopTimers()

	scheduleRetry := func() {
		if retryTimer == nil {
			retryTimer = time.NewTimer(retryDelay)
			retryC = retryTimer.C
		}
	}

	// If initial auto-restore exhausted its startup attempts (e.g., network
	// outage at boot), keep retrying restore in the background before any sync
	// is allowed to write to cloud.
	if m.isRestorePending() {
		scheduleRetry()
	}

	flush := func() {
		stopTimers()
		if m.isRestorePending() {
			restoreCtx, cancel := context.WithTimeout(ctx, defaultMetaBackupRestoreTimeout)
			n, restored, err := m.restoreAndMerge(restoreCtx)
			cancel()
			if err != nil {
				log.Warnf("s3 meta backup: deferred auto-restore from %s failed: %v", m.cfg.Path, err)
				scheduleRetry()
				return
			}
			if restored {
				log.Infof("s3 meta backup: deferred auto-restore merged %d metadata records from %s", n, m.cfg.Path)
			}
		}
		syncCtx, cancel := context.WithTimeout(ctx, defaultMetaBackupSyncTimeout)
		defer cancel()
		if err := m.SyncNow(syncCtx); err != nil {
			log.Warnf("s3 meta backup: sync to %s failed: %v", m.cfg.Path, err)
			scheduleRetry()
		}
	}

	for {
		select {
		case <-ctx.Done():
			return
		case <-m.stopCh:
			return
		case <-m.dirtyCh:
			if debounceTimer == nil {
				debounceTimer = time.NewTimer(debounce)
				debounceC = debounceTimer.C
			} else {
				if !debounceTimer.Stop() {
					select {
					case <-debounceTimer.C:
					default:
					}
				}
				debounceTimer.Reset(debounce)
			}
			if maxTimer == nil {
				maxTimer = time.NewTimer(maxWait)
				maxC = maxTimer.C
			}
		case <-debounceC:
			flush()
		case <-maxC:
			flush()
		case <-retryC:
			flush()
		}
	}
}

func (m *s3MetaBackupManager) validateTargetPath() (string, error) {
	target := path.Clean(strings.TrimSpace(m.cfg.Path))
	if target == "" || target == "." || target == "/" || strings.HasSuffix(strings.TrimSpace(m.cfg.Path), "/") {
		return "", fmt.Errorf("invalid s3 meta backup path %q", m.cfg.Path)
	}
	if !strings.HasPrefix(target, "/") {
		target = "/" + target
	}
	if buckets, err := getAndParseBuckets(); err == nil {
		for _, b := range buckets {
			bp := path.Clean("/" + strings.TrimPrefix(b.Path, "/"))
			if bp == "/" || target == bp || strings.HasPrefix(target, bp+"/") {
				log.Warnf("s3 meta backup: backup path %s is inside S3 bucket %q (%s); placing it outside S3 buckets is strongly recommended", target, b.Name, bp)
				break
			}
		}
	}
	return target, nil
}

// uploadSnapshotBytes writes gzBytes to filePath via fs.PutDirectly with its
// precomputed GCID attached.
func uploadSnapshotBytes(ctx context.Context, filePath string, gzBytes []byte, fileGCID string) error {
	parentDir := path.Dir(filePath)
	obj := &model.Object{
		Name:     path.Base(filePath),
		Size:     int64(len(gzBytes)),
		Modified: time.Now().UTC(),
		Ctime:    time.Now().UTC(),
		HashInfo: utils.NewHashInfo(hash_extend.GCID, fileGCID),
	}
	fsStream := &stream.FileStream{
		Obj:      obj,
		Reader:   bytes.NewReader(gzBytes),
		Mimetype: "application/gzip",
	}
	if err := fs.PutDirectly(ctx, parentDir, fsStream); err != nil {
		return errors.WithMessagef(err, "upload s3 meta snapshot to %s", filePath)
	}
	return nil
}

// verifyUploadedSnapshot confirms the uploaded snapshot at filePath is valid.
// It evicts the parent directory cache first so stale non-Temp cache entries
// from before a rename/overwrite can never mask the newly uploaded object,
// skips hashless model.Temp placeholders via op.Get(..., true), checks strong
// remote hashes when exposed, and falls back to reading back and verifying the
// gzipped JSON payload whenever no verifiable strong hash is exposed.
func (m *s3MetaBackupManager) verifyUploadedSnapshot(ctx context.Context, filePath string, gzBytes []byte, fileGCID, fileSHA256, recordsSHA256 string) error {
	var stored model.Obj
	if storage, actualPath, err := op.GetStorageAndActualPath(filePath); err == nil {
		op.Cache.DeleteDirectory(storage, path.Dir(actualPath))
		if obj, err := op.Get(ctx, storage, actualPath, true); err == nil && obj != nil && !model.ObjHasMask(obj, model.Temp) {
			stored = obj
		}
	}
	if stored != nil {
		if stored.GetSize() != int64(len(gzBytes)) {
			return fmt.Errorf("s3 meta snapshot size mismatch after upload: got %d want %d", stored.GetSize(), len(gzBytes))
		}
		h := stored.GetHash()
		if cloudGCID := strings.TrimSpace(h.GetHash(hash_extend.GCID)); cloudGCID != "" {
			if !strings.EqualFold(cloudGCID, fileGCID) {
				return fmt.Errorf("s3 meta snapshot GCID mismatch after upload: got %s want %s", cloudGCID, fileGCID)
			}
			return nil
		}
		if cloudSHA256 := strings.TrimSpace(h.GetHash(utils.SHA256)); cloudSHA256 != "" {
			if !strings.EqualFold(cloudSHA256, fileSHA256) {
				return fmt.Errorf("s3 meta snapshot SHA-256 mismatch after upload: got %s want %s", cloudSHA256, fileSHA256)
			}
			return nil
		}
		if cloudMD5 := strings.TrimSpace(h.GetHash(utils.MD5)); cloudMD5 != "" {
			sum := md5.Sum(gzBytes)
			wantMD5 := hex.EncodeToString(sum[:])
			if !strings.EqualFold(cloudMD5, wantMD5) {
				return fmt.Errorf("s3 meta snapshot MD5 mismatch after upload: got %s want %s", cloudMD5, wantMD5)
			}
			return nil
		}
	}

	// Driver either returned a model.Temp placeholder or does not expose a
	// strong remote hash: read back and verify the snapshot payload directly.
	snap, _, downloaded, err := m.downloadAndVerifySnapshotPath(ctx, filePath)
	if err != nil {
		return errors.WithMessagef(err, "read-back verify uploaded s3 meta snapshot %s", filePath)
	}
	if !bytes.Equal(downloaded, gzBytes) || !strings.EqualFold(snap.RecordsSHA256, recordsSHA256) {
		return fmt.Errorf("s3 meta snapshot read-back content mismatch at %s", filePath)
	}
	return nil
}

// SyncNow exports all S3ObjectMeta rows as a verified gzipped snapshot, uploads
// it to a sibling staging file first, verifies the staging file (excluding
// model.Temp cache placeholders and falling back to read-back verification),
// and promotes it to the target path only after verification succeeds so an
// existing healthy cloud backup is never overwritten by a corrupted upload.
func (m *s3MetaBackupManager) SyncNow(ctx context.Context) error {
	if m.isRestorePending() {
		return errMetaBackupRestorePending
	}
	m.syncMu.Lock()
	defer m.syncMu.Unlock()

	if m.isRestorePending() {
		return errMetaBackupRestorePending
	}

	targetPath, err := m.validateTargetPath()
	if err != nil {
		return err
	}
	rows, err := db.ListAllS3ObjectMeta()
	if err != nil {
		return err
	}

	m.mu.Lock()
	rev := m.revision
	prevRecordsSHA256 := m.lastSyncedRecordsSHA256
	prevFileSHA256 := m.lastSyncedFileSHA256
	m.mu.Unlock()

	gzBytes, recordsSHA256, fileSHA256, fileGCID, err := MarshalS3MetaSnapshot(rows, rev)
	if err != nil {
		return err
	}
	if prevFileSHA256 != "" && recordsSHA256 == prevRecordsSHA256 {
		return nil
	}

	opCtx := withNearestMeta(ctx, targetPath)

	parentDir := path.Dir(targetPath)
	if err := ensureParentDir(opCtx, parentDir); err != nil {
		return errors.WithMessagef(err, "create backup dir %s", parentDir)
	}

	// Stage to a sibling file and verify before touching the live targetPath.
	stagingPath := targetPath + ".tmp"
	if err := uploadSnapshotBytes(opCtx, stagingPath, gzBytes, fileGCID); err != nil {
		return err
	}
	if err := m.verifyUploadedSnapshot(opCtx, stagingPath, gzBytes, fileGCID, fileSHA256, recordsSHA256); err != nil {
		_ = fs.Remove(opCtx, stagingPath)
		return err
	}

	// Promote verified staging file to targetPath safely:
	// - When targetPath already exists and the driver supports Rename, first
	//   move targetPath -> .bak so ID-based cloud drives (e.g. Thunder) never
	//   create duplicate filenames and failed promotions can roll back to .bak.
	// - If Rename is not supported, fall back to writing targetPath directly
	//   and keep stagingPath intact until targetPath passes verification.
	targetName := path.Base(targetPath)
	backupPath := targetPath + ".bak"
	backupName := path.Base(backupPath)
	promoted := false
	movedOldToBak := false

	renameByVirtualPath := func(virtualSrc, newName string) error {
		st, actual, gerr := op.GetStorageAndActualPath(virtualSrc)
		if gerr != nil {
			return gerr
		}
		op.Cache.DeleteDirectory(st, path.Dir(actual))
		return op.Rename(opCtx, st, actual, newName)
	}

	if storage, actualStaging, err := op.GetStorageAndActualPath(stagingPath); err == nil {
		if targetStorage, actualTarget, terr := op.GetStorageAndActualPath(targetPath); terr == nil && targetStorage == storage {
			op.Cache.DeleteDirectory(storage, path.Dir(actualTarget))
			_, existsErr := op.Get(opCtx, storage, actualTarget, true)
			canPromoteByRename := true
			if existsErr == nil {
				_ = fs.Remove(opCtx, backupPath)
				op.Cache.DeleteDirectory(storage, path.Dir(actualTarget))
				if rerr := op.Rename(opCtx, storage, actualTarget, backupName); rerr == nil {
					movedOldToBak = true
				} else {
					canPromoteByRename = false
				}
			}

			if canPromoteByRename {
				op.Cache.DeleteDirectory(storage, path.Dir(actualStaging))
				if rerr := op.Rename(opCtx, storage, actualStaging, targetName); rerr == nil {
					promoted = true
				} else if movedOldToBak {
					_ = renameByVirtualPath(backupPath, targetName)
					movedOldToBak = false
				}
			}
		}
	}

	if !promoted {
		if err := uploadSnapshotBytes(opCtx, targetPath, gzBytes, fileGCID); err != nil {
			// Keep verified stagingPath on disk/cloud as a recovery artifact
			// if overwriting targetPath failed.
			return err
		}
	}

	if err := m.verifyUploadedSnapshot(opCtx, targetPath, gzBytes, fileGCID, fileSHA256, recordsSHA256); err != nil {
		if movedOldToBak {
			_ = fs.Remove(opCtx, targetPath)
			_ = renameByVirtualPath(backupPath, targetName)
		}
		return err
	}

	// Target is now verified; clean up temporary staging/backup siblings.
	if movedOldToBak {
		_ = fs.Remove(opCtx, backupPath)
	}
	if !promoted {
		_ = fs.Remove(opCtx, stagingPath)
	}

	m.mu.Lock()
	m.lastSyncedRecordsSHA256 = recordsSHA256
	m.lastSyncedFileSHA256 = fileSHA256
	m.lastSyncedGCID = fileGCID
	m.lastSyncedRevision = rev
	m.mu.Unlock()
	return nil
}

func (m *s3MetaBackupManager) downloadAndVerifySnapshot(ctx context.Context) (*s3MetaSnapshot, []model.S3ObjectMeta, []byte, error) {
	targetPath, err := m.validateTargetPath()
	if err != nil {
		return nil, nil, nil, err
	}
	return m.downloadAndVerifySnapshotPath(withNearestMeta(ctx, targetPath), targetPath)
}

func (m *s3MetaBackupManager) downloadAndVerifySnapshotPath(opCtx context.Context, filePath string) (*s3MetaSnapshot, []model.S3ObjectMeta, []byte, error) {
	link, file, err := fs.Link(opCtx, filePath, model.LinkArgs{})
	if err != nil {
		return nil, nil, nil, err
	}
	defer link.Close()

	size := link.ContentLength
	if size <= 0 && file != nil {
		size = file.GetSize()
	}
	if size > maxS3MetaSnapshotCompressed {
		return nil, nil, nil, fmt.Errorf("s3 meta snapshot compressed size %d exceeds limit %d", size, maxS3MetaSnapshotCompressed)
	}
	rrf, err := stream.GetRangeReaderFromLink(size, link)
	if err != nil {
		return nil, nil, nil, errors.Wrap(err, "open s3 meta snapshot stream")
	}
	rd, err := rrf.RangeRead(opCtx, http_range.Range{Length: -1})
	if err != nil {
		return nil, nil, nil, errors.Wrap(err, "read s3 meta snapshot stream")
	}
	defer rd.Close()

	gzBytes, err := io.ReadAll(io.LimitReader(rd, maxS3MetaSnapshotCompressed+1))
	if err != nil {
		return nil, nil, nil, errors.Wrap(err, "download s3 meta snapshot")
	}
	if int64(len(gzBytes)) > maxS3MetaSnapshotCompressed {
		return nil, nil, nil, fmt.Errorf("s3 meta snapshot compressed payload exceeds limit %d", maxS3MetaSnapshotCompressed)
	}

	snap, records, err := UnmarshalAndVerifyS3MetaSnapshot(gzBytes)
	if err != nil {
		return nil, nil, nil, err
	}
	return snap, records, gzBytes, nil
}

// MaybeAutoRestore restores from cloud when local s3_object_meta is empty (or
// when a startup auto-restore is already marked pending and being retried).
// Restored rows are merged with OnConflict DoNothing (and any paths deleted
// during restore are skipped) so metadata written concurrently before or during
// download is never overwritten.
func (m *s3MetaBackupManager) MaybeAutoRestore(ctx context.Context) (int, bool, error) {
	if !m.isRestorePending() {
		count, err := db.CountS3ObjectMeta()
		if err != nil {
			return 0, false, err
		}
		if count > 0 {
			return 0, false, nil
		}
		m.setRestorePending(true)
	}
	return m.restoreAndMerge(ctx)
}

func (m *s3MetaBackupManager) restoreAndMerge(ctx context.Context) (int, bool, error) {
	m.syncMu.Lock()
	defer m.syncMu.Unlock()

	preExistingCount, err := db.CountS3ObjectMeta()
	if err != nil {
		return 0, false, err
	}

	m.mu.Lock()
	revBefore := m.revision
	m.mu.Unlock()

	// Network download & verification run without metaOpMu so concurrent S3
	// PUTs and DELETEs remain completely non-blocking during snapshot download.
	snap, records, gzBytes, err := m.downloadAndVerifySnapshot(ctx)
	if err != nil {
		if errs.IsObjectNotFound(err) {
			m.setRestorePending(false)
			return 0, false, nil
		}
		return 0, false, err
	}

	// Acquire exclusive metaOpMu only for the fast local SQLite merge + flag
	// flip so concurrent PUTs/DELETEs are strictly linearizable with the merge
	// and can never race with delete-set reconciliation.
	m.metaOpMu.Lock()
	m.mu.Lock()
	deleted := m.deletedDuringRestore
	m.mu.Unlock()

	filtered := records
	if len(deleted) > 0 {
		filtered = make([]model.S3ObjectMeta, 0, len(records))
		for _, r := range records {
			if _, wasDeleted := deleted[r.Path]; !wasDeleted {
				filtered = append(filtered, r)
			}
		}
	}

	inserted, err := db.MergeS3ObjectMetaMissing(filtered)
	if err != nil {
		m.metaOpMu.Unlock()
		return 0, false, err
	}

	fileSum := sha256.Sum256(gzBytes)
	m.mu.Lock()
	localDiverged := preExistingCount > 0 || m.revision != revBefore || len(m.deletedDuringRestore) > 0 || inserted != len(records)
	if snap.Revision > m.revision {
		m.revision = snap.Revision
	}
	m.restorePending = false
	m.deletedDuringRestore = nil
	if !localDiverged {
		m.lastSyncedRecordsSHA256 = snap.RecordsSHA256
		m.lastSyncedFileSHA256 = hex.EncodeToString(fileSum[:])
		m.lastSyncedGCID = computeGCID(gzBytes)
		m.lastSyncedRevision = snap.Revision
	}
	m.mu.Unlock()
	m.metaOpMu.Unlock()

	if localDiverged {
		// Ensure writes/deletes that occurred while restore was pending or
		// retrying are merged into the cloud backup once restore completes.
		select {
		case m.dirtyCh <- struct{}{}:
		default:
		}
	}
	return inserted, true, nil
}
