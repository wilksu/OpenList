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
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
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
	s3MetaSnapshotSchemaVersion    = 1
	defaultMetaBackupDebounceSec   = 60
	defaultMetaBackupMaxInterval   = 600
	defaultMetaBackupCompactDeltas = 32
	defaultMetaBackupSyncTimeout   = 2 * time.Minute
)

var (
	maxS3MetaSnapshotCompressed   int64 = 32 * 1024 * 1024
	maxS3MetaSnapshotUncompressed int64 = 128 * 1024 * 1024

	defaultMetaBackupRetryInterval   = 30 * time.Second
	defaultMetaBackupRestoreTimeout  = 30 * time.Second
	defaultMetaBackupRestoreAttempts = 3
	defaultMetaBackupRestoreBackoff  = 5 * time.Second

	errMetaBackupRestorePending = errors.New("s3 meta backup: initial auto-restore not yet completed")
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

type s3MetaDeltaOpType string

const (
	s3MetaOpPut    s3MetaDeltaOpType = "put"
	s3MetaOpDelete s3MetaDeltaOpType = "delete"
)

type s3MetaDeltaOp struct {
	Op     s3MetaDeltaOpType     `json:"op"`
	Path   string                `json:"path"`
	Record *s3MetaSnapshotRecord `json:"record,omitempty"`
}

type s3MetaDeltaSegment struct {
	SchemaVersion int             `json:"schema_version"`
	Seq           uint64          `json:"seq"`
	GeneratedAt   time.Time       `json:"generated_at"`
	OpCount       int             `json:"op_count"`
	OpsSHA256     string          `json:"ops_sha256"`
	Ops           []s3MetaDeltaOp `json:"ops"`
}

type deltaCommitReq struct {
	ops  []s3MetaDeltaOp
	done chan error
}

type sealedDeltaBatch struct {
	seq  uint64
	reqs []*deltaCommitReq
}

type storeSeqEntry struct {
	name string
	seq  uint64
}

// s3MetaBackupManager implements an immutable Snapshot + Delta Log persistence
// engine for s3_object_meta with synchronous Leader-Follower Group Commit and
// threshold/periodic background compaction.
type s3MetaBackupManager struct {
	cfg            conf.S3MetaBackup
	bucketWarnOnce sync.Once

	ioMu  sync.Mutex // serializes cloud SyncNow compaction vs restoreAndMerge
	seqMu sync.Mutex // serializes one-time ensureSeq directory scan
	mu    sync.Mutex // pure leaf lock (never held across cloud I/O)

	seq                     uint64
	seqReady                bool
	lastCompactedSeq        uint64
	inFlightDeltaSeq        uint64
	revision                uint64
	deleteEpoch             uint64
	restorePending          bool
	touchedPaths            map[string]struct{}
	localDeltaSeqs          map[uint64]struct{}
	pendingDeletes          map[string]uint64
	uncompactedSeqs         map[uint64]struct{}
	lastSyncedRecordsSHA256 string
	commitInFlight          bool
	commitDoneCh            chan struct{}
	readyBatches            []sealedDeltaBatch
	pendingCommits          []*deltaCommitReq

	started   atomic.Bool
	runCancel context.CancelFunc
	dirtyCh   chan struct{}
	compactCh chan struct{}
	stopCh    chan struct{}
	stopOnce  sync.Once
	doneCh    chan struct{}
}

func sha256Hex(b []byte) string { s := sha256.Sum256(b); return hex.EncodeToString(s[:]) }

func sha256JSON(v any) (string, error) {
	raw, err := json.Marshal(v)
	if err != nil {
		return "", err
	}
	return sha256Hex(raw), nil
}

func signalCh(ch chan struct{}) {
	select {
	case ch <- struct{}{}:
	default:
	}
}

func addSet[K comparable](s *map[K]struct{}, k K) {
	if *s == nil {
		*s = map[K]struct{}{}
	}
	(*s)[k] = struct{}{}
}

func modelToRecord(r model.S3ObjectMeta) s3MetaSnapshotRecord {
	return s3MetaSnapshotRecord{Path: r.Path, ETag: r.ETag, MD5: r.MD5, MetadataJSON: r.MetadataJSON, Size: r.Size, RemoteHash: r.RemoteHash, RemoteModTime: r.RemoteModTime, UpdatedAt: r.UpdatedAt.UTC()}
}

func recordToModel(r s3MetaSnapshotRecord) model.S3ObjectMeta {
	return model.S3ObjectMeta{Path: r.Path, PathHash: model.HashS3ObjectPath(r.Path), ETag: r.ETag, MD5: r.MD5, MetadataJSON: r.MetadataJSON, Size: r.Size, RemoteHash: r.RemoteHash, RemoteModTime: r.RemoteModTime, UpdatedAt: r.UpdatedAt.UTC()}
}

func encodeMetaGzip(outer any) (gzBytes []byte, fileSHA256, fileGCID string, err error) {
	raw, err := json.Marshal(outer)
	if err != nil || int64(len(raw)) > maxS3MetaSnapshotUncompressed {
		return nil, "", "", fmt.Errorf("s3 meta: marshal or uncompressed size limit exceeded: %v", err)
	}
	var buf bytes.Buffer
	gw := gzip.NewWriter(&buf)
	if _, err = gw.Write(raw); err != nil {
		return nil, "", "", err
	}
	if err = gw.Close(); err != nil {
		return nil, "", "", err
	}
	gzBytes = buf.Bytes()
	if int64(len(gzBytes)) > maxS3MetaSnapshotCompressed {
		return nil, "", "", fmt.Errorf("s3 meta: compressed size %d exceeds %d", len(gzBytes), maxS3MetaSnapshotCompressed)
	}
	gh := hash_extend.NewGcid(int64(len(gzBytes)))
	_, _ = gh.Write(gzBytes)
	return gzBytes, sha256Hex(gzBytes), hex.EncodeToString(gh.Sum(nil)), nil
}

func decodeMetaGzip(gzBytes []byte, dst any) error {
	if int64(len(gzBytes)) > maxS3MetaSnapshotCompressed {
		return fmt.Errorf("s3 meta: compressed size %d exceeds %d", len(gzBytes), maxS3MetaSnapshotCompressed)
	}
	gr, err := gzip.NewReader(bytes.NewReader(gzBytes))
	if err != nil {
		return err
	}
	defer gr.Close()
	raw, err := io.ReadAll(io.LimitReader(gr, maxS3MetaSnapshotUncompressed+1))
	if err != nil || int64(len(raw)) > maxS3MetaSnapshotUncompressed {
		return fmt.Errorf("s3 meta: gunzip or uncompressed size limit exceeded: %v", err)
	}
	return json.Unmarshal(raw, dst)
}

// MarshalS3MetaSnapshot encodes S3ObjectMeta rows into a verified gzipped snapshot.
func MarshalS3MetaSnapshot(records []model.S3ObjectMeta, revision uint64) (gzBytes []byte, recordsSHA256, fileSHA256, fileGCID string, err error) {
	recs := make([]s3MetaSnapshotRecord, len(records))
	for i, r := range records {
		recs[i] = modelToRecord(r)
	}
	sort.Slice(recs, func(i, j int) bool { return recs[i].Path < recs[j].Path })
	if recordsSHA256, err = sha256JSON(recs); err != nil {
		return nil, "", "", "", err
	}
	gzBytes, fileSHA256, fileGCID, err = encodeMetaGzip(s3MetaSnapshot{SchemaVersion: s3MetaSnapshotSchemaVersion, Revision: revision, GeneratedAt: time.Now().UTC(), RecordCount: len(recs), RecordsSHA256: recordsSHA256, Records: recs})
	return gzBytes, recordsSHA256, fileSHA256, fileGCID, err
}

// UnmarshalAndVerifyS3MetaSnapshot decodes and verifies an S3 metadata snapshot.
func UnmarshalAndVerifyS3MetaSnapshot(gzBytes []byte) (*s3MetaSnapshot, []model.S3ObjectMeta, error) {
	var snap s3MetaSnapshot
	if err := decodeMetaGzip(gzBytes, &snap); err != nil {
		return nil, nil, err
	}
	if snap.Records == nil {
		snap.Records = []s3MetaSnapshotRecord{}
	}
	gotSHA, err := sha256JSON(snap.Records)
	if err != nil || snap.SchemaVersion != s3MetaSnapshotSchemaVersion || snap.RecordCount != len(snap.Records) || gotSHA != snap.RecordsSHA256 {
		return nil, nil, errors.New("s3 meta: invalid or corrupted snapshot")
	}
	models := make([]model.S3ObjectMeta, len(snap.Records))
	for i, r := range snap.Records {
		models[i] = recordToModel(r)
	}
	return &snap, models, nil
}

// MarshalS3MetaDelta normalizes Record.UpdatedAt to UTC, computes OpsSHA256 over
// JSON-marshaled ops, wraps in s3MetaDeltaSegment{SchemaVersion:1, Seq, ...},
// and delegates to encodeMetaGzip.
func MarshalS3MetaDelta(ops []s3MetaDeltaOp, seq uint64) (gzBytes []byte, opsSHA256, fileSHA256, fileGCID string, err error) {
	norm := make([]s3MetaDeltaOp, len(ops))
	for i, o := range ops {
		norm[i] = o
		if o.Record != nil {
			rc := *o.Record
			rc.UpdatedAt = rc.UpdatedAt.UTC()
			norm[i].Record = &rc
		}
	}
	if opsSHA256, err = sha256JSON(norm); err != nil {
		return nil, "", "", "", err
	}
	gzBytes, fileSHA256, fileGCID, err = encodeMetaGzip(s3MetaDeltaSegment{SchemaVersion: s3MetaSnapshotSchemaVersion, Seq: seq, GeneratedAt: time.Now().UTC(), OpCount: len(norm), OpsSHA256: opsSHA256, Ops: norm})
	return gzBytes, opsSHA256, fileSHA256, fileGCID, err
}

// UnmarshalAndVerifyS3MetaDelta decodes via decodeMetaGzip, validates
// SchemaVersion == 1, OpCount == len(Ops), OpsSHA256 match, non-empty Path,
// and non-nil matching Record on s3MetaOpPut.
func UnmarshalAndVerifyS3MetaDelta(gzBytes []byte) (*s3MetaDeltaSegment, error) {
	var seg s3MetaDeltaSegment
	if err := decodeMetaGzip(gzBytes, &seg); err != nil {
		return nil, err
	}
	if seg.Ops == nil {
		seg.Ops = []s3MetaDeltaOp{}
	}
	for _, o := range seg.Ops {
		if o.Path == "" || (o.Op != s3MetaOpDelete && (o.Op != s3MetaOpPut || o.Record == nil || o.Record.Path != o.Path)) {
			return nil, errors.New("s3 meta: invalid delta op")
		}
	}
	if gotSHA, err := sha256JSON(seg.Ops); err != nil || seg.SchemaVersion != s3MetaSnapshotSchemaVersion || seg.OpCount != len(seg.Ops) || gotSHA != seg.OpsSHA256 {
		return nil, errors.New("s3 meta: invalid or corrupted delta")
	}
	return &seg, nil
}

func snapshotFilename(seq uint64) string { return fmt.Sprintf("snapshot-%020d.json.gz", seq) }
func deltaFilename(seq uint64) string    { return fmt.Sprintf("delta-%020d.json.gz", seq) }

func parseSeqFilename(name, prefix, suffix string) (uint64, bool) {
	if !strings.HasPrefix(name, prefix) || !strings.HasSuffix(name, suffix) {
		return 0, false
	}
	v, err := strconv.ParseUint(name[len(prefix):len(name)-len(suffix)], 10, 64)
	return v, err == nil && v > 0
}

func newS3MetaBackupManager(cfg conf.S3MetaBackup) *s3MetaBackupManager {
	if cfg.DebounceSeconds <= 0 {
		cfg.DebounceSeconds = defaultMetaBackupDebounceSec
	}
	if cfg.MaxIntervalSec <= 0 {
		cfg.MaxIntervalSec = defaultMetaBackupMaxInterval
	}
	if cfg.CompactDeltas <= 0 {
		cfg.CompactDeltas = defaultMetaBackupCompactDeltas
	}
	return &s3MetaBackupManager{
		cfg: cfg, touchedPaths: map[string]struct{}{}, localDeltaSeqs: map[uint64]struct{}{},
		pendingDeletes: map[string]uint64{}, uncompactedSeqs: map[uint64]struct{}{},
		dirtyCh: make(chan struct{}, 1), compactCh: make(chan struct{}, 1),
		stopCh: make(chan struct{}), doneCh: make(chan struct{}),
	}
}

func (m *s3MetaBackupManager) isRestorePending() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.restorePending
}

func (m *s3MetaBackupManager) clearRestoreLocked() {
	m.restorePending, m.touchedPaths, m.localDeltaSeqs = false, nil, nil
}

func (m *s3MetaBackupManager) setRestorePending(pending bool) {
	m.mu.Lock()
	if !pending {
		m.clearRestoreLocked()
	} else {
		m.restorePending = true
	}
	m.mu.Unlock()
}

func (m *s3MetaBackupManager) resolveStoreDir() (string, error) {
	raw := strings.TrimSpace(m.cfg.Path)
	clean := utils.FixAndCleanPath(raw)
	if raw == "" || raw == "." || raw == "/" || strings.HasSuffix(raw, "/") || clean == "/" {
		return "", errors.New("s3 meta backup: invalid backup path")
	}
	m.bucketWarnOnce.Do(func() {
		if buckets, err := getAndParseBuckets(); err == nil {
			for _, b := range buckets {
				if utils.IsSubPath(b.Path, clean) {
					log.Warnf("s3 meta backup: path %s is inside S3 bucket %s", clean, b.Name)
					break
				}
			}
		}
	})
	for _, ext := range []string{".json.gz", ".gz", ".json"} {
		if strings.HasSuffix(strings.ToLower(clean), ext) {
			return clean[:len(clean)-len(ext)] + ".d", nil
		}
	}
	return clean, nil
}

func (m *s3MetaBackupManager) Start(ctx context.Context) {
	if !m.started.CompareAndSwap(false, true) {
		return
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if m.cfg.AutoRestore {
		if n, err := db.CountS3ObjectMeta(); err != nil || n == 0 {
			m.setRestorePending(true)
		}
	}
	runCtx, cancel := context.WithCancel(ctx)
	m.mu.Lock()
	m.runCancel = cancel
	m.mu.Unlock()
	select {
	case <-m.stopCh:
		cancel()
	default:
	}
	go m.run(runCtx)
}

func (m *s3MetaBackupManager) Stop() {
	m.stopOnce.Do(func() {
		close(m.stopCh)
		m.mu.Lock()
		cancel := m.runCancel
		m.mu.Unlock()
		if cancel != nil {
			cancel()
		}
	})
}

// Shutdown stops the background worker first (canceling any periodic sync so it
// cannot outlive Shutdown and race with db.Close()), drains in-flight Group
// Commit batches, and performs a best-effort final compaction if time remains.
func (m *s3MetaBackupManager) Shutdown(ctx context.Context) {
	if ctx == nil {
		ctx = context.Background()
	}
	m.Stop()
	if m.started.Load() {
		select {
		case <-m.doneCh:
		case <-ctx.Done():
		}
	}
waitCommits:
	for {
		m.mu.Lock()
		inFlight, ch := m.commitInFlight, m.commitDoneCh
		m.mu.Unlock()
		if !inFlight || ch == nil {
			break
		}
		select {
		case <-ch:
		case <-ctx.Done():
			break waitCommits
		}
	}
	if ctx.Err() != nil {
		return
	}
	m.mu.Lock()
	shouldSync := !m.restorePending && len(m.uncompactedSeqs) > 0
	m.mu.Unlock()
	if shouldSync {
		logBackupWarn("final shutdown compaction", m.SyncNow(ctx))
	}
}

func logBackupWarn(opName string, err error) {
	if err != nil && !errors.Is(err, context.Canceled) {
		log.Warnf("s3 meta backup: %s failed: %v", opName, err)
	}
}

func (m *s3MetaBackupManager) NotifyChanged() {
	m.mu.Lock()
	m.revision++
	m.mu.Unlock()
	signalCh(m.dirtyCh)
}

func (m *s3MetaBackupManager) run(ctx context.Context) {
	defer close(m.doneCh)
	if m.cfg.AutoRestore && m.isRestorePending() {
		select {
		case <-conf.StoragesLoadSignal():
		case <-ctx.Done():
			return
		case <-m.stopCh:
			return
		}
		for i := 0; i < defaultMetaBackupRestoreAttempts && m.isRestorePending(); i++ {
			rCtx, cancel := context.WithTimeout(ctx, defaultMetaBackupRestoreTimeout)
			_, _, err := m.restoreAndMerge(rCtx)
			cancel()
			if err == nil {
				break
			}
			logBackupWarn(fmt.Sprintf("startup auto-restore attempt %d/%d", i+1, defaultMetaBackupRestoreAttempts), err)
			if i+1 >= defaultMetaBackupRestoreAttempts {
				break
			}
			t := time.NewTimer(defaultMetaBackupRestoreBackoff)
			select {
			case <-t.C:
			case <-ctx.Done():
				t.Stop()
				return
			case <-m.stopCh:
				t.Stop()
				return
			}
		}
	}
	var debT, maxT, retT *time.Timer
	var debC, maxC, retC <-chan time.Time
	stopAll := func() {
		for _, t := range []*time.Timer{debT, maxT, retT} {
			if t != nil {
				t.Stop()
			}
		}
		debT, maxT, retT, debC, maxC, retC = nil, nil, nil, nil, nil, nil
	}
	defer stopAll()
	if m.isRestorePending() {
		retT = time.NewTimer(defaultMetaBackupRetryInterval)
		retC = retT.C
	}
	doSync := func() {
		stopAll()
		if m.isRestorePending() {
			rCtx, cancel := context.WithTimeout(ctx, defaultMetaBackupRestoreTimeout)
			_, _, rerr := m.restoreAndMerge(rCtx)
			cancel()
			if rerr != nil {
				logBackupWarn("auto-restore retry", rerr)
				retT = time.NewTimer(defaultMetaBackupRetryInterval)
				retC = retT.C
				return
			}
		}
		sCtx, cancel := context.WithTimeout(ctx, defaultMetaBackupSyncTimeout)
		err := m.SyncNow(sCtx)
		cancel()
		if err != nil {
			logBackupWarn("compaction sync", err)
			retT = time.NewTimer(defaultMetaBackupRetryInterval)
			retC = retT.C
		}
	}
	for {
		select {
		case <-ctx.Done():
			return
		case <-m.stopCh:
			return
		case <-m.dirtyCh:
			if maxT == nil {
				maxT = time.NewTimer(time.Duration(m.cfg.MaxIntervalSec) * time.Second)
				maxC = maxT.C
			}
			if debT != nil {
				debT.Stop()
			}
			debT = time.NewTimer(time.Duration(m.cfg.DebounceSeconds) * time.Second)
			debC = debT.C
		case <-m.compactCh:
			doSync()
		case <-debC:
			doSync()
		case <-maxC:
			doSync()
		case <-retC:
			doSync()
		}
	}
}

func listStoreEntries(ctx context.Context, storeDir string) (snaps, deltas []storeSeqEntry, maxSeq uint64, err error) {
	if s, ap, e := op.GetStorageAndActualPath(storeDir); e == nil && s != nil {
		op.Cache.DeleteDirectory(s, ap)
	}
	objs, err := fs.List(withNearestMeta(ctx, storeDir), storeDir, &fs.ListArgs{Refresh: true, NoLog: true})
	if err != nil {
		return nil, nil, 0, err
	}
	for _, o := range objs {
		if o.IsDir() {
			continue
		}
		if seq, ok := parseSeqFilename(o.GetName(), "snapshot-", ".json.gz"); ok {
			snaps = append(snaps, storeSeqEntry{o.GetName(), seq})
			maxSeq = max(maxSeq, seq)
		} else if seq, ok := parseSeqFilename(o.GetName(), "delta-", ".json.gz"); ok {
			deltas = append(deltas, storeSeqEntry{o.GetName(), seq})
			maxSeq = max(maxSeq, seq)
		}
	}
	return snaps, deltas, maxSeq, nil
}

func (m *s3MetaBackupManager) ensureSeq(ctx context.Context) error {
	m.mu.Lock()
	ready := m.seqReady
	m.mu.Unlock()
	if ready {
		return nil
	}
	m.seqMu.Lock()
	defer m.seqMu.Unlock()
	m.mu.Lock()
	ready = m.seqReady
	m.mu.Unlock()
	if ready {
		return nil
	}
	storeDir, err := m.resolveStoreDir()
	if err != nil {
		return err
	}
	snaps, deltas, maxObserved, err := listStoreEntries(ctx, storeDir)
	if err != nil && !errs.IsObjectNotFound(err) {
		return err
	}
	var maxSnap uint64
	for _, s := range snaps {
		maxSnap = max(maxSnap, s.seq)
	}
	m.mu.Lock()
	m.seq, m.lastCompactedSeq, m.seqReady = max(m.seq, maxObserved), max(m.lastCompactedSeq, maxSnap), true
	for _, d := range deltas {
		if d.seq > m.lastCompactedSeq {
			addSet(&m.uncompactedSeqs, d.seq)
		}
	}
	m.mu.Unlock()
	return nil
}

// ApplyAndCommit atomically orders a local SQLite mutation with Group Commit
// enqueueing under leaf m.mu and waits for the immutable cloud delta segment.
func (m *s3MetaBackupManager) ApplyAndCommit(ctx context.Context, opItem s3MetaDeltaOp, localDBWrite func() (needCloud bool, err error)) error {
	return m.applyAndCommit(ctx, []s3MetaDeltaOp{opItem}, localDBWrite)
}

func (m *s3MetaBackupManager) applyAndCommit(ctx context.Context, ops []s3MetaDeltaOp, localDBWrite func() (needCloud bool, err error)) error {
	m.mu.Lock()
	needCloud := len(ops) > 0
	var err error
	if localDBWrite != nil {
		if needCloud, err = localDBWrite(); err != nil {
			m.mu.Unlock()
			return err
		}
	}
	hasPendingDel := false
	for _, opItem := range ops {
		if m.restorePending {
			addSet(&m.touchedPaths, opItem.Path)
		}
		if opItem.Op == s3MetaOpDelete {
			_, ok := m.pendingDeletes[opItem.Path]
			hasPendingDel = hasPendingDel || ok
		}
	}
	shouldCommit := len(ops) > 0 && (needCloud || m.restorePending || hasPendingDel)
	var req *deltaCommitReq
	if shouldCommit {
		req = &deltaCommitReq{ops: ops, done: make(chan error, 1)}
		m.pendingCommits = append(m.pendingCommits, req)
		if !m.commitInFlight {
			m.commitInFlight, m.commitDoneCh = true, make(chan struct{})
			go m.runCommitLeader(context.WithoutCancel(ctx))
		}
	}
	m.mu.Unlock()
	if shouldCommit {
		select {
		case err = <-req.done:
		case <-ctx.Done():
			err = ctx.Err()
		}
		m.mu.Lock()
		if err != nil {
			for _, opItem := range ops {
				if opItem.Op == s3MetaOpDelete {
					m.deleteEpoch++
					m.pendingDeletes[opItem.Path] = m.deleteEpoch
				}
			}
			m.mu.Unlock()
			return err
		}
		for _, opItem := range ops {
			delete(m.pendingDeletes, opItem.Path)
		}
		m.mu.Unlock()
	}
	m.NotifyChanged()
	return nil
}

func (m *s3MetaBackupManager) CommitPut(ctx context.Context, rec model.S3ObjectMeta) error {
	recCopy := modelToRecord(rec)
	return m.ApplyAndCommit(ctx, s3MetaDeltaOp{Op: s3MetaOpPut, Path: rec.Path, Record: &recCopy}, nil)
}

func (m *s3MetaBackupManager) CommitDelete(ctx context.Context, fp string) error {
	return m.ApplyAndCommit(ctx, s3MetaDeltaOp{Op: s3MetaOpDelete, Path: fp}, nil)
}

func (m *s3MetaBackupManager) finishLeaderLocked() {
	m.commitInFlight = false
	m.inFlightDeltaSeq = 0
	ch := m.commitDoneCh
	m.commitDoneCh = nil
	m.mu.Unlock()
	if ch != nil {
		close(ch)
	}
}

func (m *s3MetaBackupManager) runCommitLeader(baseCtx context.Context) {
	storeDir, err := m.resolveStoreDir()
	if err == nil {
		initCtx, cancel := context.WithTimeout(context.WithoutCancel(baseCtx), defaultMetaBackupSyncTimeout)
		err = m.ensureSeq(initCtx)
		cancel()
	}
	if err != nil {
		m.mu.Lock()
		var drained []*deltaCommitReq
		for _, b := range m.readyBatches {
			drained = append(drained, b.reqs...)
		}
		drained = append(drained, m.pendingCommits...)
		m.readyBatches, m.pendingCommits = nil, nil
		m.finishLeaderLocked()
		for _, r := range drained {
			r.done <- err
		}
		return
	}
	for {
		m.mu.Lock()
		var batch sealedDeltaBatch
		if len(m.readyBatches) > 0 {
			batch, m.readyBatches = m.readyBatches[0], m.readyBatches[1:]
		} else if len(m.pendingCommits) > 0 {
			m.seq++
			batch = sealedDeltaBatch{seq: m.seq, reqs: m.pendingCommits}
			m.pendingCommits = nil
			if m.restorePending {
				addSet(&m.localDeltaSeqs, batch.seq)
			}
		} else {
			m.finishLeaderLocked()
			return
		}
		m.inFlightDeltaSeq = batch.seq
		m.mu.Unlock()

		var allOps []s3MetaDeltaOp
		for _, r := range batch.reqs {
			allOps = append(allOps, r.ops...)
		}
		lastIdx := make(map[string]int, len(allOps))
		for i, o := range allOps {
			lastIdx[o.Path] = i
		}
		ops := make([]s3MetaDeltaOp, 0, len(lastIdx))
		for i, o := range allOps {
			if lastIdx[o.Path] == i {
				ops = append(ops, o)
			}
		}
		opCtx, cancel := context.WithTimeout(context.WithoutCancel(baseCtx), defaultMetaBackupSyncTimeout)
		opCtx = withNearestMeta(opCtx, storeDir)
		if err = ensureParentDir(opCtx, storeDir); err == nil {
			if gz, _, fSHA, fGCID, merr := MarshalS3MetaDelta(ops, batch.seq); merr != nil {
				err = merr
			} else {
				err = m.uploadAndVerifyMeta(opCtx, path.Join(storeDir, deltaFilename(batch.seq)), gz, fGCID, fSHA, func(b []byte) error {
					_, e := UnmarshalAndVerifyS3MetaDelta(b)
					return e
				})
			}
		}
		cancel()
		m.mu.Lock()
		m.inFlightDeltaSeq = 0
		compact := false
		if err == nil {
			if batch.seq > m.lastCompactedSeq {
				addSet(&m.uncompactedSeqs, batch.seq)
			}
			compact = !m.restorePending && len(m.uncompactedSeqs) >= max(m.cfg.CompactDeltas, 1)
		}
		m.mu.Unlock()
		if compact {
			signalCh(m.compactCh)
		}
		for _, r := range batch.reqs {
			r.done <- err
		}
	}
}

func (m *s3MetaBackupManager) uploadAndVerifyMeta(ctx context.Context, filePath string, gzBytes []byte, fileGCID, fileSHA256 string, verifyPayload func([]byte) error) error {
	opCtx, ok := withNearestMeta(ctx, filePath), false
	defer func() {
		if !ok {
			cleanCtx, cancel := context.WithTimeout(context.WithoutCancel(opCtx), 10*time.Second)
			defer cancel()
			if remErr := fs.Remove(cleanCtx, filePath); remErr != nil && !errs.IsObjectNotFound(remErr) {
				log.Warnf("s3 meta backup: failed to clean up unverified %s: %v", filePath, remErr)
			}
		}
	}()
	fsStream := &stream.FileStream{
		Obj:    &model.Object{Name: path.Base(filePath), Size: int64(len(gzBytes)), Modified: time.Now(), Ctime: time.Now(), HashInfo: utils.NewHashInfo(hash_extend.GCID, fileGCID)},
		Reader: bytes.NewReader(gzBytes), Mimetype: "application/gzip",
	}
	if err := fs.PutDirectly(opCtx, path.Dir(filePath), fsStream, true); err != nil {
		return err
	}
	if s, ap, err := op.GetStorageAndActualPath(filePath); err == nil && s != nil {
		op.Cache.DeleteDirectory(s, path.Dir(ap))
		if obj, gerr := op.Get(opCtx, s, ap, true); gerr == nil && obj != nil && !model.ObjHasMask(obj, model.Temp) {
			if obj.GetSize() != int64(len(gzBytes)) {
				return fmt.Errorf("s3 meta backup: size mismatch got %d want %d", obj.GetSize(), len(gzBytes))
			}
			md5Sum := md5.Sum(gzBytes)
			for _, c := range []struct {
				ht   *utils.HashType
				want string
			}{{hash_extend.GCID, fileGCID}, {utils.SHA256, fileSHA256}, {utils.MD5, hex.EncodeToString(md5Sum[:])}} {
				if got := strings.TrimSpace(obj.GetHash().GetHash(c.ht)); got != "" {
					if !strings.EqualFold(got, c.want) {
						return fmt.Errorf("s3 meta backup: %s mismatch", c.ht.Name)
					}
					ok = true
					return nil
				}
			}
		}
	}
	downloaded, err := m.downloadMeta(opCtx, filePath)
	if err == nil && !bytes.Equal(downloaded, gzBytes) {
		err = errors.New("s3 meta backup: payload verification mismatch")
	}
	if err == nil && verifyPayload != nil {
		err = verifyPayload(downloaded)
	}
	ok = err == nil
	return err
}

func (m *s3MetaBackupManager) downloadMeta(opCtx context.Context, filePath string) ([]byte, error) {
	opCtx = withNearestMeta(opCtx, filePath)
	link, file, err := fs.Link(opCtx, filePath, model.LinkArgs{})
	if err != nil {
		return nil, err
	}
	defer func() { _ = link.Close() }()
	size := link.ContentLength
	if size <= 0 && file != nil {
		size = file.GetSize()
	}
	if size > maxS3MetaSnapshotCompressed {
		return nil, fmt.Errorf("s3 meta backup: size %d exceeds limit", size)
	}
	rrf, err := stream.GetRangeReaderFromLink(size, link)
	if err != nil {
		return nil, err
	}
	rd, err := rrf.RangeRead(opCtx, http_range.Range{Length: -1})
	if err != nil {
		return nil, err
	}
	defer func() { _ = rd.Close() }()
	data, err := io.ReadAll(io.LimitReader(rd, maxS3MetaSnapshotCompressed+1))
	if err != nil || int64(len(data)) > maxS3MetaSnapshotCompressed {
		return nil, fmt.Errorf("s3 meta backup: read or size limit exceeded: %v", err)
	}
	return data, nil
}

// SyncNow compacts current S3ObjectMeta rows into a new immutable snapshot and
// prunes older snapshots and compacted deltas only after verification succeeds.
func (m *s3MetaBackupManager) SyncNow(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if m.isRestorePending() {
		return errMetaBackupRestorePending
	}
	m.ioMu.Lock()
	defer m.ioMu.Unlock()
	if m.isRestorePending() {
		return errMetaBackupRestorePending
	}
	storeDir, err := m.resolveStoreDir()
	if err != nil {
		return err
	}
	if err := m.ensureSeq(ctx); err != nil {
		return err
	}
	opCtx, cancel := context.WithTimeout(ctx, defaultMetaBackupSyncTimeout)
	defer cancel()
	opCtx = withNearestMeta(opCtx, storeDir)
	if err := ensureParentDir(opCtx, storeDir); err != nil {
		return err
	}
	m.mu.Lock()
	rows, err := db.ListAllS3ObjectMeta()
	if err != nil {
		m.mu.Unlock()
		return err
	}
	snapDeleteEpoch := m.deleteEpoch
	sealed := len(m.readyBatches)
	if len(m.pendingCommits) > 0 {
		m.seq++
		bSeq := m.seq
		if m.restorePending {
			addSet(&m.localDeltaSeqs, bSeq)
		}
		m.readyBatches = append(m.readyBatches, sealedDeltaBatch{seq: bSeq, reqs: m.pendingCommits})
		m.pendingCommits = nil
		sealed++
	}
	m.seq++
	snapSeq := m.seq
	m.revision = max(m.revision, snapSeq)
	rev, prevSHA, uncompacted := m.revision, m.lastSyncedRecordsSHA256, len(m.uncompactedSeqs)+sealed
	m.mu.Unlock()

	gz, recSHA, fSHA, fGCID, err := MarshalS3MetaSnapshot(rows, rev)
	if err != nil {
		return err
	}
	if prevSHA != "" && recSHA == prevSHA && uncompacted == 0 {
		return nil
	}
	if err := m.uploadAndVerifyMeta(opCtx, path.Join(storeDir, snapshotFilename(snapSeq)), gz, fGCID, fSHA, func(b []byte) error {
		_, _, e := UnmarshalAndVerifyS3MetaSnapshot(b)
		return e
	}); err != nil {
		return err
	}
	// Never prune a delta segment that runCommitLeader is still uploading or
	// verifying (or that is still queued in readyBatches), otherwise concurrent
	// compaction could delete an in-flight delta out from under verification.
	m.mu.Lock()
	pruneDeltaCeiling := snapSeq
	if m.inFlightDeltaSeq > 0 && m.inFlightDeltaSeq-1 < pruneDeltaCeiling {
		pruneDeltaCeiling = m.inFlightDeltaSeq - 1
	}
	for _, rb := range m.readyBatches {
		if rb.seq > 0 && rb.seq-1 < pruneDeltaCeiling {
			pruneDeltaCeiling = rb.seq - 1
		}
	}
	m.mu.Unlock()
	if snaps, deltas, _, lerr := listStoreEntries(opCtx, storeDir); lerr == nil {
		for _, s := range snaps {
			if s.seq < snapSeq {
				_ = fs.Remove(opCtx, path.Join(storeDir, s.name))
			}
		}
		for _, d := range deltas {
			if d.seq <= pruneDeltaCeiling {
				_ = fs.Remove(opCtx, path.Join(storeDir, d.name))
			}
		}
	}
	m.mu.Lock()
	m.lastSyncedRecordsSHA256, m.lastCompactedSeq = recSHA, max(m.lastCompactedSeq, snapSeq)
	for d := range m.uncompactedSeqs {
		if d <= snapSeq {
			delete(m.uncompactedSeqs, d)
		}
	}
	for p, ep := range m.pendingDeletes {
		if ep <= snapDeleteEpoch {
			delete(m.pendingDeletes, p)
		}
	}
	m.mu.Unlock()
	return nil
}

// MaybeAutoRestore restores from cloud when local s3_object_meta is empty or
// a startup auto-restore is still pending.
func (m *s3MetaBackupManager) MaybeAutoRestore(ctx context.Context) (int, bool, error) {
	if !m.isRestorePending() {
		n, err := db.CountS3ObjectMeta()
		if err != nil || n > 0 {
			return 0, false, err
		}
		m.setRestorePending(true)
	}
	return m.restoreAndMerge(ctx)
}

func (m *s3MetaBackupManager) restoreAndMerge(ctx context.Context) (int, bool, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	m.ioMu.Lock()
	defer m.ioMu.Unlock()
	storeDir, err := m.resolveStoreDir()
	if err != nil {
		return 0, false, err
	}
	preExisting, err := db.CountS3ObjectMeta()
	if err != nil {
		return 0, false, err
	}
	m.mu.Lock()
	revBefore := m.revision
	m.mu.Unlock()

	opCtx := withNearestMeta(ctx, storeDir)
	snaps, deltas, maxObserved, listErr := listStoreEntries(opCtx, storeDir)
	if listErr != nil {
		if errs.IsObjectNotFound(listErr) {
			m.mu.Lock()
			m.seqReady = true
			m.clearRestoreLocked()
			m.mu.Unlock()
			return 0, false, nil
		}
		return 0, false, listErr
	}
	sort.Slice(snaps, func(i, j int) bool { return snaps[i].seq > snaps[j].seq })
	sort.Slice(deltas, func(i, j int) bool { return deltas[i].seq < deltas[j].seq })

	stateMap := map[string]model.S3ObjectMeta{}
	var baseSeq uint64
	var baseSnap *s3MetaSnapshot
	var lastSnapErr error
	for _, s := range snaps {
		raw, derr := m.downloadMeta(opCtx, path.Join(storeDir, s.name))
		if derr == nil {
			if snap, models, verr := UnmarshalAndVerifyS3MetaSnapshot(raw); verr == nil {
				for _, rec := range models {
					stateMap[rec.Path] = rec
				}
				baseSeq, baseSnap = s.seq, snap
				break
			} else {
				lastSnapErr = verr
			}
		} else {
			lastSnapErr = derr
		}
	}
	if len(snaps) > 0 && baseSnap == nil && lastSnapErr != nil {
		return 0, false, lastSnapErr
	}
	var replayed []uint64
	for _, d := range deltas {
		if d.seq <= baseSeq {
			continue
		}
		m.mu.Lock()
		_, skip := m.localDeltaSeqs[d.seq]
		m.mu.Unlock()
		if skip {
			continue
		}
		raw, derr := m.downloadMeta(opCtx, path.Join(storeDir, d.name))
		if derr != nil {
			return 0, false, fmt.Errorf("s3 meta backup: download delta %s: %w", d.name, derr)
		}
		seg, verr := UnmarshalAndVerifyS3MetaDelta(raw)
		if verr != nil {
			return 0, false, fmt.Errorf("s3 meta backup: verify delta %s: %w", d.name, verr)
		}
		for _, o := range seg.Ops {
			if o.Op == s3MetaOpPut && o.Record != nil {
				stateMap[o.Path] = recordToModel(*o.Record)
			} else if o.Op == s3MetaOpDelete {
				delete(stateMap, o.Path)
			}
		}
		replayed = append(replayed, d.seq)
	}
	if baseSnap == nil && len(replayed) == 0 {
		m.mu.Lock()
		m.seq, m.seqReady = max(m.seq, maxObserved), true
		m.clearRestoreLocked()
		m.mu.Unlock()
		return 0, false, nil
	}

	m.mu.Lock()
	filtered := make([]model.S3ObjectMeta, 0, len(stateMap))
	for p, rec := range stateMap {
		if _, touched := m.touchedPaths[p]; !touched {
			filtered = append(filtered, rec)
		}
	}
	inserted, err := db.MergeS3ObjectMetaMissing(filtered)
	if err != nil {
		m.mu.Unlock()
		return 0, false, err
	}
	diverged := preExisting > 0 || m.revision != revBefore || len(m.touchedPaths) > 0 || inserted != len(stateMap)
	m.seq, m.seqReady, m.lastCompactedSeq = max(m.seq, maxObserved), true, max(m.lastCompactedSeq, baseSeq)
	if baseSnap != nil {
		m.revision = max(m.revision, baseSnap.Revision)
	}
	for _, d := range replayed {
		if d > m.lastCompactedSeq {
			addSet(&m.uncompactedSeqs, d)
		}
	}
	if !diverged && len(replayed) == 0 && baseSnap != nil {
		m.lastSyncedRecordsSHA256 = baseSnap.RecordsSHA256
	}
	m.clearRestoreLocked()
	m.mu.Unlock()
	if diverged || len(replayed) > 0 {
		signalCh(m.dirtyCh)
	}
	return inserted, true, nil
}
