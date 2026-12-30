package s3

import (
	"bytes"
	"context"
	"encoding/xml"
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/OpenListTeam/OpenList/v4/drivers/local"
	"github.com/OpenListTeam/OpenList/v4/internal/driver"
	"github.com/OpenListTeam/OpenList/v4/internal/model"
	"github.com/OpenListTeam/OpenList/v4/internal/stream"
	hash_extend "github.com/OpenListTeam/OpenList/v4/pkg/utils/hash"
	"github.com/OpenListTeam/gofakes3"
)

func TestMultiPartFileReadReadAtSeekAndSingleFD(t *testing.T) {
	dir := t.TempDir()
	chunks := []string{"alpha-", "", "beta-0123456789-", "gamma!", "delta"}
	refs := make([]multipartPartRef, 0, len(chunks))
	var expected bytes.Buffer

	for i, c := range chunks {
		p := filepath.Join(dir, "part-"+string(rune('a'+i)))
		if err := os.WriteFile(p, []byte(c), 0o600); err != nil {
			t.Fatal(err)
		}
		refs = append(refs, multipartPartRef{path: p, size: int64(len(c))})
		expected.WriteString(c)
	}

	mpf := newMultiPartFile(refs)
	defer mpf.Close()

	// 1. Sequential read across parts (including empty part).
	if got, err := io.ReadAll(mpf); err != nil || !bytes.Equal(got, expected.Bytes()) {
		t.Fatalf("ReadAll = (%q, %v), want %q", got, err, expected.String())
	}

	// 2. Seek back to start and re-read in small slices.
	if pos, err := mpf.Seek(0, io.SeekStart); err != nil || pos != 0 {
		t.Fatalf("Seek(0, Start) = (%d, %v)", pos, err)
	}
	var buf bytes.Buffer
	tmp := make([]byte, 4)
	for {
		n, rerr := mpf.Read(tmp)
		if n > 0 {
			buf.Write(tmp[:n])
		}
		if errors.Is(rerr, io.EOF) {
			break
		}
		if rerr != nil {
			t.Fatalf("Read loop error: %v", rerr)
		}
	}
	if !bytes.Equal(buf.Bytes(), expected.Bytes()) {
		t.Fatalf("re-read = %q, want %q", buf.Bytes(), expected.String())
	}

	// 3. ReadAt crossing multiple part boundaries must not disturb sequential cursor.
	if _, err := mpf.Seek(2, io.SeekStart); err != nil {
		t.Fatal(err)
	}
	cross := make([]byte, 20)
	if n, err := mpf.ReadAt(cross, 4); err != nil || n != 20 || string(cross) != expected.String()[4:24] {
		t.Fatalf("ReadAt(4, 20) = (%d, %q, %v), want %q", n, cross, err, expected.String()[4:24])
	}
	if cur, err := mpf.Seek(0, io.SeekCurrent); err != nil || cur != 2 {
		t.Fatalf("cursor disturbed by ReadAt: pos=%d err=%v, want 2", cur, err)
	}

	// 4. ReadAt near EOF returns partial bytes + io.EOF.
	tail := make([]byte, 10)
	if n, err := mpf.ReadAt(tail, int64(expected.Len()-3)); !errors.Is(err, io.EOF) || n != 3 || string(tail[:3]) != "lta" {
		t.Fatalf("tail ReadAt = (%d, %q, %v), want (3, lta, EOF)", n, tail[:n], err)
	}

	// 5. Negative seek rejected; Close prevents subsequent reads.
	if _, err := mpf.Seek(-1, io.SeekStart); err == nil {
		t.Fatal("expected error for negative seek")
	}
	if err := mpf.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := mpf.Read(tmp); !errors.Is(err, os.ErrClosed) {
		t.Fatalf("Read after Close err = %v, want os.ErrClosed", err)
	}
}

type gcidDriverState struct {
	sawFileAlreadySeekable bool
	sawPreSuppliedGCID     bool
	computedGCID           string
	simulateRapidUpload    bool
}

func setupGCIDTestBackend(t *testing.T, state *gcidDriverState) (*s3Backend, string) {
	t.Helper()
	return setupHookBucket(t, "S3GCIDTestDriver", "gcidb", localDriverHooks{
		put: func(ctx context.Context, d *local.Local, dstDir model.Obj, file model.FileStreamer, up driver.UpdateProgress) error {
			state.sawFileAlreadySeekable = file.GetFile() != nil
			gcid := file.GetHash().GetHash(hash_extend.GCID)
			if len(gcid) >= hash_extend.GCID.Width {
				state.sawPreSuppliedGCID = true
				state.computedGCID = gcid
				if state.simulateRapidUpload {
					return os.WriteFile(filepath.Join(d.RootFolderPath, file.GetName()), []byte("rapid-placeholder"), 0o644)
				}
			} else {
				_, computed, err := stream.CacheFullAndHash(file, &up, hash_extend.GCID, file.GetSize())
				if err != nil {
					return err
				}
				state.computedGCID = computed
			}
			return d.Put(ctx, dstDir, file, up)
		},
	})
}

func TestMultipartCompleteAvoidsSecondTempCopyForGCIDDriver(t *testing.T) {
	ctx := context.Background()
	state := &gcidDriverState{}
	b, root := setupGCIDTestBackend(t, state)

	uploadID, err := b.CreateMultipartUpload(ctx, "gcidb", "movie.bin", nil)
	if err != nil {
		t.Fatal(err)
	}
	p1, p2 := strings.Repeat("A", 300*1024), strings.Repeat("B", 100*1024)
	e1, err := b.UploadPart(ctx, "gcidb", "movie.bin", uploadID, 1, int64(len(p1)), strings.NewReader(p1))
	if err != nil {
		t.Fatal(err)
	}
	e2, err := b.UploadPart(ctx, "gcidb", "movie.bin", uploadID, 2, int64(len(p2)), strings.NewReader(p2))
	if err != nil {
		t.Fatal(err)
	}

	if _, _, err := b.CompleteMultipartUpload(ctx, "gcidb", "movie.bin", uploadID, &gofakes3.CompleteMultipartUploadRequest{
		Parts: []gofakes3.CompletedPart{{PartNumber: 1, ETag: e1}, {PartNumber: 2, ETag: e2}},
	}); err != nil {
		t.Fatalf("CompleteMultipartUpload: %+v", err)
	}

	if !state.sawFileAlreadySeekable {
		t.Fatal("expected multipart completion to pass a seekable model.File so CacheFullAndHash avoids second temp file copy")
	}
	full := p1 + p2
	if wantGCID := gcidHex(full); state.computedGCID != wantGCID {
		t.Fatalf("computed GCID = %q, want %q", state.computedGCID, wantGCID)
	}
	if gotBytes, err := os.ReadFile(filepath.Join(root, "movie.bin")); err != nil || string(gotBytes) != full {
		t.Fatalf("assembled content length = %d (err=%v), want %d", len(gotBytes), err, len(full))
	}
}

func TestPutObjectWithClientSuppliedGCIDPassThroughAndRapidUpload(t *testing.T) {
	ctx := context.Background()
	payload := "client-prehashed-stream-payload"
	wantGCID := gcidHex(payload)

	// Case 1: Normal streaming upload with X-Amz-Meta-Gcid skips CacheFullAndHash.
	state := &gcidDriverState{}
	b, root := setupGCIDTestBackend(t, state)
	if _, err := b.PutObject(ctx, "gcidb", "direct.txt", map[string]string{
		"X-Amz-Meta-Gcid": strings.ToUpper(wantGCID),
	}, strings.NewReader(payload), int64(len(payload))); err != nil {
		t.Fatalf("PutObject: %+v", err)
	}
	if !state.sawPreSuppliedGCID || state.computedGCID != wantGCID {
		t.Fatalf("expected pre-supplied GCID %q, got saw=%v val=%q", wantGCID, state.sawPreSuppliedGCID, state.computedGCID)
	}
	if got, err := os.ReadFile(filepath.Join(root, "direct.txt")); err != nil || string(got) != payload {
		t.Fatalf("stored file = (%q, %v), want %q", got, err, payload)
	}

	// Case 2: Rapid upload early return still records true MD5 ETag.
	state.sawPreSuppliedGCID = false
	state.simulateRapidUpload = true
	if _, err := b.PutObject(ctx, "gcidb", "rapid.txt", map[string]string{
		"X-Amz-Meta-Gcid": wantGCID,
	}, strings.NewReader(payload), int64(len(payload))); err != nil {
		t.Fatalf("rapid PutObject: %+v", err)
	}
	if !state.sawPreSuppliedGCID {
		t.Fatal("expected pre-supplied GCID on rapid upload")
	}
	bucket, _ := getBucketByName("gcidb")
	if rec, err := b.getPersistedMetaForTest(bucket.Path + "/rapid.txt"); err != nil || rec.ETag != md5Quoted(payload) {
		t.Fatalf("rapid upload persisted meta = (%+v, %v), want ETag %q", rec, err, md5Quoted(payload))
	}
}

func TestPutObjectRejectsMismatchedClientGCID(t *testing.T) {
	ctx := context.Background()
	otherContent := "AAAA-different-remote-content-!!"
	bodyContent := "BBBB-actual-uploaded-body-bytes!"

	state := &gcidDriverState{simulateRapidUpload: true}
	b, root := setupGCIDTestBackend(t, state)

	_, err := b.PutObject(ctx, "gcidb", "spoofed.txt", map[string]string{
		"X-Amz-Meta-Gcid": gcidHex(otherContent),
	}, strings.NewReader(bodyContent), int64(len(bodyContent)))
	if err != gofakes3.ErrBadDigest {
		t.Fatalf("mismatched GCID PutObject err = %v, want gofakes3.ErrBadDigest", err)
	}
	if _, statErr := os.Stat(filepath.Join(root, "spoofed.txt")); !os.IsNotExist(statErr) {
		t.Fatalf("expected mismatched rapid-uploaded object to be removed, stat err = %v", statErr)
	}
	bucket, _ := getBucketByName("gcidb")
	if rec, recErr := b.getPersistedMetaForTest(bucket.Path + "/spoofed.txt"); recErr == nil && rec != nil {
		t.Fatalf("expected no persisted metadata after mismatched GCID rejection, got %+v", rec)
	}
}

func TestPutObjectOverwriteWithMismatchedGCIDPreservesOriginal(t *testing.T) {
	ctx := context.Background()
	resetS3AuthSettings(t)
	_, localRoot := setupMultipartBackend(t)

	for _, tc := range []struct {
		name      string
		threshold int64
	}{
		{name: "in_memory_stage", threshold: 4 << 20},
		{name: "temp_file_stage", threshold: 4},
	} {
		t.Run(tc.name, func(t *testing.T) {
			prevThreshold := maxInMemoryGCIDStageBytes
			maxInMemoryGCIDStageBytes = tc.threshold
			t.Cleanup(func() { maxInMemoryGCIDStageBytes = prevThreshold })

			h, err := NewServer(ctx)
			if err != nil {
				t.Fatalf("NewServer: %v", err)
			}

			key := "overwrite-" + tc.name + ".txt"
			origBody := "original-safe-payload-v1"
			if rec := doHTTP(h, http.MethodPut, "/mp/"+key, origBody, map[string]string{"X-Amz-Meta-Tag": "keep-v1"}); rec.Code != http.StatusOK {
				t.Fatalf("initial PUT status = %d body=%s", rec.Code, rec.Body.String())
			}

			rec2 := doHTTP(h, http.MethodPut, "/mp/"+key, "replacement-attempt-body", map[string]string{
				"X-Amz-Meta-Gcid": gcidHex("totally-different-bytes!"),
				"X-Amz-Meta-Tag":  "corrupted-v2",
			})
			if rec2.Code != http.StatusBadRequest || !strings.Contains(rec2.Body.String(), "BadDigest") {
				t.Fatalf("mismatched overwrite PUT = (%d, %s), want 400 BadDigest", rec2.Code, rec2.Body.String())
			}

			if diskBytes, err := os.ReadFile(filepath.Join(localRoot, key)); err != nil || string(diskBytes) != origBody {
				t.Fatalf("disk file after rejected overwrite = (%q, %v), want %q", diskBytes, err, origBody)
			}
			recGet := doHTTP(h, http.MethodGet, "/mp/"+key, "", nil)
			if recGet.Code != http.StatusOK || recGet.Body.String() != origBody || recGet.Header().Get("ETag") != md5Quoted(origBody) || recGet.Header().Get("X-Amz-Meta-Tag") != "keep-v1" {
				t.Fatalf("GET after rejected overwrite = (status=%d body=%q ETag=%q tag=%q)", recGet.Code, recGet.Body.String(), recGet.Header().Get("ETag"), recGet.Header().Get("X-Amz-Meta-Tag"))
			}
		})
	}
}

func TestMultipartCompleteRejectsMismatchedClientGCIDAndPreservesOriginal(t *testing.T) {
	ctx := context.Background()
	state := &gcidDriverState{simulateRapidUpload: true}
	b, root := setupGCIDTestBackend(t, state)

	origBody := "existing-v1-data"
	if _, err := b.PutObject(ctx, "gcidb", "target.bin", map[string]string{"X-Amz-Meta-Ver": "v1"}, strings.NewReader(origBody), int64(len(origBody))); err != nil {
		t.Fatalf("seed PutObject: %v", err)
	}
	state.sawPreSuppliedGCID = false
	state.computedGCID = ""

	part1, part2 := "AAAA-part-one-1234", "BBBB-part-two-5678"
	assembled := part1 + part2

	// Case 1: Mismatched X-Amz-Meta-Gcid on CreateMultipartUpload fails at CompleteMultipartUpload.
	badUploadID, err := b.CreateMultipartUpload(ctx, "gcidb", "target.bin", map[string]string{
		"X-Amz-Meta-Gcid": gcidHex(strings.Repeat("Z", len(assembled))),
		"X-Amz-Meta-Ver":  "v2-spoofed",
	})
	if err != nil {
		t.Fatalf("CreateMultipartUpload: %v", err)
	}
	e1, err := b.UploadPart(ctx, "gcidb", "target.bin", badUploadID, 1, int64(len(part1)), strings.NewReader(part1))
	if err != nil {
		t.Fatal(err)
	}
	e2, err := b.UploadPart(ctx, "gcidb", "target.bin", badUploadID, 2, int64(len(part2)), strings.NewReader(part2))
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := b.CompleteMultipartUpload(ctx, "gcidb", "target.bin", badUploadID, &gofakes3.CompleteMultipartUploadRequest{
		Parts: []gofakes3.CompletedPart{{PartNumber: 1, ETag: e1}, {PartNumber: 2, ETag: e2}},
	}); err != gofakes3.ErrBadDigest {
		t.Fatalf("mismatched multipart Complete err = %v, want ErrBadDigest", err)
	}
	if state.sawPreSuppliedGCID {
		t.Fatal("driver should never have received unverified client GCID")
	}
	if got, err := os.ReadFile(filepath.Join(root, "target.bin")); err != nil || string(got) != origBody {
		t.Fatalf("original file altered after rejected multipart complete: (%q, %v)", got, err)
	}
	if head, err := b.HeadObject(ctx, "gcidb", "target.bin"); err != nil || head.ETag != md5Quoted(origBody) || head.Metadata["X-Amz-Meta-Ver"] != "v1" {
		t.Fatalf("original head altered: (%+v, %v)", head, err)
	}

	// Case 2: Valid matching X-Amz-Meta-Gcid passes verification and succeeds.
	goodGCID := gcidHex(assembled)
	state.simulateRapidUpload = false
	goodUploadID, err := b.CreateMultipartUpload(ctx, "gcidb", "verified.bin", map[string]string{
		"X-Amz-Meta-Gcid": goodGCID,
		"X-Amz-Meta-Ver":  "v2-good",
	})
	if err != nil {
		t.Fatal(err)
	}
	ge1, err := b.UploadPart(ctx, "gcidb", "verified.bin", goodUploadID, 1, int64(len(part1)), strings.NewReader(part1))
	if err != nil {
		t.Fatal(err)
	}
	ge2, err := b.UploadPart(ctx, "gcidb", "verified.bin", goodUploadID, 2, int64(len(part2)), strings.NewReader(part2))
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := b.CompleteMultipartUpload(ctx, "gcidb", "verified.bin", goodUploadID, &gofakes3.CompleteMultipartUploadRequest{
		Parts: []gofakes3.CompletedPart{{PartNumber: 1, ETag: ge1}, {PartNumber: 2, ETag: ge2}},
	}); err != nil {
		t.Fatalf("valid GCID multipart Complete: %+v", err)
	}
	if !state.sawPreSuppliedGCID || state.computedGCID != goodGCID {
		t.Fatalf("expected verified GCID %q to pass through, got saw=%v val=%q", goodGCID, state.sawPreSuppliedGCID, state.computedGCID)
	}
	if got, err := os.ReadFile(filepath.Join(root, "verified.bin")); err != nil || string(got) != assembled {
		t.Fatalf("verified multipart content = (%q, %v), want %q", got, err, assembled)
	}
}

func TestHTTPMultipartGCIDRejectionAndDBErrorRetry(t *testing.T) {
	ctx := context.Background()
	resetS3AuthSettings(t)

	state := &gcidDriverState{simulateRapidUpload: true}
	_, root := setupGCIDTestBackend(t, state)
	h, err := NewServer(ctx)
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}

	initUpload := func(target string, headers map[string]string) string {
		t.Helper()
		rec := doHTTP(h, http.MethodPost, target, "", headers)
		if rec.Code != http.StatusOK {
			t.Fatalf("CreateMultipartUpload %s = %d %s", target, rec.Code, rec.Body.String())
		}
		var out struct {
			UploadID string `xml:"UploadId"`
		}
		if err := xml.Unmarshal(rec.Body.Bytes(), &out); err != nil || out.UploadID == "" {
			t.Fatalf("parse UploadId from %s: %v", rec.Body.String(), err)
		}
		return out.UploadID
	}
	uploadPart := func(key, uploadID string, num int, data string) string {
		t.Helper()
		rec := doHTTP(h, http.MethodPut, "/gcidb/"+key+"?partNumber="+strconv.Itoa(num)+"&uploadId="+uploadID, data, nil)
		if rec.Code != http.StatusOK {
			t.Fatalf("UploadPart %d = %d %s", num, rec.Code, rec.Body.String())
		}
		return rec.Header().Get("ETag")
	}

	// Seed original object over HTTP.
	orig := "original-http-mp-v1"
	if rec := doHTTP(h, http.MethodPut, "/gcidb/doc.bin", orig, nil); rec.Code != http.StatusOK {
		t.Fatalf("seed HTTP PUT = %d %s", rec.Code, rec.Body.String())
	}
	state.sawPreSuppliedGCID = false

	// 1. Spoofed X-Amz-Meta-Gcid returns 400 BadDigest and preserves original file.
	uid1 := initUpload("/gcidb/doc.bin?uploads", map[string]string{"X-Amz-Meta-Gcid": gcidHex("ZZZZZZZZZZ")})
	e1 := uploadPart("doc.bin", uid1, 1, "12345")
	e2 := uploadPart("doc.bin", uid1, 2, "67890")
	compXML := `<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>` + e1 + `</ETag></Part><Part><PartNumber>2</PartNumber><ETag>` + e2 + `</ETag></Part></CompleteMultipartUpload>`
	if rec := doHTTP(h, http.MethodPost, "/gcidb/doc.bin?uploadId="+uid1, compXML, nil); rec.Code != http.StatusBadRequest || !strings.Contains(rec.Body.String(), "BadDigest") {
		t.Fatalf("HTTP spoofed multipart Complete = (%d, %s), want 400 BadDigest", rec.Code, rec.Body.String())
	}
	if got, err := os.ReadFile(filepath.Join(root, "doc.bin")); err != nil || string(got) != orig {
		t.Fatalf("original file corrupted after HTTP spoofed multipart: (%q, %v)", got, err)
	}

	// 2. DB write failure returns 500 and remains retryable once DB recovers.
	state.simulateRapidUpload = false
	uid2 := initUpload("/gcidb/retry.bin?uploads", nil)
	partETag := uploadPart("retry.bin", uid2, 1, "retry-body")
	retryCompXML := `<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>` + partETag + `</ETag></Part></CompleteMultipartUpload>`

	prevUpsert := upsertS3ObjectMetaFn
	upsertS3ObjectMetaFn = func(*model.S3ObjectMeta) error { return os.ErrPermission }
	t.Cleanup(func() { upsertS3ObjectMetaFn = prevUpsert })

	if rec := doHTTP(h, http.MethodPost, "/gcidb/retry.bin?uploadId="+uid2, retryCompXML, nil); rec.Code != http.StatusInternalServerError {
		t.Fatalf("HTTP CompleteMultipartUpload with DB failure = (%d, %s), want 500", rec.Code, rec.Body.String())
	}
	upsertS3ObjectMetaFn = prevUpsert
	if rec := doHTTP(h, http.MethodPost, "/gcidb/retry.bin?uploadId="+uid2, retryCompXML, nil); rec.Code != http.StatusOK {
		t.Fatalf("HTTP retry CompleteMultipartUpload after DB recovery = (%d, %s), want 200", rec.Code, rec.Body.String())
	}
}

func TestHTTPMultipartReaperSyncsWithGoFakeS3Uploader(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	resetS3AuthSettings(t)
	setupMultipartBackend(t)

	h, b, err := newServerWithPathPrefix(ctx, "")
	if err != nil {
		t.Fatalf("newServerWithPathPrefix: %v", err)
	}

	initRec := doHTTP(h, http.MethodPost, "/mp/reap.bin?uploads", "", nil)
	if initRec.Code != http.StatusOK {
		t.Fatalf("CreateMultipartUpload = (%d, %s)", initRec.Code, initRec.Body.String())
	}
	var initOut struct {
		UploadID string `xml:"UploadId"`
	}
	if err := xml.Unmarshal(initRec.Body.Bytes(), &initOut); err != nil || initOut.UploadID == "" {
		t.Fatalf("parse UploadId from %s: %v", initRec.Body.String(), err)
	}

	if partRec := doHTTP(h, http.MethodPut, "/mp/reap.bin?partNumber=1&uploadId="+initOut.UploadID, "part-one", nil); partRec.Code != http.StatusOK {
		t.Fatalf("UploadPart = (%d, %s)", partRec.Code, partRec.Body.String())
	}

	listUploads := func() int {
		t.Helper()
		rec := doHTTP(h, http.MethodGet, "/mp?uploads", "", nil)
		if rec.Code != http.StatusOK {
			t.Fatalf("ListMultipartUploads = (%d, %s)", rec.Code, rec.Body.String())
		}
		var out struct {
			Uploads []struct {
				UploadID string `xml:"UploadId"`
			} `xml:"Upload"`
		}
		if err := xml.Unmarshal(rec.Body.Bytes(), &out); err != nil {
			t.Fatalf("unmarshal ListMultipartUploads: %v", err)
		}
		return len(out.Uploads)
	}

	if cnt := listUploads(); cnt != 1 {
		t.Fatalf("ListMultipartUploads before reap = %d, want 1", cnt)
	}
	if partsRec := doHTTP(h, http.MethodGet, "/mp/reap.bin?uploadId="+initOut.UploadID, "", nil); partsRec.Code != http.StatusOK || !strings.Contains(partsRec.Body.String(), "<PartNumber>1</PartNumber>") {
		t.Fatalf("ListParts before reap = (%d, %s), want 200 with part 1", partsRec.Code, partsRec.Body.String())
	}

	val, ok := b.uploads.Load(gofakes3.UploadID(initOut.UploadID))
	if !ok {
		t.Fatalf("expected upload %s in backend map", initOut.UploadID)
	}
	state := val.(*multipartState)
	state.mu.Lock()
	state.lastActivity = state.lastActivity.Add(-2 * defaultMultipartTTL)
	state.mu.Unlock()

	b.reapExpired(state.lastActivity.Add(2*defaultMultipartTTL), defaultMultipartTTL)

	if cnt := listUploads(); cnt != 0 {
		t.Fatalf("ListMultipartUploads after reap = %d, want 0", cnt)
	}
	if partsRec := doHTTP(h, http.MethodGet, "/mp/reap.bin?uploadId="+initOut.UploadID, "", nil); partsRec.Code != http.StatusNotFound || !strings.Contains(partsRec.Body.String(), "<Code>NoSuchUpload</Code>") {
		t.Fatalf("ListParts after reap = (%d, %s), want 404 NoSuchUpload", partsRec.Code, partsRec.Body.String())
	}
	if putPartRec := doHTTP(h, http.MethodPut, "/mp/reap.bin?partNumber=2&uploadId="+initOut.UploadID, "part-two", nil); putPartRec.Code != http.StatusNotFound || !strings.Contains(putPartRec.Body.String(), "<Code>NoSuchUpload</Code>") {
		t.Fatalf("UploadPart after reap = (%d, %s), want 404 NoSuchUpload", putPartRec.Code, putPartRec.Body.String())
	}
}
