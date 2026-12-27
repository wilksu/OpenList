package s3

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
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

