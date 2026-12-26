package s3

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/OpenListTeam/OpenList/v4/drivers/local"
	"github.com/OpenListTeam/OpenList/v4/internal/conf"
	"github.com/OpenListTeam/OpenList/v4/internal/driver"
	"github.com/OpenListTeam/OpenList/v4/internal/model"
	"github.com/OpenListTeam/OpenList/v4/internal/op"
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
	got, err := io.ReadAll(mpf)
	if err != nil {
		t.Fatalf("ReadAll: %v", err)
	}
	if !bytes.Equal(got, expected.Bytes()) {
		t.Fatalf("ReadAll = %q, want %q", got, expected.String())
	}

	// 2. Seek back to start and re-read in small slices.
	pos, err := mpf.Seek(0, io.SeekStart)
	if err != nil || pos != 0 {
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
	n, err := mpf.ReadAt(cross, 4)
	if err != nil || n != 20 {
		t.Fatalf("ReadAt(4, 20) = (%d, %v)", n, err)
	}
	if string(cross) != expected.String()[4:24] {
		t.Fatalf("ReadAt content = %q, want %q", cross, expected.String()[4:24])
	}
	cur, err := mpf.Seek(0, io.SeekCurrent)
	if err != nil || cur != 2 {
		t.Fatalf("cursor disturbed by ReadAt: pos=%d err=%v, want 2", cur, err)
	}

	// 4. ReadAt near EOF returns partial bytes + io.EOF.
	tail := make([]byte, 10)
	n, err = mpf.ReadAt(tail, int64(expected.Len()-3))
	if !errors.Is(err, io.EOF) || n != 3 || string(tail[:3]) != "lta" {
		t.Fatalf("tail ReadAt = (%d, %q, %v), want (3, lta, EOF)", n, tail[:n], err)
	}

	// 5. Negative seek rejected.
	if _, err := mpf.Seek(-1, io.SeekStart); err == nil {
		t.Fatal("expected error for negative seek")
	}

	// 6. Close prevents subsequent reads.
	if err := mpf.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := mpf.Read(tmp); !errors.Is(err, os.ErrClosed) {
		t.Fatalf("Read after Close err = %v, want os.ErrClosed", err)
	}
}

// gcidTestDriver simulates Thunder's Put behavior:
//   - If GCID is missing, calls stream.CacheFullAndHash(file, &up, GCID, size).
//   - Records whether file.GetFile() was already seekable (no second temp file copy)
//     and whether GCID was pre-supplied (skipped CacheFullAndHash completely).
//   - Supports simulated rapid upload (early return without reading body).
type gcidTestDriver struct {
	local.Local
	state *gcidDriverState
}

type gcidDriverState struct {
	sawFileAlreadySeekable bool
	sawPreSuppliedGCID     bool
	computedGCID           string
	simulateRapidUpload    bool
}

func (d *gcidTestDriver) Config() driver.Config {
	c := d.Local.Config()
	c.Name = "S3GCIDTestDriver"
	return c
}

func (d *gcidTestDriver) Put(ctx context.Context, dstDir model.Obj, file model.FileStreamer, up driver.UpdateProgress) error {
	d.state.sawFileAlreadySeekable = file.GetFile() != nil
	gcid := file.GetHash().GetHash(hash_extend.GCID)
	if len(gcid) >= hash_extend.GCID.Width {
		d.state.sawPreSuppliedGCID = true
		d.state.computedGCID = gcid
		if d.state.simulateRapidUpload {
			// Create target file on local backing store without reading stream,
			// simulating Thunder instant rapid upload.
			return os.WriteFile(filepath.Join(d.Local.RootFolderPath, file.GetName()), []byte("rapid-placeholder"), 0o644)
		}
	} else {
		_, computed, err := stream.CacheFullAndHash(file, &up, hash_extend.GCID, file.GetSize())
		if err != nil {
			return err
		}
		d.state.computedGCID = computed
	}
	return d.Local.Put(ctx, dstDir, file, up)
}

func setupGCIDTestBackend(t *testing.T, state *gcidDriverState) (*s3Backend, string) {
	t.Helper()
	ctx := context.Background()
	op.RegisterDriver(func() driver.Driver {
		return &gcidTestDriver{state: state}
	})
	root := t.TempDir()
	addition, _ := json.Marshal(struct {
		RootFolderPath string `json:"root_folder_path"`
	}{RootFolderPath: root})
	mount := "/" + sanitizeTestName(t.Name())
	storageID, err := op.CreateStorage(ctx, model.Storage{
		Driver:    "S3GCIDTestDriver",
		MountPath: mount,
		Addition:  string(addition),
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = op.DeleteStorageById(ctx, storageID) })
	if err := op.SaveSettingItem(&model.SettingItem{
		Key:   conf.S3Buckets,
		Value: `[{"name":"gcidb","path":"` + mount + `"}]`,
	}); err != nil {
		t.Fatal(err)
	}
	return newBackend().(*s3Backend), root
}

func TestMultipartCompleteAvoidsSecondTempCopyForGCIDDriver(t *testing.T) {
	ctx := context.Background()
	state := &gcidDriverState{}
	b, root := setupGCIDTestBackend(t, state)

	uploadID, err := b.CreateMultipartUpload(ctx, "gcidb", "movie.bin", nil)
	if err != nil {
		t.Fatal(err)
	}
	p1 := strings.Repeat("A", 300*1024) // > 256KB to cross GCID block boundary
	p2 := strings.Repeat("B", 100*1024)
	e1, err := b.UploadPart(ctx, "gcidb", "movie.bin", uploadID, 1, int64(len(p1)), strings.NewReader(p1))
	if err != nil {
		t.Fatal(err)
	}
	e2, err := b.UploadPart(ctx, "gcidb", "movie.bin", uploadID, 2, int64(len(p2)), strings.NewReader(p2))
	if err != nil {
		t.Fatal(err)
	}

	if _, _, err := b.CompleteMultipartUpload(ctx, "gcidb", "movie.bin", uploadID, &gofakes3.CompleteMultipartUploadRequest{
		Parts: []gofakes3.CompletedPart{
			{PartNumber: 1, ETag: e1},
			{PartNumber: 2, ETag: e2},
		},
	}); err != nil {
		t.Fatalf("CompleteMultipartUpload: %+v", err)
	}

	if !state.sawFileAlreadySeekable {
		t.Fatal("expected multipart completion to pass a seekable model.File so CacheFullAndHash avoids second temp file copy")
	}

	full := []byte(p1 + p2)
	h := hash_extend.NewGcid(int64(len(full)))
	_, _ = h.Write(full)
	wantGCID := hex.EncodeToString(h.Sum(nil))
	if state.computedGCID != wantGCID {
		t.Fatalf("computed GCID = %q, want %q", state.computedGCID, wantGCID)
	}

	gotBytes, err := os.ReadFile(filepath.Join(root, "movie.bin"))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(gotBytes, full) {
		t.Fatalf("assembled content length = %d, want %d", len(gotBytes), len(full))
	}
}
