package s3

import (
	"bytes"
	"crypto/md5"
	"encoding/hex"
	"io"
	"os"
	"strings"

	"github.com/OpenListTeam/OpenList/v4/internal/conf"
	"github.com/OpenListTeam/OpenList/v4/internal/model"
	"github.com/OpenListTeam/OpenList/v4/pkg/utils"
	hash_extend "github.com/OpenListTeam/OpenList/v4/pkg/utils/hash"
	"github.com/OpenListTeam/gofakes3"
)

// maxInMemoryGCIDStageBytes caps in-memory staging for single-shot PutObject
// requests (GCID verification and aws-chunked payload verification); larger
// bodies spill to a private temporary file in conf.Conf.TempDir and are removed
// when stagedUpload.Close() is called.
var maxInMemoryGCIDStageBytes int64 = 4 << 20

type memReadAtSeekerCloser struct {
	*bytes.Reader
}

func (memReadAtSeekerCloser) Close() error { return nil }

var _ model.File = (*memReadAtSeekerCloser)(nil)

type stagedUpload struct {
	file     model.File
	md5Hex   string
	gcid     string
	tempPath string
}

func (s *stagedUpload) Close() error {
	if s == nil {
		return nil
	}
	var firstErr error
	if s.file != nil {
		if c, ok := s.file.(io.Closer); ok {
			if err := c.Close(); err != nil && firstErr == nil {
				firstErr = err
			}
		}
		s.file = nil
	}
	if s.tempPath != "" {
		if err := os.Remove(s.tempPath); err != nil && !os.IsNotExist(err) && firstErr == nil {
			firstErr = err
		}
		s.tempPath = ""
	}
	return firstErr
}

// stageStreamToFile drains up to declaredSize+1 bytes from input into a
// seekable memory buffer (<= maxInMemoryGCIDStageBytes) or a TempDir file.
func stageStreamToFile(input io.Reader, declaredSize int64, extraWriters ...io.Writer) (*stagedUpload, error) {
	var buf bytes.Buffer
	staged, primary := &stagedUpload{}, io.Writer(&buf)
	if declaredSize > maxInMemoryGCIDStageBytes {
		tmpDir := ""
		if conf.Conf != nil && conf.Conf.TempDir != "" {
			if err := os.MkdirAll(conf.Conf.TempDir, 0o700); err == nil {
				tmpDir = conf.Conf.TempDir
			}
		}
		f, err := os.CreateTemp(tmpDir, "s3-stage-*")
		if err != nil {
			return nil, err
		}
		staged.file, staged.tempPath, primary = f, f.Name(), f
	}
	written, err := int64(0), error(nil)
	if input != nil {
		written, err = utils.CopyWithBuffer(io.MultiWriter(append([]io.Writer{primary}, extraWriters...)...), io.LimitReader(input, declaredSize+1))
	}
	if err == nil && written != declaredSize {
		err = gofakes3.ErrIncompleteBody
	}
	if err != nil {
		_ = staged.Close()
		return nil, err
	}
	if f, ok := staged.file.(*os.File); !ok {
		staged.file = memReadAtSeekerCloser{bytes.NewReader(buf.Bytes())}
	} else if _, err := f.Seek(0, io.SeekStart); err != nil {
		_ = staged.Close()
		return nil, err
	}
	return staged, nil
}

func parseValidHexHash(raw string, expectedLen int) string {
	s := strings.TrimSpace(raw)
	if _, err := hex.DecodeString(s); err == nil && len(s) == expectedLen {
		return strings.ToLower(s)
	}
	return ""
}

func extractSuppliedGCID(meta map[string]string, size int64) string {
	if size < 0 {
		return ""
	}
	return parseValidHexHash(getMetaValueCaseInsensitive(meta, "X-Amz-Meta-Gcid"), hash_extend.GCID.Width)
}

// stageAndVerifyPutBody stages input and verifies its GCID before storage mutation.
func stageAndVerifyPutBody(input io.Reader, declaredSize int64, expectedGCID string) (*stagedUpload, error) {
	md5H, gcidH := md5.New(), hash_extend.NewGcid(declaredSize)
	staged, err := stageStreamToFile(input, declaredSize, md5H, gcidH)
	if err != nil {
		return nil, err
	}
	computed := hex.EncodeToString(gcidH.Sum(nil))
	if !strings.EqualFold(computed, strings.TrimSpace(expectedGCID)) {
		_ = staged.Close()
		return nil, gofakes3.ErrBadDigest
	}
	staged.md5Hex, staged.gcid = hex.EncodeToString(md5H.Sum(nil)), computed
	return staged, nil
}

// verifyMultipartGCID seeks combined to 0, streams through hash_extend.NewGcid(total),
// verifies written == total (else gofakes3.ErrIncompleteBody), seeks back to 0,
// and compares against expectedGCID (else gofakes3.ErrBadDigest).
func verifyMultipartGCID(combined *multiPartFile, total int64, expectedGCID string) error {
	if _, err := combined.Seek(0, io.SeekStart); err != nil {
		return err
	}
	gcidH := hash_extend.NewGcid(total)
	if written, err := utils.CopyWithBuffer(gcidH, combined); err != nil {
		return err
	} else if written != total {
		return gofakes3.ErrIncompleteBody
	}
	if _, err := combined.Seek(0, io.SeekStart); err != nil {
		return err
	}
	if !strings.EqualFold(hex.EncodeToString(gcidH.Sum(nil)), strings.TrimSpace(expectedGCID)) {
		return gofakes3.ErrBadDigest
	}
	return nil
}
