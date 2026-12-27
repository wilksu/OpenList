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
// requests that carry a client-supplied X-Amz-Meta-Gcid header; larger bodies
// spill to a private temporary file in conf.Conf.TempDir and are removed after
// the upload completes.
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

func parseValidHexHash(raw string, expectedLen int) string {
	s := strings.TrimSpace(raw)
	if len(s) != expectedLen {
		return ""
	}
	if _, err := hex.DecodeString(s); err != nil {
		return ""
	}
	return strings.ToLower(s)
}

func extractSuppliedGCID(meta map[string]string, size int64) string {
	if size < 0 {
		return ""
	}
	return parseValidHexHash(getMetaValueCaseInsensitive(meta, "X-Amz-Meta-Gcid"), hash_extend.GCID.Width)
}

// stageAndVerifyPutBody drains input once into a seekable staging buffer (or
// temporary file for larger bodies) while computing both MD5 and GCID. It
// rejects mismatched GCIDs BEFORE any target storage mutation occurs so failed
// overwrites never disturb or delete the existing object.
func stageAndVerifyPutBody(input io.Reader, declaredSize int64, expectedGCID string) (*stagedUpload, error) {
	md5Hasher := md5.New()
	gcidHasher := hash_extend.NewGcid(declaredSize)

	var (
		memBuf   *bytes.Buffer
		tmpFile  *os.File
		tmpPath  string
		stageDst io.Writer
	)
	if declaredSize <= maxInMemoryGCIDStageBytes {
		memBuf = bytes.NewBuffer(make([]byte, 0, declaredSize))
		stageDst = memBuf
	} else {
		tmpDir := ""
		if conf.Conf != nil && conf.Conf.TempDir != "" {
			if err := os.MkdirAll(conf.Conf.TempDir, 0o700); err == nil {
				tmpDir = conf.Conf.TempDir
			}
		}
		f, err := os.CreateTemp(tmpDir, "s3-gcid-stage-*")
		if err != nil {
			return nil, err
		}
		tmpFile = f
		tmpPath = f.Name()
		stageDst = f
	}

	cleanupTmp := func() {
		if tmpFile != nil {
			_ = tmpFile.Close()
			tmpFile = nil
		}
		if tmpPath != "" {
			_ = os.Remove(tmpPath)
			tmpPath = ""
		}
	}

	var written int64
	if input != nil {
		var err error
		written, err = utils.CopyWithBuffer(io.MultiWriter(md5Hasher, gcidHasher, stageDst), io.LimitReader(input, declaredSize+1))
		if err != nil {
			cleanupTmp()
			return nil, err
		}
	}
	if written != declaredSize {
		cleanupTmp()
		return nil, gofakes3.ErrIncompleteBody
	}

	actualGCID := hex.EncodeToString(gcidHasher.Sum(nil))
	if !strings.EqualFold(actualGCID, expectedGCID) {
		cleanupTmp()
		return nil, gofakes3.ErrBadDigest
	}

	var stagedFile model.File
	if tmpFile != nil {
		if _, err := tmpFile.Seek(0, io.SeekStart); err != nil {
			cleanupTmp()
			return nil, err
		}
		stagedFile = tmpFile
	} else {
		stagedFile = memReadAtSeekerCloser{Reader: bytes.NewReader(memBuf.Bytes())}
	}

	return &stagedUpload{
		file:     stagedFile,
		md5Hex:   hex.EncodeToString(md5Hasher.Sum(nil)),
		gcid:     strings.ToLower(actualGCID),
		tempPath: tmpPath,
	}, nil
}

// verifyMultipartGCID computes the true GCID directly over the seekable
// assembled part files without creating another temporary file, rewinds the
// reader to offset 0, and returns ErrBadDigest if it disagrees with expectedGCID.
func verifyMultipartGCID(combined *multiPartFile, total int64, expectedGCID string) error {
	if _, err := combined.Seek(0, io.SeekStart); err != nil {
		return err
	}
	h := hash_extend.NewGcid(total)
	written, err := utils.CopyWithBuffer(h, combined)
	if err != nil {
		return err
	}
	if written != total {
		return gofakes3.ErrIncompleteBody
	}
	if _, err := combined.Seek(0, io.SeekStart); err != nil {
		return err
	}
	actualGCID := hex.EncodeToString(h.Sum(nil))
	if !strings.EqualFold(actualGCID, expectedGCID) {
		return gofakes3.ErrBadDigest
	}
	return nil
}
