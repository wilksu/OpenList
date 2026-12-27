package s3

import (
	"errors"
	"io"
	"os"
	"sort"
	"sync"

	"github.com/OpenListTeam/OpenList/v4/internal/model"
)

var (
	_ model.File = (*multiPartFile)(nil)
	_ io.Closer  = (*multiPartFile)(nil)
)

type multipartPartRef struct {
	path string
	size int64
}

// multiPartFile presents a sequence of on-disk multipart part files as a single
// logical read-only model.File (Read, ReadAt, Seek, Close).
//
// Implementing model.File lets OpenList's FileStream.CacheFullAndWriter take
// its in-place seekable fast path when hashing (for example, Thunder's GCID),
// avoiding a full second copy to TempDir. Opening parts on demand also bounds
// open file descriptors to at most one regardless of part count.
type multiPartFile struct {
	parts   []multipartPartRef
	offsets []int64
	total   int64

	mu       sync.Mutex
	pos      int64
	openIdx  int
	openFile *os.File
	closed   bool
}

func newMultiPartFile(parts []multipartPartRef) *multiPartFile {
	offsets := make([]int64, len(parts))
	var total int64
	for i, p := range parts {
		offsets[i] = total
		total += p.size
	}
	return &multiPartFile{
		parts:   parts,
		offsets: offsets,
		total:   total,
		openIdx: -1,
	}
}

func (m *multiPartFile) Size() int64 {
	return m.total
}

func (m *multiPartFile) findPartLocked(off int64) int {
	// Return first part index whose end offset > off (automatically skips 0-byte parts).
	return sort.Search(len(m.parts), func(i int) bool {
		return m.offsets[i]+m.parts[i].size > off
	})
}

func (m *multiPartFile) openPartLocked(idx int) (*os.File, error) {
	if m.closed {
		return nil, os.ErrClosed
	}
	if m.openIdx == idx && m.openFile != nil {
		return m.openFile, nil
	}
	if m.openFile != nil {
		_ = m.openFile.Close()
		m.openFile = nil
		m.openIdx = -1
	}
	f, err := os.Open(m.parts[idx].path)
	if err != nil {
		return nil, err
	}
	m.openFile = f
	m.openIdx = idx
	return f, nil
}

func (m *multiPartFile) readAtLocked(p []byte, off int64) (int, error) {
	if m.closed {
		return 0, os.ErrClosed
	}
	if off < 0 {
		return 0, errors.New("s3 multipart: negative read offset")
	}
	if len(p) == 0 {
		return 0, nil
	}
	if off >= m.total {
		return 0, io.EOF
	}

	written := 0
	curOff := off
	idx := m.findPartLocked(curOff)
	for written < len(p) && idx < len(m.parts) {
		part := m.parts[idx]
		if part.size == 0 {
			idx++
			continue
		}
		localOff := curOff - m.offsets[idx]
		avail := part.size - localOff
		if avail <= 0 {
			idx++
			continue
		}
		toRead := int64(len(p) - written)
		if toRead > avail {
			toRead = avail
		}
		f, err := m.openPartLocked(idx)
		if err != nil {
			return written, err
		}
		n, rerr := f.ReadAt(p[written:written+int(toRead)], localOff)
		written += n
		curOff += int64(n)
		if rerr != nil {
			if errors.Is(rerr, io.EOF) {
				if int64(n) == toRead {
					idx++
					continue
				}
				return written, io.ErrUnexpectedEOF
			}
			return written, rerr
		}
		if int64(n) < toRead {
			// Short read without error should not happen on regular files; retry loop.
			continue
		}
		if curOff >= m.offsets[idx]+part.size {
			idx++
		}
	}
	if written < len(p) {
		return written, io.EOF
	}
	return written, nil
}

func (m *multiPartFile) Read(p []byte) (int, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return 0, os.ErrClosed
	}
	if len(p) == 0 {
		return 0, nil
	}
	if m.pos >= m.total {
		return 0, io.EOF
	}
	n, err := m.readAtLocked(p, m.pos)
	m.pos += int64(n)
	if n > 0 && errors.Is(err, io.EOF) {
		return n, nil
	}
	return n, err
}

func (m *multiPartFile) ReadAt(p []byte, off int64) (int, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.readAtLocked(p, off)
}

func (m *multiPartFile) Seek(offset int64, whence int) (int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return 0, os.ErrClosed
	}
	var next int64
	switch whence {
	case io.SeekStart:
		next = offset
	case io.SeekCurrent:
		next = m.pos + offset
	case io.SeekEnd:
		next = m.total + offset
	default:
		return 0, errors.New("s3 multipart: invalid seek whence")
	}
	if next < 0 {
		return 0, errors.New("s3 multipart: negative seek position")
	}
	m.pos = next
	return m.pos, nil
}

func (m *multiPartFile) Close() error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return nil
	}
	m.closed = true
	if m.openFile != nil {
		err := m.openFile.Close()
		m.openFile = nil
		m.openIdx = -1
		return err
	}
	return nil
}
