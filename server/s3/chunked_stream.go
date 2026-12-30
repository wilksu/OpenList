package s3

import (
	"bufio"
	"crypto/sha1"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"hash"
	"hash/crc32"
	"io"
	"net/http"
	"strconv"
	"strings"

	"github.com/OpenListTeam/gofakes3"
)

const (
	streamingPayloadHMACSHA256        = "STREAMING-AWS4-HMAC-SHA256-PAYLOAD"
	streamingPayloadHMACSHA256Trailer = "STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER"
	streamingPayloadUnsignedTrailer   = "STREAMING-UNSIGNED-PAYLOAD-TRAILER"

	maxChunkLineBytes      = 4 << 10  // 4 KiB per chunk header or trailer line
	maxTrailerSectionBytes = 16 << 10 // 16 KiB total trailer section cap
)

var (
	castagnoliTable = crc32.MakeTable(crc32.Castagnoli)
	s3ChecksumAlgs  = map[string]func() hash.Hash{
		"x-amz-checksum-crc32":  func() hash.Hash { return crc32.NewIEEE() },
		"x-amz-checksum-crc32c": func() hash.Hash { return crc32.New(castagnoliTable) },
		"x-amz-checksum-sha1":   sha1.New,
		"x-amz-checksum-sha256": sha256.New,
	}
)

func isSupportedStreamingSHA(sha string) bool {
	s := strings.TrimSpace(sha)
	return s == streamingPayloadHMACSHA256 || s == streamingPayloadHMACSHA256Trailer || s == streamingPayloadUnsignedTrailer
}

func hasContentEncodingToken(h http.Header, target string) bool {
	for _, v := range h.Values("Content-Encoding") {
		for _, tok := range strings.Split(v, ",") {
			if strings.EqualFold(strings.TrimSpace(tok), target) {
				return true
			}
		}
	}
	return false
}

func stripContentEncodingToken(h http.Header, target string) {
	var kept []string
	for _, v := range h.Values("Content-Encoding") {
		for _, tok := range strings.Split(v, ",") {
			if t := strings.TrimSpace(tok); t != "" && !strings.EqualFold(t, target) {
				kept = append(kept, t)
			}
		}
	}
	if len(kept) == 0 {
		h.Del("Content-Encoding")
	} else {
		h.Set("Content-Encoding", strings.Join(kept, ", "))
	}
}

func isStreamingChunkedRequest(h http.Header) bool {
	return isSupportedStreamingSHA(h.Get("X-Amz-Content-Sha256")) || hasContentEncodingToken(h, "aws-chunked")
}

// s3ChunkedPayloadMiddleware decodes aws-chunked streaming payloads and
// verifies optional trailing checksums after SigV4 auth and before gofakes3.
func s3ChunkedPayloadMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPut || hasHeader(r.Header, "X-Amz-Copy-Source") || !isStreamingChunkedRequest(r.Header) {
			next.ServeHTTP(w, r)
			return
		}
		vals := r.Header.Values("X-Amz-Decoded-Content-Length")
		decodedLen, err := int64(-1), error(nil)
		if len(vals) == 1 {
			decodedLen, err = strconv.ParseInt(strings.TrimSpace(vals[0]), 10, 64)
		}
		if err != nil || decodedLen < 0 {
			writeS3Error(w, r, http.StatusBadRequest, string(gofakes3.ErrInvalidArgument), "Invalid X-Amz-Decoded-Content-Length")
			return
		}
		cr, r2 := newAwsChunkedReader(r.Body, decodedLen, r.Header), r.Clone(r.Context())
		defer func() { _ = cr.Close() }()
		r2.ContentLength, r2.TransferEncoding = decodedLen, nil
		r2.Header.Set("Content-Length", strconv.FormatInt(decodedLen, 10))
		r2.Header.Set("X-Amz-Content-Sha256", "UNSIGNED-PAYLOAD")
		for _, k := range []string{"Transfer-Encoding", "X-Amz-Decoded-Content-Length", "X-Amz-Trailer", "X-Amz-Sdk-Checksum-Algorithm"} {
			r2.Header.Del(k)
		}
		stripContentEncodingToken(r2.Header, "aws-chunked")
		if decodedLen == 0 {
			err, r2.Body = cr.finishAndVerify(), http.NoBody
		} else if q := r.URL.Query(); !q.Has("uploadId") && !q.Has("partNumber") {
			if staged, serr := stageStreamToFile(cr, decodedLen); serr != nil {
				err = serr
			} else {
				defer func() { _ = staged.Close() }()
				r2.Body = staged.file.(io.ReadCloser)
			}
		} else {
			r2.Body = cr
		}
		if err != nil {
			writeChunkedStreamError(w, r, err)
			return
		}
		next.ServeHTTP(w, r2)
	})
}

// writeChunkedStreamError maps *gofakes3.ErrorResponse, gofakes3.Error, and
// io.ErrUnexpectedEOF (to 400 IncompleteBody) or framing errors (to 400 InvalidArgument)
// using writeS3Error.
func writeChunkedStreamError(w http.ResponseWriter, r *http.Request, err error) {
	var resp *gofakes3.ErrorResponse
	var s3Err gofakes3.Error
	if errors.As(err, &resp) {
		writeS3Error(w, r, resp.Code.Status(), string(resp.Code), resp.Message)
	} else if errors.As(err, &s3Err) {
		c := s3Err.ErrorCode()
		writeS3Error(w, r, c.Status(), string(c), s3Err.Error())
	} else if errors.Is(err, io.ErrUnexpectedEOF) {
		writeS3Error(w, r, http.StatusBadRequest, string(gofakes3.ErrIncompleteBody), "Incomplete aws-chunked body")
	} else {
		writeS3Error(w, r, http.StatusBadRequest, string(gofakes3.ErrInvalidArgument), err.Error())
	}
}

type awsChunkedReader struct {
	br               *bufio.Reader
	closer           io.Closer
	decodedLen       int64
	totalDecoded     int64
	chunkRemain      int64
	needCRLF         bool
	eof              bool
	err              error
	hashers          map[string]hash.Hash // lowercase header name -> active hash.Hash (crc32, crc32c, sha1, sha256)
	headerChecksums  map[string]string    // lowercase header name -> expected base64
	declaredTrailers map[string]struct{}  // lowercase checksum trailer names declared in X-Amz-Trailer
}

// newAwsChunkedReader constructs an awsChunkedReader with a bounded bufio.Reader
// and initializes hashers for x-amz-checksum-{crc32,crc32c,sha1,sha256} based on
// present checksum headers, X-Amz-Trailer, X-Amz-Sdk-Checksum-Algorithm, or all 4
// when trailing checksums may appear (-TRAILER / aws-chunked).
func newAwsChunkedReader(body io.ReadCloser, decodedLen int64, header http.Header) *awsChunkedReader {
	r := &awsChunkedReader{
		br: bufio.NewReaderSize(body, 64<<10), closer: body, decodedLen: decodedLen,
		hashers: map[string]hash.Hash{}, headerChecksums: map[string]string{}, declaredTrailers: map[string]struct{}{},
	}
	allTrailers := strings.HasSuffix(strings.TrimSpace(header.Get("X-Amz-Content-Sha256")), "-TRAILER") || hasContentEncodingToken(header, "aws-chunked")
	algHdr := "x-amz-checksum-" + strings.ToLower(strings.TrimSpace(header.Get("X-Amz-Sdk-Checksum-Algorithm")))
	for _, raw := range header.Values("X-Amz-Trailer") {
		for _, tok := range strings.Split(raw, ",") {
			if name := strings.ToLower(strings.TrimSpace(tok)); name != "" {
				r.declaredTrailers[name] = struct{}{}
			}
		}
	}
	for name, newH := range s3ChecksumAlgs {
		if v := strings.TrimSpace(header.Get(name)); v != "" {
			r.headerChecksums[name] = v
		}
		_, isDecl := r.declaredTrailers[name]
		if allTrailers || isDecl || name == algHdr || r.headerChecksums[name] != "" {
			r.hashers[name] = newH()
		}
	}
	return r
}

func (r *awsChunkedReader) Close() error {
	if r.closer != nil {
		return r.closer.Close()
	}
	return nil
}

func (r *awsChunkedReader) nextChunkSize() (int64, error) {
	if r.needCRLF {
		if _, err := readBoundedCRLFLine(r.br, 0); err != nil {
			return 0, err
		}
		r.needCRLF = false
	}
	line, err := readBoundedCRLFLine(r.br, maxChunkLineBytes)
	if err != nil {
		return 0, err
	}
	return parseChunkHeaderSize(line)
}

// Read decodes aws-chunked payload bytes, feeding r.hashers, enforcing exact
// CRLF after each chunk, and eagerly calling r.finishAndVerify() as soon as
// r.totalDecoded == r.decodedLen && r.chunkRemain == 0 (so callers using
// io.LimitReader(..., decodedLen) still verify the 0-chunk and trailers).
// Any error is latched into r.err for subsequent reads.
func (r *awsChunkedReader) Read(p []byte) (int, error) {
	if r.err != nil {
		return 0, r.err
	}
	if r.eof {
		return 0, io.EOF
	}
	if len(p) == 0 {
		return 0, nil
	}
	if r.chunkRemain == 0 && r.totalDecoded < r.decodedLen {
		sz, err := r.nextChunkSize()
		if err != nil || sz == 0 || sz > r.decodedLen-r.totalDecoded {
			if err == nil {
				err = io.ErrUnexpectedEOF
			}
			r.err = err
			return 0, err
		}
		r.chunkRemain, r.needCRLF = sz, true
	}
	var n int
	if r.chunkRemain > 0 {
		if int64(len(p)) > r.chunkRemain {
			p = p[:r.chunkRemain]
		}
		var err error
		if n, err = r.br.Read(p); n > 0 {
			for _, h := range r.hashers {
				_, _ = h.Write(p[:n])
			}
			r.chunkRemain -= int64(n)
			r.totalDecoded += int64(n)
		}
		if err != nil && !(err == io.EOF && r.chunkRemain == 0) {
			if err == io.EOF {
				err = io.ErrUnexpectedEOF
			}
			r.err = err
			return n, err
		}
	}
	if r.chunkRemain == 0 && r.totalDecoded == r.decodedLen {
		if err := r.finishAndVerify(); err != nil {
			r.err = err
			return n, err
		}
		r.eof = true
		return n, io.EOF
	}
	return n, nil
}

// finishAndVerify consumes any pending post-chunk CRLF, reads the terminating
// 0-size chunk header, parses optional trailer lines up to the empty CRLF line
// (max maxTrailerSectionBytes), verifies r.totalDecoded == r.decodedLen (else
// io.ErrUnexpectedEOF), checks declared checksum trailers are present and non-conflicting,
// and verifies base64 checksums against r.hashers (returning gofakes3.ErrorMessage(gofakes3.ErrBadDigest, ...) on mismatch).
func (r *awsChunkedReader) finishAndVerify() error {
	sz, err := r.nextChunkSize()
	if err != nil {
		return err
	}
	if sz != 0 {
		return io.ErrUnexpectedEOF
	}
	trailers := map[string]string{}
	for total := 0; ; {
		tl, err := readBoundedCRLFLine(r.br, maxChunkLineBytes)
		if err != nil {
			return err
		}
		if total += len(tl) + 2; total > maxTrailerSectionBytes {
			return errors.New("chunked trailer section too large")
		}
		if tl == "" {
			break
		}
		k, v, ok := strings.Cut(tl, ":")
		if k = strings.ToLower(strings.TrimSpace(k)); !ok || k == "" {
			return errors.New("malformed chunk trailer")
		}
		if _, dup := trailers[k]; dup && r.hashers[k] != nil {
			return gofakes3.ErrorMessage(gofakes3.ErrInvalidArgument, "duplicate checksum trailer: "+k)
		}
		trailers[k] = strings.TrimSpace(v)
	}
	if r.totalDecoded != r.decodedLen {
		return io.ErrUnexpectedEOF
	}
	for k := range r.declaredTrailers {
		if _, ok := trailers[k]; !ok {
			return gofakes3.ErrorMessage(gofakes3.ErrBadDigest, "missing declared trailer: "+k)
		}
	}
	for k, h := range r.hashers {
		sum := base64.StdEncoding.EncodeToString(h.Sum(nil))
		tv, hasT := trailers[k]
		hv, hasH := r.headerChecksums[k]
		if (hasT && hasH && tv != hv) || (hasT && tv != sum) || (hasH && hv != sum) {
			return gofakes3.ErrorMessage(gofakes3.ErrBadDigest, "checksum mismatch: "+k)
		}
	}
	return nil
}

// readBoundedCRLFLine reads one strict "\r\n"-terminated line of at most maxLen
// content bytes from br (returning io.ErrUnexpectedEOF on unexpected EOF, or an
// error if the line exceeds maxLen or lacks "\r\n").
func readBoundedCRLFLine(br *bufio.Reader, maxLen int) (string, error) {
	line, err := br.ReadSlice('\n')
	if err == io.EOF {
		return "", io.ErrUnexpectedEOF
	}
	if err != nil {
		return "", err
	}
	if len(line) < 2 || line[len(line)-2] != '\r' || len(line)-2 > maxLen {
		return "", errors.New("invalid chunked CRLF line")
	}
	return string(line[:len(line)-2]), nil
}

// parseChunkHeaderSize parses "<hex-size>[;ext...]" from a chunk header line,
// rejecting empty, non-hex, negative, or overflowing sizes.
func parseChunkHeaderSize(line string) (int64, error) {
	s, _, _ := strings.Cut(line, ";")
	u, err := strconv.ParseUint(strings.TrimSpace(s), 16, 63)
	if err != nil {
		return 0, errors.New("invalid chunk size")
	}
	return int64(u), nil
}
