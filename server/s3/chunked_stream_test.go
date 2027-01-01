package s3

import (
	"bytes"
	"context"
	"crypto/sha1"
	"crypto/sha256"
	"encoding/base64"
	"encoding/xml"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/OpenListTeam/OpenList/v4/internal/conf"
	"github.com/OpenListTeam/gofakes3"
	"github.com/aws/aws-sdk-go/aws/credentials"
	v4 "github.com/aws/aws-sdk-go/aws/signer/v4"
)

func buildAWSChunkedBody(chunks [][]byte, withChunkSig bool, trailers map[string]string) []byte {
	var buf bytes.Buffer
	for _, ch := range chunks {
		if len(ch) == 0 {
			continue
		}
		buf.WriteString(strconv.FormatInt(int64(len(ch)), 16))
		if withChunkSig {
			buf.WriteString(";chunk-signature=" + strings.Repeat("a", 64))
		}
		buf.WriteString("\r\n")
		buf.Write(ch)
		buf.WriteString("\r\n")
	}
	if withChunkSig {
		buf.WriteString("0;chunk-signature=" + strings.Repeat("0", 64) + "\r\n")
	} else {
		buf.WriteString("0\r\n")
	}
	for k, v := range trailers {
		buf.WriteString(k)
		buf.WriteString(": ")
		buf.WriteString(v)
		buf.WriteString("\r\n")
	}
	if len(trailers) > 0 && withChunkSig {
		buf.WriteString("x-amz-trailer-signature: " + strings.Repeat("b", 64) + "\r\n")
	}
	buf.WriteString("\r\n")
	return buf.Bytes()
}

func computeS3ChecksumBase64(alg string, data []byte) string {
	switch strings.ToLower(alg) {
	case "crc32":
		h := crc32.NewIEEE()
		_, _ = h.Write(data)
		return base64.StdEncoding.EncodeToString(h.Sum(nil))
	case "crc32c":
		h := crc32.New(castagnoliTable)
		_, _ = h.Write(data)
		return base64.StdEncoding.EncodeToString(h.Sum(nil))
	case "sha1":
		h := sha1.New()
		_, _ = h.Write(data)
		return base64.StdEncoding.EncodeToString(h.Sum(nil))
	case "sha256":
		h := sha256.New()
		_, _ = h.Write(data)
		return base64.StdEncoding.EncodeToString(h.Sum(nil))
	default:
		panic("unknown alg: " + alg)
	}
}

func readAllWithStep(r io.Reader, step int) ([]byte, error) {
	var out bytes.Buffer
	buf := make([]byte, step)
	for {
		n, err := r.Read(buf)
		if n > 0 {
			out.Write(buf[:n])
		}
		if err != nil {
			if errors.Is(err, io.EOF) {
				return out.Bytes(), nil
			}
			return out.Bytes(), err
		}
	}
}

func TestAwsChunkedReaderValidPayloadsAndChecksums(t *testing.T) {
	bigPayload := bytes.Repeat([]byte("0123456789abcdef"), 8192) // 128 KiB

	for _, tc := range []struct {
		name     string
		chunks   [][]byte
		sig      bool
		headers  map[string]string
		trailers map[string]string
		step     int
	}{
		{
			name:   "hmac_no_trailer_multi_chunk",
			chunks: [][]byte{[]byte("hello "), []byte("world!")},
			sig:    true,
			headers: map[string]string{
				"X-Amz-Content-Sha256": streamingPayloadHMACSHA256,
			},
			step: 3,
		},
		{
			name:   "hmac_trailer_crc32_one_byte_reads",
			chunks: [][]byte{[]byte("abc"), []byte("defgh")},
			sig:    true,
			headers: map[string]string{
				"X-Amz-Content-Sha256":         streamingPayloadHMACSHA256Trailer,
				"X-Amz-Trailer":                "x-amz-checksum-crc32",
				"X-Amz-Sdk-Checksum-Algorithm": "CRC32",
			},
			trailers: map[string]string{
				"x-amz-checksum-crc32": computeS3ChecksumBase64("crc32", []byte("abcdefgh")),
			},
			step: 1,
		},
		{
			name:   "hmac_trailer_crc32c_large_stream",
			chunks: [][]byte{bigPayload[:65536], bigPayload[65536:]},
			sig:    true,
			headers: map[string]string{
				"X-Amz-Content-Sha256":         streamingPayloadHMACSHA256Trailer,
				"X-Amz-Trailer":                "x-amz-checksum-crc32c",
				"X-Amz-Sdk-Checksum-Algorithm": "CRC32C",
			},
			trailers: map[string]string{
				"x-amz-checksum-crc32c": computeS3ChecksumBase64("crc32c", bigPayload),
			},
			step: 4096,
		},
		{
			name:   "unsigned_trailer_sha1",
			chunks: [][]byte{[]byte("part1-"), []byte("part2-"), []byte("part3")},
			sig:    false,
			headers: map[string]string{
				"X-Amz-Content-Sha256": streamingPayloadUnsignedTrailer,
				"X-Amz-Trailer":        "x-amz-checksum-sha1",
			},
			trailers: map[string]string{
				"x-amz-checksum-sha1": computeS3ChecksumBase64("sha1", []byte("part1-part2-part3")),
			},
			step: 7,
		},
		{
			name:   "unsigned_trailer_sha256_without_x_amz_trailer_header",
			chunks: [][]byte{[]byte("stream-data")},
			sig:    false,
			headers: map[string]string{
				"X-Amz-Content-Sha256": streamingPayloadUnsignedTrailer,
			},
			trailers: map[string]string{
				"x-amz-checksum-sha256": computeS3ChecksumBase64("sha256", []byte("stream-data")),
			},
			step: 64,
		},
		{
			name:   "empty_payload_with_trailer",
			chunks: nil,
			sig:    true,
			headers: map[string]string{
				"X-Amz-Content-Sha256": streamingPayloadHMACSHA256Trailer,
				"X-Amz-Trailer":        "x-amz-checksum-sha256",
			},
			trailers: map[string]string{
				"x-amz-checksum-sha256": computeS3ChecksumBase64("sha256", nil),
			},
			step: 16,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var want []byte
			for _, ch := range tc.chunks {
				want = append(want, ch...)
			}
			wire := buildAWSChunkedBody(tc.chunks, tc.sig, tc.trailers)
			hdr := make(http.Header)
			for k, v := range tc.headers {
				hdr.Set(k, v)
			}
			r := newAwsChunkedReader(io.NopCloser(bytes.NewReader(wire)), int64(len(want)), hdr)
			defer r.Close()

			got, err := readAllWithStep(r, tc.step)
			if err != nil {
				t.Fatalf("read failed: %v", err)
			}
			if !bytes.Equal(got, want) {
				t.Fatalf("decoded len=%d, want len=%d", len(got), len(want))
			}
		})
	}
}

func TestAwsChunkedReaderRejectsInvalidFramingAndChecksums(t *testing.T) {
	validData := []byte("hello")
	hdrWithTrailer := http.Header{
		"X-Amz-Content-Sha256": {streamingPayloadHMACSHA256Trailer},
		"X-Amz-Trailer":        {"x-amz-checksum-crc32"},
	}

	cases := []struct {
		name       string
		wire       []byte
		decodedLen int64
		hdr        http.Header
		wantBadDig bool
		wantUnexp  bool
	}{
		{
			name:       "checksum_mismatch",
			wire:       buildAWSChunkedBody([][]byte{validData}, true, map[string]string{"x-amz-checksum-crc32": "AAAAAA=="}),
			decodedLen: 5,
			hdr:        hdrWithTrailer,
			wantBadDig: true,
		},
		{
			name:       "missing_declared_trailer",
			wire:       buildAWSChunkedBody([][]byte{validData}, true, nil),
			decodedLen: 5,
			hdr:        hdrWithTrailer,
			wantBadDig: true,
		},
		{
			name:       "truncated_before_zero_chunk",
			wire:       []byte("5\r\nhello\r\n"),
			decodedLen: 5,
			hdr:        http.Header{"X-Amz-Content-Sha256": {streamingPayloadHMACSHA256}},
			wantUnexp:  true,
		},
		{
			name:       "decoded_len_shorter_than_declared",
			wire:       buildAWSChunkedBody([][]byte{[]byte("hi")}, false, nil),
			decodedLen: 5,
			hdr:        http.Header{"X-Amz-Content-Sha256": {streamingPayloadUnsignedTrailer}},
			wantUnexp:  true,
		},
		{
			name:       "decoded_len_longer_than_declared",
			wire:       buildAWSChunkedBody([][]byte{[]byte("hello!")}, false, nil),
			decodedLen: 5,
			hdr:        http.Header{"X-Amz-Content-Sha256": {streamingPayloadUnsignedTrailer}},
			wantUnexp:  true,
		},
		{
			name:       "extra_chunk_after_declared_length",
			wire:       buildAWSChunkedBody([][]byte{[]byte("hello"), []byte("!")}, false, nil),
			decodedLen: 5,
			hdr:        http.Header{"X-Amz-Content-Sha256": {streamingPayloadUnsignedTrailer}},
			wantUnexp:  true,
		},
		{
			name:       "negative_hex_size",
			wire:       []byte("-5\r\nhello\r\n0\r\n\r\n"),
			decodedLen: 5,
			hdr:        http.Header{"X-Amz-Content-Sha256": {streamingPayloadHMACSHA256}},
		},
		{
			name:       "hex_prefix_0x_rejected",
			wire:       []byte("0x5\r\nhello\r\n0\r\n\r\n"),
			decodedLen: 5,
			hdr:        http.Header{"X-Amz-Content-Sha256": {streamingPayloadHMACSHA256}},
		},
		{
			name:       "missing_crlf_after_payload",
			wire:       []byte("5\r\nhelloXX0\r\n\r\n"),
			decodedLen: 5,
			hdr:        http.Header{"X-Amz-Content-Sha256": {streamingPayloadHMACSHA256}},
		},
		{
			name:       "lf_only_line_ending",
			wire:       []byte("5\nhello\n0\n\n"),
			decodedLen: 5,
			hdr:        http.Header{"X-Amz-Content-Sha256": {streamingPayloadHMACSHA256}},
		},
		{
			name:       "oversized_chunk_header_line",
			wire:       []byte("5;ext=" + strings.Repeat("a", maxChunkLineBytes+10) + "\r\nhello\r\n0\r\n\r\n"),
			decodedLen: 5,
			hdr:        http.Header{"X-Amz-Content-Sha256": {streamingPayloadHMACSHA256}},
		},
		{
			name: "oversized_trailer_section",
			wire: func() []byte {
				var b bytes.Buffer
				b.WriteString("5\r\nhello\r\n0\r\n")
				for i := 0; i < 10; i++ {
					b.WriteString(fmt.Sprintf("x-extra-%d: %s\r\n", i, strings.Repeat("z", 2048)))
				}
				b.WriteString("\r\n")
				return b.Bytes()
			}(),
			decodedLen: 5,
			hdr:        http.Header{"X-Amz-Content-Sha256": {streamingPayloadUnsignedTrailer}},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r := newAwsChunkedReader(io.NopCloser(bytes.NewReader(tc.wire)), tc.decodedLen, tc.hdr)
			defer r.Close()
			_, err := io.ReadAll(r)
			if err == nil {
				t.Fatalf("expected error, got nil")
			}
			if tc.wantBadDig && !gofakes3.HasErrorCode(err, gofakes3.ErrBadDigest) {
				t.Fatalf("err = %v, want BadDigest", err)
			}
			if tc.wantUnexp && !errors.Is(err, io.ErrUnexpectedEOF) {
				t.Fatalf("err = %v, want io.ErrUnexpectedEOF", err)
			}
		})
	}
}

func TestHTTPStreamingChunkedPutAndMultipartEndToEnd(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	resetS3AuthSettings(t)

	_, localRoot := setupMultipartBackend(t)
	saveAccessKeysSetting(t, []conf.S3AccessKey{{
		Name:            "stream-writer",
		AccessKeyID:     "AKSTREAM0001",
		SecretAccessKey: "SKSTREAM0001SECRET",
	}})

	h, err := NewServer(ctx)
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	ts := httptest.NewServer(h)
	defer ts.Close()

	signStreamingReq := func(method, targetURL string, wireBody []byte, headers map[string]string) *http.Request {
		req, err := http.NewRequest(method, targetURL, bytes.NewReader(wireBody))
		if err != nil {
			t.Fatalf("new request: %v", err)
		}
		for k, v := range headers {
			req.Header.Set(k, v)
		}
		signer := v4.NewSigner(credentials.NewStaticCredentials("AKSTREAM0001", "SKSTREAM0001SECRET", ""))
		// Pass nil ReadSeeker so v4.Signer preserves the caller's X-Amz-Content-Sha256 (STREAMING-*),
		// then restore the wire body since Sign(..., nil) clears req.Body.
		if _, err := signer.Sign(req, nil, "s3", "us-east-1", time.Now().UTC()); err != nil {
			t.Fatalf("sign v4: %v", err)
		}
		req.Body = io.NopCloser(bytes.NewReader(wireBody))
		req.ContentLength = int64(len(wireBody))
		return req
	}

	// 1. SigV4 PutObject with STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER + Content-Encoding: gzip, aws-chunked.
	payload1 := bytes.Repeat([]byte("aws-sdk-v2-streaming-"), 512)
	wire1 := buildAWSChunkedBody([][]byte{payload1[:4096], payload1[4096:]}, true, map[string]string{
		"x-amz-checksum-crc32c": computeS3ChecksumBase64("crc32c", payload1),
	})
	resp, body := doClientReq(t, signStreamingReq(http.MethodPut, ts.URL+"/mp/sdkv2.bin", wire1, map[string]string{
		"X-Amz-Content-Sha256":         streamingPayloadHMACSHA256Trailer,
		"X-Amz-Decoded-Content-Length": strconv.Itoa(len(payload1)),
		"X-Amz-Trailer":                "x-amz-checksum-crc32c",
		"X-Amz-Sdk-Checksum-Algorithm": "CRC32C",
		"Content-Encoding":             "gzip, aws-chunked",
		"X-Amz-Meta-Tag":               "v2-trailer",
	}))
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("SigV4 streaming PUT = (%d, %s)", resp.StatusCode, string(body))
	}
	if disk, err := os.ReadFile(filepath.Join(localRoot, "sdkv2.bin")); err != nil || !bytes.Equal(disk, payload1) {
		t.Fatalf("disk file mismatch: len=%d err=%v, want len=%d", len(disk), err, len(payload1))
	}
	headResp, _ := doClientReq(t, signS3V4Request(t, http.MethodHead, ts.URL+"/mp/sdkv2.bin", nil, "AKSTREAM0001", "SKSTREAM0001SECRET", nil))
	if headResp.StatusCode != http.StatusOK || headResp.Header.Get("ETag") != md5Quoted(string(payload1)) ||
		headResp.Header.Get("Content-Encoding") != "gzip" || headResp.Header.Get("X-Amz-Meta-Tag") != "v2-trailer" {
		t.Fatalf("HEAD sdkv2.bin = status=%d ETag=%q Content-Encoding=%q Tag=%q",
			headResp.StatusCode, headResp.Header.Get("ETag"), headResp.Header.Get("Content-Encoding"), headResp.Header.Get("X-Amz-Meta-Tag"))
	}

	// 2. Content-Encoding: aws-chunked alone with UNSIGNED-PAYLOAD strips aws-chunked cleanly.
	payload2 := []byte("plain-aws-chunked-body")
	wire2 := buildAWSChunkedBody([][]byte{payload2}, false, map[string]string{
		"x-amz-checksum-sha256": computeS3ChecksumBase64("sha256", payload2),
	})
	resp, body = doClientReq(t, signStreamingReq(http.MethodPut, ts.URL+"/mp/plain-chunked.txt", wire2, map[string]string{
		"X-Amz-Content-Sha256":         "UNSIGNED-PAYLOAD",
		"X-Amz-Decoded-Content-Length": strconv.Itoa(len(payload2)),
		"Content-Encoding":             "aws-chunked",
	}))
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("aws-chunked UNSIGNED PUT = (%d, %s)", resp.StatusCode, string(body))
	}
	headResp, _ = doClientReq(t, signS3V4Request(t, http.MethodHead, ts.URL+"/mp/plain-chunked.txt", nil, "AKSTREAM0001", "SKSTREAM0001SECRET", nil))
	if ce := headResp.Header.Get("Content-Encoding"); ce != "" {
		t.Fatalf("expected aws-chunked to be stripped from Content-Encoding, got %q", ce)
	}

	// 3. Empty object with streaming trailer (valid vs mismatched checksum).
	emptyWireValid := buildAWSChunkedBody(nil, false, map[string]string{
		"x-amz-checksum-sha256": computeS3ChecksumBase64("sha256", nil),
	})
	resp, body = doClientReq(t, signStreamingReq(http.MethodPut, ts.URL+"/mp/empty.bin", emptyWireValid, map[string]string{
		"X-Amz-Content-Sha256":         streamingPayloadUnsignedTrailer,
		"X-Amz-Decoded-Content-Length": "0",
		"X-Amz-Trailer":                "x-amz-checksum-sha256",
	}))
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("empty streaming PUT = (%d, %s)", resp.StatusCode, string(body))
	}
	emptyWireBad := buildAWSChunkedBody(nil, false, map[string]string{
		"x-amz-checksum-sha256": base64.StdEncoding.EncodeToString(make([]byte, 32)),
	})
	resp, body = doClientReq(t, signStreamingReq(http.MethodPut, ts.URL+"/mp/empty-bad.bin", emptyWireBad, map[string]string{
		"X-Amz-Content-Sha256":         streamingPayloadUnsignedTrailer,
		"X-Amz-Decoded-Content-Length": "0",
		"X-Amz-Trailer":                "x-amz-checksum-sha256",
	}))
	if resp.StatusCode != http.StatusBadRequest || !strings.Contains(string(body), "<Code>BadDigest</Code>") {
		t.Fatalf("empty bad checksum PUT = (%d, %s), want 400 BadDigest", resp.StatusCode, string(body))
	}

	// 4. Non-empty streaming PUT with checksum mismatch returns 400 BadDigest (not 500 InternalError).
	badWire := buildAWSChunkedBody([][]byte{[]byte("corrupt-check")}, true, map[string]string{
		"x-amz-checksum-crc32": "AAAAAA==",
	})
	resp, body = doClientReq(t, signStreamingReq(http.MethodPut, ts.URL+"/mp/bad-digest.bin", badWire, map[string]string{
		"X-Amz-Content-Sha256":         streamingPayloadHMACSHA256Trailer,
		"X-Amz-Decoded-Content-Length": "13",
		"X-Amz-Trailer":                "x-amz-checksum-crc32",
	}))
	if resp.StatusCode != http.StatusBadRequest || !strings.Contains(string(body), "<Code>BadDigest</Code>") {
		t.Fatalf("bad checksum PUT = (%d, %s), want 400 BadDigest", resp.StatusCode, string(body))
	}

	// 5. Multipart UploadPart with STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER + CompleteMultipartUpload.
	initResp, initBody := doClientReq(t, signS3V4Request(t, http.MethodPost, ts.URL+"/mp/mp-stream.bin?uploads", nil, "AKSTREAM0001", "SKSTREAM0001SECRET", nil))
	if initResp.StatusCode != http.StatusOK {
		t.Fatalf("CreateMultipartUpload = (%d, %s)", initResp.StatusCode, string(initBody))
	}
	var initOut struct {
		UploadID string `xml:"UploadId"`
	}
	if err := xml.Unmarshal(initBody, &initOut); err != nil || initOut.UploadID == "" {
		t.Fatalf("unmarshal UploadId (%s): %v", string(initBody), err)
	}

	partData := []byte("streaming-multipart-part-1")
	partWire := buildAWSChunkedBody([][]byte{partData[:10], partData[10:]}, true, map[string]string{
		"x-amz-checksum-sha256": computeS3ChecksumBase64("sha256", partData),
	})
	partResp, partBody := doClientReq(t, signStreamingReq(http.MethodPut, ts.URL+"/mp/mp-stream.bin?partNumber=1&uploadId="+initOut.UploadID, partWire, map[string]string{
		"X-Amz-Content-Sha256":         streamingPayloadHMACSHA256Trailer,
		"X-Amz-Decoded-Content-Length": strconv.Itoa(len(partData)),
		"X-Amz-Trailer":                "x-amz-checksum-sha256",
	}))
	if partResp.StatusCode != http.StatusOK {
		t.Fatalf("streaming UploadPart = (%d, %s)", partResp.StatusCode, string(partBody))
	}
	partETag := partResp.Header.Get("ETag")

	// Bad checksum on UploadPart returns 400 BadDigest.
	badPartWire := buildAWSChunkedBody([][]byte{[]byte("bad")}, true, map[string]string{
		"x-amz-checksum-sha256": base64.StdEncoding.EncodeToString(make([]byte, 32)),
	})
	badPartResp, badPartBody := doClientReq(t, signStreamingReq(http.MethodPut, ts.URL+"/mp/mp-stream.bin?partNumber=2&uploadId="+initOut.UploadID, badPartWire, map[string]string{
		"X-Amz-Content-Sha256":         streamingPayloadHMACSHA256Trailer,
		"X-Amz-Decoded-Content-Length": "3",
		"X-Amz-Trailer":                "x-amz-checksum-sha256",
	}))
	if badPartResp.StatusCode != http.StatusBadRequest || !strings.Contains(string(badPartBody), "<Code>BadDigest</Code>") {
		t.Fatalf("bad checksum UploadPart = (%d, %s), want 400 BadDigest", badPartResp.StatusCode, string(badPartBody))
	}

	compXML := `<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>` + partETag + `</ETag></Part></CompleteMultipartUpload>`
	compResp, compBody := doClientReq(t, signS3V4Request(t, http.MethodPost, ts.URL+"/mp/mp-stream.bin?uploadId="+initOut.UploadID, []byte(compXML), "AKSTREAM0001", "SKSTREAM0001SECRET", nil))
	if compResp.StatusCode != http.StatusOK {
		t.Fatalf("CompleteMultipartUpload = (%d, %s)", compResp.StatusCode, string(compBody))
	}
	if got, err := os.ReadFile(filepath.Join(localRoot, "mp-stream.bin")); err != nil || !bytes.Equal(got, partData) {
		t.Fatalf("completed multipart content = (%q, %v), want %q", got, err, partData)
	}

	// 6. X-Amz-Meta-Gcid is never persisted in s3_object_meta or copied on CopyObject.
	gcidBody := []byte("gcid-hygiene-payload")
	gcidVal := gcidHex(string(gcidBody))
	gcidWire := buildAWSChunkedBody([][]byte{gcidBody}, false, nil)
	resp, body = doClientReq(t, signStreamingReq(http.MethodPut, ts.URL+"/mp/with-gcid.bin", gcidWire, map[string]string{
		"X-Amz-Content-Sha256":         streamingPayloadUnsignedTrailer,
		"X-Amz-Decoded-Content-Length": strconv.Itoa(len(gcidBody)),
		"X-Amz-Meta-Gcid":              gcidVal,
		"X-Amz-Meta-Keep":              "yes",
	}))
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("PUT with X-Amz-Meta-Gcid = (%d, %s)", resp.StatusCode, string(body))
	}
	headGCID, _ := doClientReq(t, signS3V4Request(t, http.MethodHead, ts.URL+"/mp/with-gcid.bin", nil, "AKSTREAM0001", "SKSTREAM0001SECRET", nil))
	if gotG := headGCID.Header.Get("X-Amz-Meta-Gcid"); gotG != "" {
		t.Fatalf("expected X-Amz-Meta-Gcid not to be persisted, got %q", gotG)
	}
	if copyResp, copyBody := doClientReq(t, signS3V4Request(t, http.MethodPut, ts.URL+"/mp/copied-no-gcid.bin", nil, "AKSTREAM0001", "SKSTREAM0001SECRET", map[string]string{
		"X-Amz-Copy-Source": "/mp/with-gcid.bin",
	})); copyResp.StatusCode != http.StatusOK {
		t.Fatalf("CopyObject = (%d, %s)", copyResp.StatusCode, string(copyBody))
	}
	headCopied, _ := doClientReq(t, signS3V4Request(t, http.MethodHead, ts.URL+"/mp/copied-no-gcid.bin", nil, "AKSTREAM0001", "SKSTREAM0001SECRET", nil))
	if gotG := headCopied.Header.Get("X-Amz-Meta-Gcid"); gotG != "" || headCopied.Header.Get("X-Amz-Meta-Keep") != "yes" {
		t.Fatalf("copied object headers = (gcid=%q, keep=%q), want (empty, yes)", gotG, headCopied.Header.Get("X-Amz-Meta-Keep"))
	}
}

func TestHTTPChunkedOverwriteWithBadTrailerChecksumPreservesOriginal(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	resetS3AuthSettings(t)

	_, localRoot := setupMultipartBackend(t)
	saveAccessKeysSetting(t, []conf.S3AccessKey{{
		Name:            "overwrite-guard",
		AccessKeyID:     "AKOVER0001",
		SecretAccessKey: "SKOVER0001SECRET",
	}})

	h, err := NewServer(ctx)
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	ts := httptest.NewServer(h)
	defer ts.Close()

	origPayload := []byte("original-safe-bytes")
	origETag := md5Quoted(string(origPayload))

	// 1. Initial PUT /mp/keep.txt succeeds.
	initResp, initBody := doClientReq(t, signS3V4Request(t, http.MethodPut, ts.URL+"/mp/keep.txt", origPayload, "AKOVER0001", "SKOVER0001SECRET", map[string]string{
		"X-Amz-Meta-Tag": "v1",
	}))
	if initResp.StatusCode != http.StatusOK {
		t.Fatalf("initial PUT = (%d, %s)", initResp.StatusCode, string(initBody))
	}

	signStreamingReq := func(targetURL string, wireBody []byte, headers map[string]string) *http.Request {
		req, err := http.NewRequest(http.MethodPut, targetURL, bytes.NewReader(wireBody))
		if err != nil {
			t.Fatalf("new request: %v", err)
		}
		for k, v := range headers {
			req.Header.Set(k, v)
		}
		signer := v4.NewSigner(credentials.NewStaticCredentials("AKOVER0001", "SKOVER0001SECRET", ""))
		if _, err := signer.Sign(req, nil, "s3", "us-east-1", time.Now().UTC()); err != nil {
			t.Fatalf("sign v4: %v", err)
		}
		req.Body = io.NopCloser(bytes.NewReader(wireBody))
		req.ContentLength = int64(len(wireBody))
		return req
	}

	// 2a. Overwrite with mismatched x-amz-checksum-crc32 trailer returns 400 BadDigest.
	badWire := buildAWSChunkedBody([][]byte{[]byte("corrupt-overwrite-payload")}, true, map[string]string{
		"x-amz-checksum-crc32": "AAAAAA==",
	})
	resp, body := doClientReq(t, signStreamingReq(ts.URL+"/mp/keep.txt", badWire, map[string]string{
		"X-Amz-Content-Sha256":         streamingPayloadHMACSHA256Trailer,
		"X-Amz-Decoded-Content-Length": strconv.Itoa(len("corrupt-overwrite-payload")),
		"X-Amz-Trailer":                "x-amz-checksum-crc32",
		"X-Amz-Meta-Tag":               "v2-bad",
	}))
	if resp.StatusCode != http.StatusBadRequest || !strings.Contains(string(body), "<Code>BadDigest</Code>") {
		t.Fatalf("bad checksum overwrite = (%d, %s), want 400 BadDigest", resp.StatusCode, string(body))
	}

	// 2b. Overwrite with truncated aws-chunked body (also exercise temp-file spill path) returns 400 IncompleteBody.
	prevCap := maxInMemoryGCIDStageBytes
	maxInMemoryGCIDStageBytes = 4
	defer func() { maxInMemoryGCIDStageBytes = prevCap }()

	truncWire := []byte("f\r\ntruncated-chunk\r\n") // declares 15 bytes but omits 0-chunk terminator
	resp, body = doClientReq(t, signStreamingReq(ts.URL+"/mp/keep.txt", truncWire, map[string]string{
		"X-Amz-Content-Sha256":         streamingPayloadHMACSHA256Trailer,
		"X-Amz-Decoded-Content-Length": "15",
		"X-Amz-Trailer":                "x-amz-checksum-crc32",
		"X-Amz-Meta-Tag":               "v3-trunc",
	}))
	if resp.StatusCode != http.StatusBadRequest || !strings.Contains(string(body), "<Code>IncompleteBody</Code>") {
		t.Fatalf("truncated chunked overwrite = (%d, %s), want 400 IncompleteBody", resp.StatusCode, string(body))
	}

	// 3. Subsequent GET and HEAD still return original-safe-bytes, original ETag, and X-Amz-Meta-Tag: v1.
	getResp, getBody := doClientReq(t, signS3V4Request(t, http.MethodGet, ts.URL+"/mp/keep.txt", nil, "AKOVER0001", "SKOVER0001SECRET", nil))
	if getResp.StatusCode != http.StatusOK || !bytes.Equal(getBody, origPayload) ||
		getResp.Header.Get("ETag") != origETag || getResp.Header.Get("X-Amz-Meta-Tag") != "v1" {
		t.Fatalf("GET after failed overwrites = (status=%d body=%q ETag=%q Tag=%q), want (%q, %q, v1)",
			getResp.StatusCode, string(getBody), getResp.Header.Get("ETag"), getResp.Header.Get("X-Amz-Meta-Tag"), string(origPayload), origETag)
	}
	headResp, _ := doClientReq(t, signS3V4Request(t, http.MethodHead, ts.URL+"/mp/keep.txt", nil, "AKOVER0001", "SKOVER0001SECRET", nil))
	if headResp.StatusCode != http.StatusOK || headResp.Header.Get("ETag") != origETag || headResp.Header.Get("X-Amz-Meta-Tag") != "v1" {
		t.Fatalf("HEAD after failed overwrites = (status=%d ETag=%q Tag=%q), want (%q, v1)",
			headResp.StatusCode, headResp.Header.Get("ETag"), headResp.Header.Get("X-Amz-Meta-Tag"), origETag)
	}
	if disk, err := os.ReadFile(filepath.Join(localRoot, "keep.txt")); err != nil || !bytes.Equal(disk, origPayload) {
		t.Fatalf("disk file after failed overwrites = (%q, %v), want %q", string(disk), err, string(origPayload))
	}
}
