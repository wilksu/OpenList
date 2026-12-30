package s3

import (
	"bytes"
	"encoding/xml"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
)

const maxDeleteObjectsBodyBytes = 4 << 20 // 4 MiB safety cap for POST /<bucket>?delete XML

type s3GuardErr struct {
	status int
	code   string
	msg    string
}

func errNotImpl(msg string) *s3GuardErr {
	return &s3GuardErr{http.StatusNotImplemented, "NotImplemented", msg}
}

func errInvalidArg(msg string) *s3GuardErr {
	return &s3GuardErr{http.StatusBadRequest, "InvalidArgument", msg}
}

func errMalformedXML(msg string) *s3GuardErr {
	return &s3GuardErr{http.StatusBadRequest, "MalformedXML", msg}
}

func errMethodNotAllowed() *s3GuardErr {
	return &s3GuardErr{http.StatusMethodNotAllowed, "MethodNotAllowed", "The specified method is not allowed against this resource."}
}

var (
	globalSafeQueryKeys = map[string]struct{}{
		"x-amz-algorithm": {}, "x-amz-credential": {}, "x-amz-date": {}, "x-amz-expires": {},
		"x-amz-signedheaders": {}, "x-amz-signature": {}, "x-amz-security-token": {},
		"x-amz-content-sha256": {}, "awsaccesskeyid": {}, "signature": {}, "expires": {},
		"security-token": {}, "x-id": {},
	}
	globalUnsupportedHeaders = []string{
		"If-Range", "X-Amz-Mfa",
		"X-Amz-Server-Side-Encryption-Customer-Algorithm",
		"X-Amz-Server-Side-Encryption-Customer-Key",
		"X-Amz-Server-Side-Encryption-Customer-Key-Md5",
		"X-Amz-Copy-Source-Server-Side-Encryption-Customer-Algorithm",
		"X-Amz-Copy-Source-Server-Side-Encryption-Customer-Key",
		"X-Amz-Copy-Source-Server-Side-Encryption-Customer-Key-Md5",
		"X-Amz-Object-Lock-Mode", "X-Amz-Object-Lock-Retain-Until-Date",
		"X-Amz-Object-Lock-Legal-Hold", "X-Amz-Bypass-Governance-Retention",
		"X-Amz-Expected-Bucket-Owner", "X-Amz-Source-Expected-Bucket-Owner",
		"X-Amz-If-Match-Last-Modified-Time", "X-Amz-If-Match-Size",
	}
	conditionalHeaders = []string{
		"If-Match", "If-None-Match", "If-Modified-Since", "If-Unmodified-Since", "If-Range",
	}
	unsupportedWriteHeaders = []string{"X-Amz-Tagging", "X-Amz-Website-Redirect-Location"}
	copySourceCondHeaders   = []string{
		"X-Amz-Copy-Source-If-Match", "X-Amz-Copy-Source-If-None-Match",
		"X-Amz-Copy-Source-If-Modified-Since", "X-Amz-Copy-Source-If-Unmodified-Since",
		"X-Amz-Copy-Source-Range",
	}

	queryEmpty           = map[string]struct{}{}
	queryLocation        = map[string]struct{}{"location": {}}
	queryVersioning      = map[string]struct{}{"versioning": {}}
	queryListObjects     = map[string]struct{}{"list-type": {}, "prefix": {}, "delimiter": {}, "marker": {}, "max-keys": {}, "continuation-token": {}, "start-after": {}, "encoding-type": {}, "fetch-owner": {}}
	queryListUploads     = map[string]struct{}{"uploads": {}, "delimiter": {}, "encoding-type": {}, "key-marker": {}, "max-uploads": {}, "prefix": {}, "upload-id-marker": {}}
	queryDeleteMulti     = map[string]struct{}{"delete": {}}
	queryGetOrHeadObject = map[string]struct{}{"versionId": {}, "response-content-type": {}, "response-content-language": {}, "response-expires": {}, "response-cache-control": {}, "response-content-disposition": {}, "response-content-encoding": {}}
	queryDeleteObject    = map[string]struct{}{"versionId": {}}
	queryUploadsOnly     = map[string]struct{}{"uploads": {}}
	queryUploadIDOnly    = map[string]struct{}{"uploadId": {}}
	queryUploadPart      = map[string]struct{}{"uploadId": {}, "partNumber": {}}
	queryListParts       = map[string]struct{}{"uploadId": {}, "max-parts": {}, "part-number-marker": {}, "encoding-type": {}}
)

type s3OpRule struct {
	name             string
	allowedQuery     map[string]struct{}
	forbidCond       bool
	forbidIfModSince bool
	forbidWriteHdrs  bool
	checkVersionID   bool
	requireUploadID  bool
	checkEncoding    bool
	extra            func(r *http.Request, q url.Values) *s3GuardErr
}

type deleteObjectsGuardXML struct {
	XMLName xml.Name `xml:"Delete"`
	Objects []struct {
		Key               string   `xml:"Key"`
		VersionIds        []string `xml:"VersionId"`
		ETags             []string `xml:"ETag"`
		LastModifiedTimes []string `xml:"LastModifiedTime"`
		Sizes             []string `xml:"Size"`
	} `xml:"Object"`
}

func hasNonEmptyHeader(h http.Header, name string) bool {
	for _, v := range h.Values(name) {
		if strings.TrimSpace(v) != "" {
			return true
		}
	}
	return false
}

func firstPresentHeader(h http.Header, names []string, nonEmptyOnly bool) string {
	for _, name := range names {
		if (!nonEmptyOnly && hasHeader(h, name)) || (nonEmptyOnly && hasNonEmptyHeader(h, name)) {
			return name
		}
	}
	return ""
}

func checkVersionIDQuery(q url.Values) *s3GuardErr {
	vals, exists := q["versionId"]
	if !exists {
		return nil
	}
	if len(vals) != 1 {
		return errInvalidArg("duplicate versionId query parameter")
	}
	switch vals[0] {
	case "":
		return errInvalidArg("empty versionId query parameter")
	case "null":
		return nil
	default:
		return errNotImpl("Object versioning is not implemented.")
	}
}

// s3RequestGuardMiddleware enforces a strict allowlist of supported S3
// operations and request semantics AFTER authentication/authorization and
// BEFORE redirectHandler or gofakes3 routing, preventing unsupported
// subresources, versioned requests, or conditional deletes from silently
// falling through with storage side effects.
func s3RequestGuardMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodOptions {
			next.ServeHTTP(w, r)
			return
		}
		if gErr := validateS3Request(r); gErr != nil {
			writeS3Error(w, r, gErr.status, gErr.code, gErr.msg)
			return
		}
		next.ServeHTTP(w, r)
	})
}

func validateS3Request(r *http.Request) *s3GuardErr {
	if badHdr := firstPresentHeader(r.Header, globalUnsupportedHeaders, false); badHdr != "" {
		return errNotImpl("Unsupported S3 header: " + badHdr)
	}
	q, err := url.ParseQuery(r.URL.RawQuery)
	if err != nil {
		return errInvalidArg("Malformed query string")
	}
	bucket, object := "", ""
	if trimmed := strings.Trim(r.URL.Path, "/"); trimmed != "" {
		bucket, object, _ = strings.Cut(trimmed, "/")
	}

	rule, gErr := matchS3OpRule(bucket, object, r.Method, q)
	if gErr != nil {
		return gErr
	}
	for k := range q {
		if _, safe := globalSafeQueryKeys[strings.ToLower(k)]; safe {
			continue
		}
		if _, ok := rule.allowedQuery[k]; !ok {
			return errNotImpl("Unsupported query parameter on " + rule.name + ": " + k)
		}
	}
	if rule.requireUploadID && strings.TrimSpace(q.Get("uploadId")) == "" {
		return errInvalidArg("uploadId must not be empty")
	}
	if rule.checkEncoding {
		if et := q.Get("encoding-type"); et != "" && et != "url" {
			return errInvalidArg("Invalid encoding-type parameter: " + et)
		}
	}
	if rule.checkVersionID {
		if gErr := checkVersionIDQuery(q); gErr != nil {
			return gErr
		}
	}
	if rule.forbidCond && firstPresentHeader(r.Header, conditionalHeaders, false) != "" {
		return errNotImpl("Conditional headers are not supported on " + rule.name + ".")
	}
	if rule.forbidIfModSince && hasHeader(r.Header, "If-Modified-Since") {
		return errNotImpl("If-Modified-Since is not supported on " + rule.name + ".")
	}
	if rule.forbidWriteHdrs {
		if badHdr := firstPresentHeader(r.Header, unsupportedWriteHeaders, true); badHdr != "" {
			return errNotImpl("Unsupported S3 header on " + rule.name + ": " + badHdr)
		}
	}
	if rule.extra != nil {
		if gErr := rule.extra(r, q); gErr != nil {
			return gErr
		}
	}
	return validateStreamingPayloadHeaders(r, rule.name)
}

func validateStreamingPayloadHeaders(r *http.Request, opName string) *s3GuardErr {
	shaVals := r.Header.Values("X-Amz-Content-Sha256")
	if len(shaVals) > 1 {
		return errInvalidArg("Duplicate X-Amz-Content-Sha256 header")
	}
	sha := strings.TrimSpace(r.Header.Get("X-Amz-Content-Sha256"))
	upperSHA := strings.ToUpper(sha)
	isStreamingSHA := strings.HasPrefix(upperSHA, "STREAMING-")
	hasAWSChunkedEnc := hasContentEncodingToken(r.Header, "aws-chunked")

	if !isStreamingSHA && !hasAWSChunkedEnc {
		return nil
	}

	isValidUploadOp := (opName == "PutObject" || opName == "UploadPart") && !hasHeader(r.Header, "X-Amz-Copy-Source")
	if !isValidUploadOp {
		return errInvalidArg("Streaming payload is only valid on PutObject and UploadPart")
	}

	if isStreamingSHA && !isSupportedStreamingSHA(sha) {
		return errNotImpl("Unsupported streaming payload algorithm: " + sha)
	}

	if !hasHeader(r.Header, "X-Amz-Decoded-Content-Length") {
		return errInvalidArg("Missing X-Amz-Decoded-Content-Length for streaming payload")
	}
	if gErr := validateDecodedContentLength(r.Header); gErr != nil {
		return gErr
	}
	return nil
}

func matchS3OpRule(bucket, object, method string, q url.Values) (s3OpRule, *s3GuardErr) {
	// 1. Service-level: "/"
	if bucket == "" {
		if method != http.MethodGet {
			return s3OpRule{}, errMethodNotAllowed()
		}
		return s3OpRule{name: "ListBuckets", allowedQuery: queryEmpty}, nil
	}

	// 2. Bucket-level: "/<bucket>"
	if object == "" {
		switch method {
		case http.MethodHead:
			return s3OpRule{name: "HeadBucket", allowedQuery: queryEmpty}, nil
		case http.MethodGet:
			switch {
			case q.Has("location"):
				return s3OpRule{name: "GetBucketLocation", allowedQuery: queryLocation}, nil
			case q.Has("versioning"):
				return s3OpRule{name: "GetBucketVersioning", allowedQuery: queryVersioning}, nil
			case q.Has("uploads"):
				return s3OpRule{name: "ListMultipartUploads", allowedQuery: queryListUploads, checkEncoding: true}, nil
			default:
				return s3OpRule{
					name: "ListObjects", allowedQuery: queryListObjects, checkEncoding: true,
					extra: func(_ *http.Request, q url.Values) *s3GuardErr {
						if lt := q.Get("list-type"); lt != "" && lt != "2" {
							return errInvalidArg("Invalid list-type parameter: " + lt)
						}
						return nil
					},
				}, nil
			}
		case http.MethodPost:
			if !q.Has("delete") {
				return s3OpRule{}, errNotImpl("Unsupported bucket POST operation.")
			}
			return s3OpRule{
				name: "DeleteObjects", allowedQuery: queryDeleteMulti, forbidCond: true,
				extra: func(r *http.Request, _ url.Values) *s3GuardErr { return validateAndRestoreDeleteObjectsBody(r) },
			}, nil
		case http.MethodPut, http.MethodDelete:
			return s3OpRule{}, errNotImpl("Bucket write and configuration operations are not implemented.")
		default:
			return s3OpRule{}, errMethodNotAllowed()
		}
	}

	// 3. Object-level: "/<bucket>/<object>"
	switch method {
	case http.MethodGet:
		if q.Has("uploadId") {
			return s3OpRule{name: "ListParts", allowedQuery: queryListParts, requireUploadID: true, checkEncoding: true}, nil
		}
		return s3OpRule{name: "GetObject", allowedQuery: queryGetOrHeadObject, checkVersionID: true}, nil
	case http.MethodHead:
		return s3OpRule{name: "HeadObject", allowedQuery: queryGetOrHeadObject, checkVersionID: true}, nil
	case http.MethodPost:
		switch {
		case q.Has("uploads"):
			return s3OpRule{name: "CreateMultipartUpload", allowedQuery: queryUploadsOnly, forbidCond: true, forbidWriteHdrs: true}, nil
		case q.Has("uploadId"):
			return s3OpRule{
				name: "CompleteMultipartUpload", allowedQuery: queryUploadIDOnly, requireUploadID: true, forbidIfModSince: true,
				extra: func(r *http.Request, _ url.Values) *s3GuardErr {
					if hasNonEmptyHeader(r.Header, "X-Amz-Mp-Object-Size") {
						return errNotImpl("X-Amz-Mp-Object-Size is not implemented.")
					}
					return nil
				},
			}, nil
		default:
			return s3OpRule{}, errNotImpl("Unsupported object POST operation.")
		}
	case http.MethodPut:
		if q.Has("uploadId") || q.Has("partNumber") {
			return s3OpRule{
				name: "UploadPart", allowedQuery: queryUploadPart, forbidCond: true,
				extra: validateUploadPartRequest,
			}, nil
		}
		return s3OpRule{
			name: "PutObject", allowedQuery: queryEmpty, forbidIfModSince: true, forbidWriteHdrs: true,
			extra: validateObjectPutOrCopy,
		}, nil
	case http.MethodDelete:
		if q.Has("uploadId") {
			return s3OpRule{name: "AbortMultipartUpload", allowedQuery: queryUploadIDOnly, requireUploadID: true, forbidCond: true}, nil
		}
		return s3OpRule{name: "DeleteObject", allowedQuery: queryDeleteObject, checkVersionID: true, forbidCond: true}, nil
	default:
		return s3OpRule{}, errMethodNotAllowed()
	}
}

func validateDecodedContentLength(h http.Header) *s3GuardErr {
	if !hasHeader(h, "X-Amz-Decoded-Content-Length") {
		return nil
	}
	vals := h.Values("X-Amz-Decoded-Content-Length")
	if len(vals) != 1 {
		return errInvalidArg("Invalid X-Amz-Decoded-Content-Length header")
	}
	if v, err := strconv.ParseInt(vals[0], 10, 64); err != nil || v < 0 {
		return errInvalidArg("Invalid X-Amz-Decoded-Content-Length header")
	}
	return nil
}

func validateUploadPartRequest(r *http.Request, q url.Values) *s3GuardErr {
	if gErr := validateDecodedContentLength(r.Header); gErr != nil {
		return gErr
	}
	if hasNonEmptyHeader(r.Header, "X-Amz-Copy-Source") || firstPresentHeader(r.Header, copySourceCondHeaders, true) != "" {
		return errNotImpl("UploadPartCopy is not implemented.")
	}
	if strings.TrimSpace(q.Get("uploadId")) == "" {
		return errInvalidArg("uploadId is required for UploadPart")
	}
	pn, err := strconv.Atoi(strings.TrimSpace(q.Get("partNumber")))
	if err != nil || pn < 1 || pn > 10000 {
		return errInvalidArg("Invalid partNumber")
	}
	return nil
}

func validateObjectPutOrCopy(r *http.Request, _ url.Values) *s3GuardErr {
	if gErr := validateDecodedContentLength(r.Header); gErr != nil {
		return gErr
	}
	copySrc := r.Header.Get("X-Amz-Copy-Source")
	if copySrc == "" {
		if hasHeader(r.Header, "X-Amz-Copy-Source") {
			return errInvalidArg("Empty X-Amz-Copy-Source header")
		}
		return nil
	}
	if firstPresentHeader(r.Header, copySourceCondHeaders, true) != "" {
		return errNotImpl("CopyObject source condition and range headers are not implemented.")
	}
	if d := strings.TrimSpace(r.Header.Get("X-Amz-Metadata-Directive")); d != "" {
		if u := strings.ToUpper(d); u != "COPY" && u != "REPLACE" {
			return errInvalidArg("Invalid X-Amz-Metadata-Directive: " + d)
		}
	}
	if td := strings.TrimSpace(r.Header.Get("X-Amz-Tagging-Directive")); td != "" {
		switch strings.ToUpper(td) {
		case "REPLACE":
			return errNotImpl("Object tagging replacement on CopyObject is not implemented.")
		case "COPY":
		default:
			return errInvalidArg("Invalid X-Amz-Tagging-Directive: " + td)
		}
	}
	if copySrc != strings.TrimSpace(copySrc) {
		return errInvalidArg("Invalid X-Amz-Copy-Source whitespace")
	}
	srcBucket, rest, ok := strings.Cut(strings.TrimPrefix(copySrc, "/"), "/")
	if !ok || srcBucket == "" || rest == "" {
		return errInvalidArg("Invalid X-Amz-Copy-Source format")
	}
	rawKey, rawQuery, hasQuery := strings.Cut(rest, "?")
	if rawKey == "" {
		return errInvalidArg("Invalid X-Amz-Copy-Source object key")
	}
	if _, err := url.QueryUnescape(rawKey); err != nil {
		return errInvalidArg("Invalid URL encoding in X-Amz-Copy-Source")
	}
	if hasQuery {
		srcQ, err := url.ParseQuery(rawQuery)
		if err != nil {
			return errInvalidArg("Invalid query string in X-Amz-Copy-Source")
		}
		for k := range srcQ {
			if k != "versionId" {
				return errNotImpl("Unsupported query parameter in X-Amz-Copy-Source: " + k)
			}
		}
		if gErr := checkVersionIDQuery(srcQ); gErr != nil {
			return gErr
		}
	}
	return nil
}

func validateAndRestoreDeleteObjectsBody(r *http.Request) *s3GuardErr {
	if r.Body == nil {
		return errMalformedXML("Missing DeleteObjects XML body")
	}
	rawBody, err := io.ReadAll(io.LimitReader(r.Body, maxDeleteObjectsBodyBytes+1))
	_ = r.Body.Close()
	if err != nil {
		return errMalformedXML("Failed to read DeleteObjects request body")
	}
	if int64(len(rawBody)) > maxDeleteObjectsBodyBytes {
		return &s3GuardErr{http.StatusBadRequest, "MaxMessageLengthExceeded", "DeleteObjects request body exceeds maximum size"}
	}
	var parsed deleteObjectsGuardXML
	if err := xml.Unmarshal(rawBody, &parsed); err != nil {
		return errMalformedXML(err.Error())
	}
	for _, obj := range parsed.Objects {
		if len(obj.VersionIds) > 1 {
			return errMalformedXML("Duplicate VersionId element in DeleteObjects entry")
		}
		for _, rawVid := range obj.VersionIds {
			if vid := strings.TrimSpace(rawVid); vid != "" && vid != "null" {
				return errNotImpl("Versioned DeleteObjects is not implemented.")
			}
		}
		if len(obj.ETags) > 0 || len(obj.LastModifiedTimes) > 0 || len(obj.Sizes) > 0 {
			return errNotImpl("Conditional DeleteObjects entries (ETag, LastModifiedTime, Size) are not implemented.")
		}
	}
	r.Body = io.NopCloser(bytes.NewReader(rawBody))
	r.ContentLength = int64(len(rawBody))
	return nil
}
