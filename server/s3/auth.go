package s3

import (
	"context"
	"encoding/xml"
	"fmt"
	"math"
	"net/http"
	"net/url"
	"path"
	"strings"
	"sync"

	"github.com/OpenListTeam/OpenList/v4/internal/conf"
	"github.com/OpenListTeam/OpenList/v4/internal/setting"
	"github.com/OpenListTeam/gofakes3"
	"github.com/OpenListTeam/gofakes3/signature"
	log "github.com/sirupsen/logrus"
	"golang.org/x/time/rate"
)

type s3AccessKeyCtxKey struct{}

func withS3AccessKey(ctx context.Context, key *conf.S3AccessKey) context.Context {
	return context.WithValue(ctx, s3AccessKeyCtxKey{}, key)
}

func s3AccessKeyFromContext(ctx context.Context) *conf.S3AccessKey {
	if ctx == nil {
		return nil
	}
	key, _ := ctx.Value(s3AccessKeyCtxKey{}).(*conf.S3AccessKey)
	return key
}

// allowsBucket checks whether an authenticated S3 credential is permitted to
// access bucketName. Nil key (open/unauthenticated mode) or an empty Buckets
// list grants access to all configured buckets.
func allowsBucket(key *conf.S3AccessKey, bucketName string) bool {
	if key == nil || len(key.Buckets) == 0 {
		return true
	}
	for _, allowed := range key.Buckets {
		if strings.TrimSpace(allowed) == bucketName {
			return true
		}
	}
	return false
}

type s3AuthConfigState int

const (
	s3AuthUnconfigured s3AuthConfigState = iota
	s3AuthConfigured
	s3AuthInvalid
)

// resolveAccessKeys dynamically collects all active S3 credentials from:
//  1. config.json (conf.Conf.S3.AccessKeys — loaded into memory at startup;
//     changes to config.json on disk require restarting OpenList)
//  2. Admin DB setting (s3_access_keys JSON array — dynamically read per
//     request, overrides same AccessKeyID without restarting)
//  3. Legacy single global key pair (s3_access_key_id / s3_secret_access_key —
//     dynamically read per request for backward compatibility)
//
// Returns s3AuthUnconfigured ONLY when all three sources are completely empty.
// Any malformed JSON, incomplete credential (missing AccessKeyID, enabled key
// missing SecretAccessKey, half-configured legacy pair, invalid rate limit, or
// duplicate AccessKeyID within a single source) returns s3AuthInvalid so the
// middleware fails closed instead of silently opening unauthenticated access.
func resolveAccessKeys() (map[string]conf.S3AccessKey, s3AuthConfigState, error) {
	keys := make(map[string]conf.S3AccessKey)
	disabledAKs := make(map[string]struct{})
	hasAnyConfig := false

	processList := func(source string, list []conf.S3AccessKey) error {
		seenInSource := make(map[string]struct{}, len(list))
		for i, k := range list {
			hasAnyConfig = true
			ak := strings.TrimSpace(k.AccessKeyID)
			sk := strings.TrimSpace(k.SecretAccessKey)
			if ak == "" {
				return fmt.Errorf("%s[%d]: empty access_key_id", source, i)
			}
			if _, dup := seenInSource[ak]; dup {
				return fmt.Errorf("%s[%d]: duplicate access_key_id %q", source, i, ak)
			}
			seenInSource[ak] = struct{}{}
			if math.IsNaN(k.RateLimit) || math.IsInf(k.RateLimit, 0) || k.RateLimit < 0 {
				return fmt.Errorf("%s[%d]: invalid rate_limit for %q", source, i, ak)
			}
			if k.Disabled {
				disabledAKs[ak] = struct{}{}
				delete(keys, ak)
				continue
			}
			if sk == "" {
				return fmt.Errorf("%s[%d]: enabled key %q missing secret_access_key", source, i, ak)
			}
			delete(disabledAKs, ak)
			k.AccessKeyID = ak
			k.SecretAccessKey = sk
			cleanedBuckets := make([]string, 0, len(k.Buckets))
			for _, b := range k.Buckets {
				if b = strings.TrimSpace(b); b != "" {
					cleanedBuckets = append(cleanedBuckets, b)
				}
			}
			k.Buckets = cleanedBuckets
			keys[ak] = k
		}
		return nil
	}

	if conf.Conf != nil && len(conf.Conf.S3.AccessKeys) > 0 {
		if err := processList("config.s3.access_keys", conf.Conf.S3.AccessKeys); err != nil {
			return nil, s3AuthInvalid, err
		}
	}

	if raw := strings.TrimSpace(setting.GetStr(conf.S3AccessKeys)); raw != "" && raw != "[]" {
		hasAnyConfig = true
		dbKeys, err := parseDBAccessKeys(raw)
		if err != nil {
			return nil, s3AuthInvalid, fmt.Errorf("failed to parse %s: %w", conf.S3AccessKeys, err)
		}
		if err := processList(conf.S3AccessKeys, dbKeys); err != nil {
			return nil, s3AuthInvalid, err
		}
	}

	legacyAK := strings.TrimSpace(setting.GetStr(conf.S3AccessKeyId))
	legacySK := strings.TrimSpace(setting.GetStr(conf.S3SecretAccessKey))
	if legacyAK != "" || legacySK != "" {
		hasAnyConfig = true
		if legacyAK == "" || legacySK == "" {
			return nil, s3AuthInvalid, fmt.Errorf("incomplete legacy S3 credentials: both %s and %s must be set", conf.S3AccessKeyId, conf.S3SecretAccessKey)
		}
		if _, isDisabled := disabledAKs[legacyAK]; !isDisabled {
			if _, exists := keys[legacyAK]; !exists {
				keys[legacyAK] = conf.S3AccessKey{
					Name:            "default",
					AccessKeyID:     legacyAK,
					SecretAccessKey: legacySK,
				}
			}
		}
	}

	if !hasAnyConfig {
		return keys, s3AuthUnconfigured, nil
	}
	return keys, s3AuthConfigured, nil
}

var dbAccessKeysCache jsonSliceCache[conf.S3AccessKey]

func parseDBAccessKeys(raw string) ([]conf.S3AccessKey, error) {
	return dbAccessKeysCache.parse(raw)
}

type s3RateLimiterEntry struct {
	rate    float64
	limiter *rate.Limiter
}

type s3RateLimiterStore struct {
	mu       sync.Mutex
	limiters map[string]*s3RateLimiterEntry
}

func newS3RateLimiterStore() *s3RateLimiterStore {
	return &s3RateLimiterStore{
		limiters: make(map[string]*s3RateLimiterEntry),
	}
}

func (s *s3RateLimiterStore) prune(activeKeys map[string]conf.S3AccessKey) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.limiters) <= len(activeKeys) {
		return
	}
	for ak := range s.limiters {
		if _, ok := activeKeys[ak]; !ok {
			delete(s.limiters, ak)
		}
	}
}

func (s *s3RateLimiterStore) allow(accessKeyID string, rps float64) bool {
	if math.IsNaN(rps) || math.IsInf(rps, 0) || rps <= 0 {
		return true
	}
	s.mu.Lock()
	entry := s.limiters[accessKeyID]
	if entry == nil || entry.rate != rps {
		burst := int(math.Ceil(rps))
		if burst < 1 {
			burst = 1
		}
		entry = &s3RateLimiterEntry{
			rate:    rps,
			limiter: rate.NewLimiter(rate.Limit(rps), burst),
		}
		s.limiters[accessKeyID] = entry
	}
	limiter := entry.limiter
	s.mu.Unlock()
	return limiter.Allow()
}

type s3ErrorXML struct {
	XMLName xml.Name `xml:"Error"`
	Code    string   `xml:"Code"`
	Message string   `xml:"Message"`
}

func writeS3Error(w http.ResponseWriter, r *http.Request, status int, code, message string) {
	w.Header().Set("Content-Type", "application/xml")
	w.WriteHeader(status)
	if r != nil && r.Method == http.MethodHead {
		return
	}
	payload, err := xml.Marshal(s3ErrorXML{Code: code, Message: message})
	if err != nil {
		return
	}
	_, _ = w.Write([]byte(xml.Header))
	_, _ = w.Write(payload)
}

func writeS3SignatureError(w http.ResponseWriter, r *http.Request, code signature.ErrorCode) {
	resp := signature.GetAPIError(code)
	w.Header().Set("Content-Type", "application/xml")
	w.WriteHeader(resp.HTTPStatusCode)
	if r != nil && r.Method == http.MethodHead {
		return
	}
	_, _ = w.Write(signature.EncodeAPIErrorToResponse(resp))
}

func writeS3AccessDenied(w http.ResponseWriter, r *http.Request, msg string) {
	if msg == "" {
		msg = "Access Denied"
	}
	writeS3Error(w, r, http.StatusForbidden, "AccessDenied", msg)
}

func writeS3SlowDown(w http.ResponseWriter, r *http.Request) {
	writeS3Error(w, r, http.StatusServiceUnavailable, string(gofakes3.ErrSlowDown), gofakes3.ErrSlowDown.Message())
}

func extractBucketFromRequestPath(rawPath string) string {
	trimmed := strings.TrimLeft(rawPath, "/")
	if trimmed == "" {
		return ""
	}
	bucket, _, _ := strings.Cut(trimmed, "/")
	return bucket
}

func extractCopySourceBucket(headerVal string) string {
	val := strings.TrimSpace(headerVal)
	if val == "" {
		return ""
	}
	if unescaped, err := url.PathUnescape(val); err == nil {
		val = unescaped
	}
	val = strings.TrimLeft(val, "/")
	bucket, key, ok := strings.Cut(val, "/")
	if !ok || bucket == "" || key == "" {
		return ""
	}
	return bucket
}

func isReadOnlyMethod(method string) bool {
	switch method {
	case http.MethodGet, http.MethodHead, http.MethodOptions:
		return true
	default:
		return false
	}
}

func stripS3PathPrefix(rawPath, prefix string) string {
	if prefix == "" || prefix == "/" {
		return rawPath
	}
	cleanPrefix := "/" + strings.Trim(prefix, "/")
	if rawPath == cleanPrefix {
		return "/"
	}
	if strings.HasPrefix(rawPath, cleanPrefix+"/") {
		return strings.TrimPrefix(rawPath, cleanPrefix)
	}
	return rawPath
}

// s3AuthPolicyMiddleware performs SigV4/SigV2 authentication (with dynamic DB
// key reload), per-key rate limiting, read-only enforcement, and bucket
// whitelist checks. When pathPrefix is non-empty (for example, "/s3" when
// sharing OpenList's main HTTP port), signatures are verified against the
// original incoming path before stripping pathPrefix for downstream S3 handlers.
func s3AuthPolicyMiddleware(next http.Handler, pathPrefix string) http.Handler {
	limiters := newS3RateLimiterStore()
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		forward := func(req *http.Request) {
			if pathPrefix != "" {
				r2 := req.Clone(req.Context())
				r2.URL.Path = stripS3PathPrefix(r2.URL.Path, pathPrefix)
				if r2.URL.RawPath != "" {
					r2.URL.RawPath = stripS3PathPrefix(r2.URL.RawPath, pathPrefix)
				}
				next.ServeHTTP(w, r2)
				return
			}
			next.ServeHTTP(w, req)
		}

		keys, authState, authErr := resolveAccessKeys()
		switch authState {
		case s3AuthUnconfigured:
			limiters.prune(nil)
			forward(r)
			return
		case s3AuthInvalid:
			log.Errorf("s3 auth: rejecting request due to invalid authentication configuration: %v", authErr)
			writeS3AccessDenied(w, r, "Access Denied: invalid S3 authentication configuration")
			return
		}
		limiters.prune(keys)

		var matchedKey *conf.S3AccessKey
		lookup := func(accessKey string) (string, bool) {
			k, ok := keys[accessKey]
			if !ok {
				return "", false
			}
			keyCopy := k
			matchedKey = &keyCopy
			return k.SecretAccessKey, true
		}

		result := signature.V4SignVerifyWithLookup(r, lookup)
		if result == signature.ErrUnsupportAlgorithm {
			matchedKey = nil
			result = signature.V2SignVerifyWithLookup(r, lookup)
		}
		if result != signature.ErrNone || matchedKey == nil {
			if result == signature.ErrNone {
				writeS3AccessDenied(w, r, "Access Denied")
			} else {
				writeS3SignatureError(w, r, result)
			}
			return
		}

		if matchedKey.RateLimit > 0 && !limiters.allow(matchedKey.AccessKeyID, matchedKey.RateLimit) {
			writeS3SlowDown(w, r)
			return
		}

		if matchedKey.ReadOnly && !isReadOnlyMethod(r.Method) {
			writeS3AccessDenied(w, r, "Access Denied: read-only access key")
			return
		}

		effectivePath := stripS3PathPrefix(r.URL.Path, pathPrefix)
		if bucket := extractBucketFromRequestPath(effectivePath); bucket != "" {
			if !allowsBucket(matchedKey, bucket) {
				writeS3AccessDenied(w, r, "Access Denied: bucket not permitted for this access key")
				return
			}
		}

		if copySrc := r.Header.Get("X-Amz-Copy-Source"); copySrc != "" {
			srcBucket := extractCopySourceBucket(copySrc)
			if srcBucket == "" || !allowsBucket(matchedKey, srcBucket) {
				writeS3AccessDenied(w, r, "Access Denied: copy source bucket not permitted for this access key")
				return
			}
		}

		forward(r.WithContext(withS3AccessKey(r.Context(), matchedKey)))
	})
}

func resolveBucketPath(bucketPath, relPath string, allowRoot bool) (string, error) {
	if !allowRoot && relPath == "" {
		return "", gofakes3.ErrorMessage(gofakes3.ErrInvalidArgument, "invalid object key")
	}
	for _, seg := range strings.Split(strings.ReplaceAll(relPath, "\\", "/"), "/") {
		if seg == ".." || (!allowRoot && seg == ".") {
			return "", gofakes3.ErrorMessage(gofakes3.ErrInvalidArgument, "path traversal is not allowed")
		}
	}
	root := path.Clean("/" + strings.TrimPrefix(bucketPath, "/"))
	fp := path.Join(root, relPath)
	if root == "/" {
		if !strings.HasPrefix(fp, "/") || (!allowRoot && fp == "/") {
			return "", gofakes3.ErrorMessage(gofakes3.ErrInvalidArgument, "invalid object key")
		}
		return fp, nil
	}
	if fp != root && !strings.HasPrefix(fp, root+"/") {
		return "", gofakes3.ErrorMessage(gofakes3.ErrInvalidArgument, "path traversal is not allowed")
	}
	if !allowRoot && fp == root {
		return "", gofakes3.ErrorMessage(gofakes3.ErrInvalidArgument, "path traversal is not allowed")
	}
	return fp, nil
}

// resolveBucketObjectPath joins bucketPath and objectName while guaranteeing
// that the resulting path is strictly a descendant inside bucketPath.
func resolveBucketObjectPath(bucketPath, objectName string) (string, error) {
	return resolveBucketPath(bucketPath, objectName, false)
}

// resolveBucketPrefixPath validates a ListBucket prefix directory path,
// allowing the bucket root itself while rejecting ".." traversal escapes.
func resolveBucketPrefixPath(bucketPath, prefixPath string) (string, error) {
	return resolveBucketPath(bucketPath, prefixPath, true)
}
