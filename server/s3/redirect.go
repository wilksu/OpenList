// Credits: https://pkg.go.dev/github.com/rclone/rclone@v1.65.2/cmd/serve/s3
// Package s3 implements a fake s3 server for openlist
package s3

import (
	"net/http"
	"path"
	"strings"

	"github.com/OpenListTeam/OpenList/v4/internal/conf"
	"github.com/OpenListTeam/OpenList/v4/internal/fs"
	"github.com/OpenListTeam/OpenList/v4/internal/model"
	"github.com/OpenListTeam/OpenList/v4/pkg/utils"
	"github.com/OpenListTeam/OpenList/v4/server/common"
)

func redirectHandler(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if conf.Conf != nil && conf.Conf.S3.DisableRedirect {
			next.ServeHTTP(w, r)
			return
		}
		if u, ok := directObjectURL(r); ok {
			w.Header().Set("Referrer-Policy", "no-referrer")
			w.Header().Set("Cache-Control", "max-age=0, no-cache, no-store, must-revalidate")
			w.Header().Set("Location", u)
			w.WriteHeader(http.StatusFound)
			return
		}
		next.ServeHTTP(w, r)
	})
}

func hasConditionalReadHeader(h http.Header) bool {
	return hasHeader(h, "If-Match") ||
		hasHeader(h, "If-None-Match") ||
		hasHeader(h, "If-Modified-Since") ||
		hasHeader(h, "If-Unmodified-Since") ||
		hasHeader(h, "If-Range")
}

func directObjectURL(r *http.Request) (string, bool) {
	if r.Method != http.MethodGet || hasNonObjectQuery(r) || hasConditionalReadHeader(r.Header) {
		return "", false
	}
	bucketName, objectName, ok := parseObjectPath(r.URL.Path)
	if !ok {
		return "", false
	}
	bucket, err := getBucketByName(bucketName)
	if err != nil {
		return "", false
	}
	if key := s3AccessKeyFromContext(r.Context()); !allowsBucket(key, bucketName) {
		return "", false
	}
	reqPath, err := resolveBucketObjectPath(bucket.Path, objectName)
	if err != nil {
		return "", false
	}
	ctx := withNearestMeta(r.Context(), reqPath)
	storage, err := fs.GetStorage(reqPath, &fs.GetStoragesArgs{})
	if err != nil || common.ShouldProxy(storage, path.Base(reqPath)) {
		return "", false
	}
	link, file, err := fs.Link(ctx, reqPath, model.LinkArgs{
		IP:       utils.ClientIP(r),
		Header:   r.Header,
		Redirect: true,
	})
	if err != nil {
		return "", false
	}
	defer link.Close()
	if file == nil || file.IsDir() || link.URL == "" || link.RangeReader != nil {
		return "", false
	}
	return link.URL, true
}

func parseObjectPath(rawPath string) (bucket, object string, ok bool) {
	parts := strings.SplitN(strings.TrimPrefix(rawPath, "/"), "/", 2)
	if len(parts) != 2 || parts[0] == "" || parts[1] == "" {
		return "", "", false
	}
	return parts[0], parts[1], true
}

// hasNonObjectQuery reports whether the request carries a query parameter that
// requires server-side handling instead of a plain direct-link redirect: either
// gofakes3 sub-resource routing keys (see gofakes3 routing.go) or GetObject
// response-* header overrides (which gofakes3 applies on the proxied response).
func hasNonObjectQuery(r *http.Request) bool {
	query := r.URL.Query()
	for _, key := range []string{
		"uploadId", "uploads", "versioning", "versions", "location",
		"response-content-type", "response-content-language",
		"response-expires", "response-cache-control",
		"response-content-disposition", "response-content-encoding",
	} {
		if _, ok := query[key]; ok {
			return true
		}
	}
	if versionID := query.Get("versionId"); versionID != "" && versionID != "null" {
		return true
	}
	return false
}
