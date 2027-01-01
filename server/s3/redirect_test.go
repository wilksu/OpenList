package s3

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	"github.com/OpenListTeam/OpenList/v4/drivers/local"
	"github.com/OpenListTeam/OpenList/v4/internal/conf"
	"github.com/OpenListTeam/OpenList/v4/internal/driver"
	"github.com/OpenListTeam/OpenList/v4/internal/model"
)

func TestParseObjectPath(t *testing.T) {
	tests := []struct {
		name       string
		path       string
		wantBucket string
		wantObject string
		wantOK     bool
	}{
		{name: "object", path: "/bucket/path/to/file.txt", wantBucket: "bucket", wantObject: "path/to/file.txt", wantOK: true},
		{name: "missing object", path: "/bucket", wantOK: false},
		{name: "empty bucket", path: "//file.txt", wantOK: false},
		{name: "empty object", path: "/bucket/", wantOK: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			bucket, object, ok := parseObjectPath(tt.path)
			if ok != tt.wantOK || bucket != tt.wantBucket || object != tt.wantObject {
				t.Fatalf("parseObjectPath(%q) = (%q, %q, %v), want (%q, %q, %v)",
					tt.path, bucket, object, ok, tt.wantBucket, tt.wantObject, tt.wantOK)
			}
		})
	}
}

func TestHasNonObjectQuery(t *testing.T) {
	tests := []struct {
		name string
		raw  string
		want bool
	}{
		{name: "no query", raw: "/bucket/object", want: false},
		{name: "aws auth query", raw: "/bucket/object?X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Signature=abc", want: false},
		{name: "legacy auth query", raw: "/bucket/object?AWSAccessKeyId=ak&Signature=sig&Expires=1", want: false},
		{name: "sdk operation marker", raw: "/bucket/object?x-id=GetObject", want: false},
		{name: "response content disposition", raw: "/bucket/object?response-content-disposition=attachment%3Bfilename%3Dx", want: true},
		{name: "response content type", raw: "/bucket/object?response-content-type=text%2Fplain", want: true},
		{name: "response content language", raw: "/bucket/object?response-content-language=en", want: true},
		{name: "response expires", raw: "/bucket/object?response-expires=Wed,%2021%20Oct%202015%2007:28:00%20GMT", want: true},
		{name: "response cache control", raw: "/bucket/object?response-cache-control=no-cache", want: true},
		{name: "response content encoding", raw: "/bucket/object?response-content-encoding=gzip", want: true},
		// list-type is not a routing key in gofakes3: a path with an object
		// segment is dispatched to getObject regardless, so it must not block
		// a direct redirect.
		{name: "list query", raw: "/bucket/object?list-type=2", want: false},
		{name: "multipart uploads", raw: "/bucket/object?uploads", want: true},
		{name: "multipart upload id", raw: "/bucket/object?uploadId=123", want: true},
		{name: "versioning", raw: "/bucket/object?versioning", want: true},
		{name: "versions", raw: "/bucket/object?versions", want: true},
		{name: "bucket location", raw: "/bucket/object?location", want: true},
		{name: "version id", raw: "/bucket/object?versionId=abc", want: true},
		{name: "version id null", raw: "/bucket/object?versionId=null", want: false},
		{name: "version id empty", raw: "/bucket/object?versionId=", want: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			req := httptest.NewRequest("GET", tt.raw, nil)
			if got := hasNonObjectQuery(req); got != tt.want {
				t.Fatalf("hasNonObjectQuery(%q) = %v, want %v", tt.raw, got, tt.want)
			}
		})
	}
}

func TestRedirectHandlerSkipsPUTAndResponseOverrides(t *testing.T) {
	_, root := setupHookBucket(t, "S3RedirectPutAndOverrideDriver", "redir2", localDriverHooks{
		config: func(c driver.Config) driver.Config {
			c.OnlyProxy = false
			c.NoLinkURL = false
			return c
		},
		link: func(context.Context, *local.Local, model.Obj, model.LinkArgs) (*model.Link, error) {
			return &model.Link{URL: "https://cdn.example.com/direct-object"}, nil
		},
	})
	if err := os.WriteFile(filepath.Join(root, "f.txt"), []byte("hi"), 0o600); err != nil {
		t.Fatal(err)
	}

	handler := redirectHandler(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("proxied:" + r.Method))
	}))

	prev := conf.Conf.S3.DisableRedirect
	conf.Conf.S3.DisableRedirect = false
	t.Cleanup(func() { conf.Conf.S3.DisableRedirect = prev })

	// Plain GET still redirects 302.
	rec := doHTTP(handler, http.MethodGet, "/redir2/f.txt", "", nil)
	if rec.Code != http.StatusFound || rec.Header().Get("Location") != "https://cdn.example.com/direct-object" {
		t.Fatalf("plain GET status=%d location=%q, want 302", rec.Code, rec.Header().Get("Location"))
	}

	// GET with response-* query override skips 302 redirect and proxies through next.
	rec = doHTTP(handler, http.MethodGet, "/redir2/f.txt?response-content-disposition=attachment", "", nil)
	if rec.Code != http.StatusOK || rec.Header().Get("Location") != "" || rec.Body.String() != "proxied:GET" {
		t.Fatalf("GET with response-* override = (status=%d loc=%q body=%q), want (200, empty, proxied:GET)",
			rec.Code, rec.Header().Get("Location"), rec.Body.String())
	}

	// PUT never emits 307 redirect.
	rec = doHTTP(handler, http.MethodPut, "/redir2/upload.txt", "payload", nil)
	if rec.Code != http.StatusOK || rec.Header().Get("Location") != "" || rec.Body.String() != "proxied:PUT" {
		t.Fatalf("PUT = (status=%d loc=%q body=%q), want (200, empty, proxied:PUT)",
			rec.Code, rec.Header().Get("Location"), rec.Body.String())
	}
}
