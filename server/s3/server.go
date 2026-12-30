// Credits: https://pkg.go.dev/github.com/rclone/rclone@v1.65.2/cmd/serve/s3
// Package s3 implements a fake s3 server for openlist
package s3

import (
	"context"
	"math/rand"
	"net/http"
	"net/url"
	"strings"
	"sync"

	"github.com/OpenListTeam/gofakes3"
)

var (
	managedBackendsMu sync.Mutex
	managedBackends   []*s3Backend
)

type noopResponseWriter struct {
	header http.Header
}

func (w *noopResponseWriter) Header() http.Header {
	if w.header == nil {
		w.header = make(http.Header)
	}
	return w.header
}

func (w *noopResponseWriter) Write(p []byte) (int, error) {
	return len(p), nil
}

func (w *noopResponseWriter) WriteHeader(int) {}

// Make a new S3 Server to serve the remote.
func NewServer(ctx context.Context) (h http.Handler, err error) {
	return NewServerWithPathPrefix(ctx, "")
}

// NewServerWithPathPrefix creates an S3 Server mounted under pathPrefix
// (for example, "/s3" when sharing OpenList's main HTTP port). SigV4/SigV2
// signatures are verified against the original incoming path before stripping
// pathPrefix for downstream S3 routing.
func NewServerWithPathPrefix(ctx context.Context, pathPrefix string) (h http.Handler, err error) {
	h, _, err = newServerWithPathPrefix(ctx, pathPrefix)
	return h, err
}

// NewManagedServer creates an S3 Server and registers its backend for graceful
// shutdown via Shutdown.
func NewManagedServer(ctx context.Context) (http.Handler, error) {
	return NewManagedServerWithPathPrefix(ctx, "")
}

// NewManagedServerWithPathPrefix creates an S3 Server mounted under pathPrefix
// and registers its backend for graceful shutdown via Shutdown.
func NewManagedServerWithPathPrefix(ctx context.Context, pathPrefix string) (http.Handler, error) {
	h, backend, err := newServerWithPathPrefix(ctx, pathPrefix)
	if err != nil {
		return nil, err
	}
	managedBackendsMu.Lock()
	managedBackends = append(managedBackends, backend)
	managedBackendsMu.Unlock()
	return h, nil
}

// Shutdown stops all managed S3 backend background workers (multipart reaper
// and metadata backup compaction/commit workers) gracefully before db.Close().
func Shutdown(ctx context.Context) {
	managedBackendsMu.Lock()
	backends := managedBackends
	managedBackends = nil
	managedBackendsMu.Unlock()

	for _, b := range backends {
		b.Shutdown(ctx)
	}
}

func newServerWithPathPrefix(ctx context.Context, pathPrefix string) (http.Handler, *s3Backend, error) {
	var newLogger logger
	backend := newBackendWithContext(ctx).(*s3Backend)
	faker := gofakes3.New(
		backend,
		// gofakes3.WithHostBucket(!opt.pathBucketMode),
		gofakes3.WithLogger(newLogger),
		gofakes3.WithRequestID(rand.Uint64()),
		gofakes3.WithoutVersioning(),
		gofakes3.WithIntegrityCheck(true), // Check Content-MD5 if supplied
	)
	fakerServer := faker.Server()
	backend.onReapUpload = func(bucket, object string, uploadID gofakes3.UploadID) {
		abortReq := &http.Request{
			Method: http.MethodDelete,
			URL: &url.URL{
				Path:     "/" + bucket + "/" + strings.TrimPrefix(object, "/"),
				RawQuery: "uploadId=" + url.QueryEscape(string(uploadID)),
			},
			Header: make(http.Header),
		}
		fakerServer.ServeHTTP(&noopResponseWriter{}, abortReq)
	}

	return s3AuthPolicyMiddleware(
		s3RequestGuardMiddleware(
			redirectHandler(
				s3ChunkedPayloadMiddleware(
					rangeStatusHandler(fakerServer),
				),
			),
		),
		pathPrefix,
	), backend, nil
}
