// Credits: https://pkg.go.dev/github.com/rclone/rclone@v1.65.2/cmd/serve/s3
// Package s3 implements a fake s3 server for openlist
package s3

import (
	"context"
	"math/rand"
	"net/http"

	"github.com/OpenListTeam/gofakes3"
)

// Make a new S3 Server to serve the remote.
func NewServer(ctx context.Context) (h http.Handler, err error) {
	return NewServerWithPathPrefix(ctx, "")
}

// NewServerWithPathPrefix creates an S3 Server mounted under pathPrefix
// (for example, "/s3" when sharing OpenList's main HTTP port). SigV4/SigV2
// signatures are verified against the original incoming path before stripping
// pathPrefix for downstream S3 routing.
func NewServerWithPathPrefix(ctx context.Context, pathPrefix string) (h http.Handler, err error) {
	var newLogger logger
	faker := gofakes3.New(
		newBackendWithContext(ctx),
		// gofakes3.WithHostBucket(!opt.pathBucketMode),
		gofakes3.WithLogger(newLogger),
		gofakes3.WithRequestID(rand.Uint64()),
		gofakes3.WithoutVersioning(),
		gofakes3.WithIntegrityCheck(true), // Check Content-MD5 if supplied
	)

	return s3AuthPolicyMiddleware(
		s3RequestGuardMiddleware(
			redirectHandler(rangeStatusHandler(faker.Server())),
		),
		pathPrefix,
	), nil
}
