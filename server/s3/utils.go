// Credits: https://pkg.go.dev/github.com/rclone/rclone@v1.65.2/cmd/serve/s3
// Package s3 implements a fake s3 server for openlist
package s3

import (
	"context"
	"encoding/json"
	stderrors "errors"
	"net/http"
	"strings"

	"github.com/OpenListTeam/OpenList/v4/internal/conf"
	"github.com/OpenListTeam/OpenList/v4/internal/errs"
	"github.com/OpenListTeam/OpenList/v4/internal/fs"
	"github.com/OpenListTeam/OpenList/v4/internal/model"
	"github.com/OpenListTeam/OpenList/v4/internal/op"
	"github.com/OpenListTeam/OpenList/v4/internal/setting"
	"github.com/OpenListTeam/gofakes3"
)

type Bucket struct {
	Name string `json:"name"`
	Path string `json:"path"`
}

func mapBackendError(err error) error {
	if stderrors.Is(err, errs.TemporaryCapacity) {
		return gofakes3.ErrSlowDown
	}
	return err
}

const emptyObjectName = "ThisIsAnEmptyFolderInTheS3Bucket"

func getAndParseBuckets() ([]Bucket, error) {
	var res []Bucket
	err := json.Unmarshal([]byte(setting.GetStr(conf.S3Buckets)), &res)
	return res, err
}

func getBucketByName(name string) (Bucket, error) {
	buckets, err := getAndParseBuckets()
	if err != nil {
		return Bucket{}, err
	}
	for _, b := range buckets {
		if b.Name == name {
			return b, nil
		}
	}
	return Bucket{}, gofakes3.BucketNotFound(name)
}

func withNearestMeta(ctx context.Context, fp string) context.Context {
	meta, _ := op.GetNearestMeta(fp)
	return context.WithValue(ctx, conf.MetaKey, meta)
}

func ensureParentDir(ctx context.Context, dir string) error {
	if _, err := fs.Get(ctx, dir, &fs.GetArgs{NoLog: true}); err != nil {
		if errs.IsObjectNotFound(err) {
			return fs.MakeDir(ctx, dir)
		}
		return err
	}
	return nil
}

func getDirEntries(ctx context.Context, path string) ([]model.Obj, error) {
	metaCtx := withNearestMeta(ctx, path)
	fi, err := fs.Get(metaCtx, path, &fs.GetArgs{})
	if ctxErr := ctx.Err(); ctxErr != nil {
		return nil, ctxErr
	}
	if err != nil {
		if errs.IsNotFoundError(err) || errs.IsObjectNotFound(err) {
			return nil, gofakes3.ErrNoSuchKey
		}
		return nil, mapBackendError(err)
	}

	if !fi.IsDir() {
		return nil, gofakes3.ErrNoSuchKey
	}

	dirEntries, err := fs.List(metaCtx, path, &fs.ListArgs{})
	if ctxErr := ctx.Err(); ctxErr != nil {
		return nil, ctxErr
	}
	if err != nil {
		return nil, mapBackendError(err)
	}

	return dirEntries, nil
}

func getFileHash(node interface{}) string {
	return ""
}

func prefixParser(p *gofakes3.Prefix) (path, remaining string) {
	idx := strings.LastIndexByte(p.Prefix, '/')
	if idx < 0 {
		return "", p.Prefix
	}
	return p.Prefix[:idx], p.Prefix[idx+1:]
}

func hasHeader(h http.Header, name string) bool {
	_, ok := h[http.CanonicalHeaderKey(name)]
	return ok
}
