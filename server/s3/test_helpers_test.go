package s3

import (
	"context"
	"crypto/md5"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"

	"github.com/OpenListTeam/OpenList/v4/drivers/local"
	"github.com/OpenListTeam/OpenList/v4/internal/conf"
	"github.com/OpenListTeam/OpenList/v4/internal/db"
	"github.com/OpenListTeam/OpenList/v4/internal/driver"
	"github.com/OpenListTeam/OpenList/v4/internal/model"
	"github.com/OpenListTeam/OpenList/v4/internal/op"
	hash_extend "github.com/OpenListTeam/OpenList/v4/pkg/utils/hash"
)

func (b *s3Backend) getPersistedMetaForTest(fp string) (*model.S3ObjectMeta, error) {
	return db.GetS3ObjectMeta(fp)
}

func md5Quoted(data string) string {
	sum := md5.Sum([]byte(data))
	return `"` + hex.EncodeToString(sum[:]) + `"`
}

func gcidHex(data string) string {
	h := hash_extend.NewGcid(int64(len(data)))
	_, _ = h.Write([]byte(data))
	return hex.EncodeToString(h.Sum(nil))
}

type localDriverHooks struct {
	name   string
	config func(driver.Config) driver.Config
	get    func(context.Context, *local.Local, string) (model.Obj, error)
	list   func(context.Context, *local.Local, model.Obj, model.ListArgs) ([]model.Obj, error)
	link   func(context.Context, *local.Local, model.Obj, model.LinkArgs) (*model.Link, error)
	put    func(context.Context, *local.Local, model.Obj, model.FileStreamer, driver.UpdateProgress) error
	remove func(context.Context, *local.Local, model.Obj) error
}

// hookLocalDriver wraps local.Local with optional method overrides so tests do
// not have to duplicate bespoke driver structs for each scenario.
type hookLocalDriver struct {
	local.Local
	hooks localDriverHooks
}

func (d *hookLocalDriver) Config() driver.Config {
	c := d.Local.Config()
	if d.hooks.name != "" {
		c.Name = d.hooks.name
	}
	if d.hooks.config != nil {
		c = d.hooks.config(c)
	}
	return c
}

func (d *hookLocalDriver) Get(ctx context.Context, p string) (model.Obj, error) {
	if d.hooks.get != nil {
		return d.hooks.get(ctx, &d.Local, p)
	}
	return d.Local.Get(ctx, p)
}

func (d *hookLocalDriver) List(ctx context.Context, dir model.Obj, args model.ListArgs) ([]model.Obj, error) {
	if d.hooks.list != nil {
		return d.hooks.list(ctx, &d.Local, dir, args)
	}
	return d.Local.List(ctx, dir, args)
}

func (d *hookLocalDriver) Link(ctx context.Context, file model.Obj, args model.LinkArgs) (*model.Link, error) {
	if d.hooks.link != nil {
		return d.hooks.link(ctx, &d.Local, file, args)
	}
	return d.Local.Link(ctx, file, args)
}

func (d *hookLocalDriver) Put(ctx context.Context, dstDir model.Obj, stream model.FileStreamer, up driver.UpdateProgress) error {
	if d.hooks.put != nil {
		return d.hooks.put(ctx, &d.Local, dstDir, stream, up)
	}
	return d.Local.Put(ctx, dstDir, stream, up)
}

func (d *hookLocalDriver) Remove(ctx context.Context, obj model.Obj) error {
	if d.hooks.remove != nil {
		return d.hooks.remove(ctx, &d.Local, obj)
	}
	return d.Local.Remove(ctx, obj)
}

func mountLocalStorage(t *testing.T, driverName, mount string, showHidden bool) string {
	t.Helper()
	ctx := context.Background()
	root := t.TempDir()
	addition, _ := json.Marshal(struct {
		RootFolderPath string `json:"root_folder_path"`
		ShowHidden     bool   `json:"show_hidden"`
		Thumbnail      bool   `json:"thumbnail"`
	}{RootFolderPath: root, ShowHidden: showHidden, Thumbnail: false})
	storageID, err := op.CreateStorage(ctx, model.Storage{
		Driver:    driverName,
		MountPath: mount,
		Addition:  string(addition),
	})
	if err != nil {
		t.Fatalf("create storage %s at %s: %+v", driverName, mount, err)
	}
	t.Cleanup(func() { _ = op.DeleteStorageById(ctx, storageID) })
	return root
}

func mountHookStorage(t *testing.T, driverName, mountSuffix string, hooks localDriverHooks) (string, string) {
	t.Helper()
	hooks.name = driverName
	op.RegisterDriver(func() driver.Driver { return &hookLocalDriver{hooks: hooks} })
	mount := "/" + sanitizeTestName(t.Name()) + mountSuffix
	return mount, mountLocalStorage(t, driverName, mount, true)
}

func setS3Buckets(t *testing.T, buckets [][2]string) {
	t.Helper()
	items := make([]struct {
		Name string `json:"name"`
		Path string `json:"path"`
	}, len(buckets))
	for i, b := range buckets {
		items[i].Name = b[0]
		items[i].Path = b[1]
	}
	raw, _ := json.Marshal(items)
	if err := op.SaveSettingItem(&model.SettingItem{Key: conf.S3Buckets, Value: string(raw)}); err != nil {
		t.Fatalf("save s3 buckets: %+v", err)
	}
}

func setupHookBucket(t *testing.T, driverName, bucketName string, hooks localDriverHooks) (*s3Backend, string) {
	t.Helper()
	mount, root := mountHookStorage(t, driverName, "", hooks)
	setS3Buckets(t, [][2]string{{bucketName, mount}})
	return newBackend().(*s3Backend), root
}

func doHTTP(h http.Handler, method, target, body string, headers map[string]string) *httptest.ResponseRecorder {
	var rdr io.Reader
	if body != "" {
		rdr = strings.NewReader(body)
	}
	req := httptest.NewRequest(method, target, rdr)
	if body != "" {
		req.Header.Set("Content-Length", strconv.Itoa(len(body)))
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}
