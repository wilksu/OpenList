package s3

import (
	"bytes"
	"context"
	"encoding/json"
	"encoding/xml"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/OpenListTeam/OpenList/v4/internal/conf"
	"github.com/OpenListTeam/OpenList/v4/internal/model"
	"github.com/OpenListTeam/OpenList/v4/internal/op"
	"github.com/OpenListTeam/gofakes3"
	"github.com/aws/aws-sdk-go/aws/credentials"
	v4 "github.com/aws/aws-sdk-go/aws/signer/v4"
)

func signS3V4Request(t *testing.T, method, targetURL string, body []byte, ak, sk string, extraHeaders map[string]string) *http.Request {
	t.Helper()
	var bodyReader io.ReadSeeker
	if body != nil {
		bodyReader = bytes.NewReader(body)
	}
	req, err := http.NewRequest(method, targetURL, bodyReader)
	if err != nil {
		t.Fatalf("new request: %v", err)
	}
	for k, v := range extraHeaders {
		req.Header.Set(k, v)
	}
	if ak != "" {
		signer := v4.NewSigner(credentials.NewStaticCredentials(ak, sk, ""))
		if _, err := signer.Sign(req, bodyReader, "s3", "us-east-1", time.Now().UTC()); err != nil {
			t.Fatalf("sign v4: %v", err)
		}
	}
	return req
}

func setupTwoBuckets(t *testing.T) (string, string) {
	t.Helper()
	ctx := context.Background()
	prefix := "/" + sanitizeTestName(t.Name())

	createMount := func(suffix string) (string, string) {
		dir, err := os.MkdirTemp("", "openlist-s3-auth-*")
		if err != nil {
			t.Fatalf("mkdir: %v", err)
		}
		t.Cleanup(func() { _ = os.RemoveAll(dir) })
		addition, _ := json.Marshal(struct {
			RootFolderPath string `json:"root_folder_path"`
			Thumbnail      bool   `json:"thumbnail"`
		}{RootFolderPath: dir, Thumbnail: false})
		mount := prefix + "_" + suffix
		if _, err := op.CreateStorage(ctx, model.Storage{
			Driver:    "Local",
			MountPath: mount,
			Addition:  string(addition),
		}); err != nil {
			t.Fatalf("create storage %s: %+v", mount, err)
		}
		return mount, dir
	}

	mountA, dirA := createMount("a")
	mountB, dirB := createMount("b")

	bucketsJSON, _ := json.Marshal([]struct {
		Name string `json:"name"`
		Path string `json:"path"`
	}{
		{Name: "bucket-a", Path: mountA},
		{Name: "bucket-b", Path: mountB},
	})
	if err := op.SaveSettingItem(&model.SettingItem{
		Key:   conf.S3Buckets,
		Value: string(bucketsJSON),
	}); err != nil {
		t.Fatalf("save buckets: %+v", err)
	}
	return dirA, dirB
}

func resetS3AuthSettings(t *testing.T) {
	t.Helper()
	prevConfKeys := append([]conf.S3AccessKey(nil), conf.Conf.S3.AccessKeys...)
	prevDisableRedirect := conf.Conf.S3.DisableRedirect
	conf.Conf.S3.AccessKeys = nil
	conf.Conf.S3.DisableRedirect = true

	save := func(k, v string) {
		_ = op.SaveSettingItem(&model.SettingItem{Key: k, Value: v})
	}
	save(conf.S3AccessKeys, "[]")
	save(conf.S3AccessKeyId, "")
	save(conf.S3SecretAccessKey, "")

	t.Cleanup(func() {
		conf.Conf.S3.AccessKeys = prevConfKeys
		conf.Conf.S3.DisableRedirect = prevDisableRedirect
		save(conf.S3AccessKeys, "[]")
		save(conf.S3AccessKeyId, "")
		save(conf.S3SecretAccessKey, "")
	})
}

type listBucketsXML struct {
	Buckets []struct {
		Name string `xml:"Name"`
	} `xml:"Buckets>Bucket"`
}

func parseListedBuckets(t *testing.T, body []byte) []string {
	t.Helper()
	var res listBucketsXML
	if err := xml.Unmarshal(body, &res); err != nil {
		t.Fatalf("unmarshal list buckets xml (%q): %v", string(body), err)
	}
	names := make([]string, 0, len(res.Buckets))
	for _, b := range res.Buckets {
		names = append(names, b.Name)
	}
	return names
}

func TestS3AuthMultiKeyHotReloadAndPolicies(t *testing.T) {
	resetS3AuthSettings(t)
	_, dirB := setupTwoBuckets(t)
	if err := os.WriteFile(filepath.Join(dirB, "secret.txt"), []byte("top-secret"), 0o644); err != nil {
		t.Fatal(err)
	}

	handler, err := NewServer(context.Background())
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	ts := httptest.NewServer(handler)
	defer ts.Close()

	doReq := func(req *http.Request) (*http.Response, []byte) {
		t.Helper()
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("http do: %v", err)
		}
		defer resp.Body.Close()
		b, err := io.ReadAll(resp.Body)
		if err != nil {
			t.Fatalf("read body: %v", err)
		}
		return resp, b
	}

	// 1. Open mode when no keys are configured anywhere.
	resp, body := doReq(signS3V4Request(t, http.MethodGet, ts.URL+"/", nil, "", "", nil))
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("open mode GET / status = %d, body = %s", resp.StatusCode, string(body))
	}
	if got := parseListedBuckets(t, body); len(got) != 2 {
		t.Fatalf("open mode buckets = %v, want 2", got)
	}

	// 2. Hot-reload keys from config.json, DB s3_access_keys, and legacy single key WITHOUT recreating server.
	conf.Conf.S3.AccessKeys = []conf.S3AccessKey{
		{
			Name:            "from-config",
			AccessKeyID:     "AKCONFIG0001",
			SecretAccessKey: "SKCONFIG0001SECRET",
			ReadOnly:        false,
		},
	}
	dbKeys := []conf.S3AccessKey{
		{
			Name:            "writer-a",
			AccessKeyID:     "AKWRITER0001",
			SecretAccessKey: "SKWRITER0001SECRET",
			Buckets:         []string{"bucket-a"},
			ReadOnly:        false,
		},
		{
			Name:            "reader-all",
			AccessKeyID:     "AKREADONLY01",
			SecretAccessKey: "SKREADONLY01SECRET",
			ReadOnly:        true,
		},
		{
			Name:            "disabled-key",
			AccessKeyID:     "AKDISABLED01",
			SecretAccessKey: "SKDISABLED01SECRET",
			Disabled:        true,
		},
		{
			Name:            "config-override",
			AccessKeyID:     "AKCONFIG0001",
			SecretAccessKey: "SKCONFIG0001SECRET",
			ReadOnly:        true,
		},
	}
	dbKeysJSON, _ := json.Marshal(dbKeys)
	if err := op.SaveSettingItem(&model.SettingItem{Key: conf.S3AccessKeys, Value: string(dbKeysJSON)}); err != nil {
		t.Fatal(err)
	}
	if err := op.SaveSettingItem(&model.SettingItem{Key: conf.S3AccessKeyId, Value: "AKLEGACY0001"}); err != nil {
		t.Fatal(err)
	}
	if err := op.SaveSettingItem(&model.SettingItem{Key: conf.S3SecretAccessKey, Value: "SKLEGACY0001SECRET"}); err != nil {
		t.Fatal(err)
	}

	// Unsigned request is now rejected.
	resp, _ = doReq(signS3V4Request(t, http.MethodGet, ts.URL+"/", nil, "", "", nil))
	if resp.StatusCode == http.StatusOK {
		t.Fatalf("expected unsigned request to be rejected, got 200")
	}

	// Wrong secret is rejected.
	resp, _ = doReq(signS3V4Request(t, http.MethodGet, ts.URL+"/", nil, "AKWRITER0001", "WRONGSECRET", nil))
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("wrong secret status = %d, want 403", resp.StatusCode)
	}

	// Disabled key is rejected.
	resp, _ = doReq(signS3V4Request(t, http.MethodGet, ts.URL+"/", nil, "AKDISABLED01", "SKDISABLED01SECRET", nil))
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("disabled key status = %d, want 403", resp.StatusCode)
	}

	// Writer scoped to bucket-a: ListBuckets only returns bucket-a.
	resp, body = doReq(signS3V4Request(t, http.MethodGet, ts.URL+"/", nil, "AKWRITER0001", "SKWRITER0001SECRET", nil))
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("writer ListBuckets status = %d, body = %s", resp.StatusCode, string(body))
	}
	if got := parseListedBuckets(t, body); len(got) != 1 || got[0] != "bucket-a" {
		t.Fatalf("writer ListBuckets = %v, want [bucket-a]", got)
	}

	// Writer can PUT and GET in bucket-a.
	resp, body = doReq(signS3V4Request(t, http.MethodPut, ts.URL+"/bucket-a/hello.txt", []byte("hello-a"), "AKWRITER0001", "SKWRITER0001SECRET", nil))
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("writer PUT bucket-a status = %d, body = %s", resp.StatusCode, string(body))
	}
	resp, body = doReq(signS3V4Request(t, http.MethodGet, ts.URL+"/bucket-a/hello.txt", nil, "AKWRITER0001", "SKWRITER0001SECRET", nil))
	if resp.StatusCode != http.StatusOK || string(body) != "hello-a" {
		t.Fatalf("writer GET bucket-a = (%d, %q), want (200, hello-a)", resp.StatusCode, string(body))
	}

	// Writer is blocked from reading/writing bucket-b and copying from bucket-b.
	resp, body = doReq(signS3V4Request(t, http.MethodGet, ts.URL+"/bucket-b/secret.txt", nil, "AKWRITER0001", "SKWRITER0001SECRET", nil))
	if resp.StatusCode != http.StatusForbidden || !strings.Contains(string(body), "AccessDenied") {
		t.Fatalf("writer GET bucket-b = (%d, %s), want 403 AccessDenied", resp.StatusCode, string(body))
	}
	resp, body = doReq(signS3V4Request(t, http.MethodPut, ts.URL+"/bucket-b/x.txt", []byte("x"), "AKWRITER0001", "SKWRITER0001SECRET", nil))
	if resp.StatusCode != http.StatusForbidden || !strings.Contains(string(body), "AccessDenied") {
		t.Fatalf("writer PUT bucket-b = (%d, %s), want 403 AccessDenied", resp.StatusCode, string(body))
	}
	resp, body = doReq(signS3V4Request(t, http.MethodPut, ts.URL+"/bucket-a/stolen.txt", nil, "AKWRITER0001", "SKWRITER0001SECRET", map[string]string{
		"X-Amz-Copy-Source": "/bucket-b/secret.txt",
	}))
	if resp.StatusCode != http.StatusForbidden || !strings.Contains(string(body), "AccessDenied") {
		t.Fatalf("writer cross-bucket CopyObject = (%d, %s), want 403 AccessDenied", resp.StatusCode, string(body))
	}

	// Read-only key can GET/HEAD both buckets, cannot PUT/DELETE/POST.
	resp, body = doReq(signS3V4Request(t, http.MethodGet, ts.URL+"/", nil, "AKREADONLY01", "SKREADONLY01SECRET", nil))
	if resp.StatusCode != http.StatusOK || len(parseListedBuckets(t, body)) != 2 {
		t.Fatalf("readonly ListBuckets failed: status=%d body=%s", resp.StatusCode, string(body))
	}
	resp, body = doReq(signS3V4Request(t, http.MethodGet, ts.URL+"/bucket-a/hello.txt", nil, "AKREADONLY01", "SKREADONLY01SECRET", nil))
	if resp.StatusCode != http.StatusOK || string(body) != "hello-a" {
		t.Fatalf("readonly GET = (%d, %q)", resp.StatusCode, string(body))
	}
	resp, _ = doReq(signS3V4Request(t, http.MethodHead, ts.URL+"/bucket-a/hello.txt", nil, "AKREADONLY01", "SKREADONLY01SECRET", nil))
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("readonly HEAD status = %d, want 200", resp.StatusCode)
	}
	for _, tc := range []struct {
		method string
		path   string
		body   []byte
	}{
		{http.MethodPut, "/bucket-a/ro.txt", []byte("no")},
		{http.MethodDelete, "/bucket-a/hello.txt", nil},
		{http.MethodPost, "/bucket-a/ro.txt?uploads=", nil},
	} {
		resp, body = doReq(signS3V4Request(t, tc.method, ts.URL+tc.path, tc.body, "AKREADONLY01", "SKREADONLY01SECRET", nil))
		if resp.StatusCode != http.StatusForbidden || !strings.Contains(string(body), "AccessDenied") {
			t.Fatalf("readonly %s %s = (%d, %s), want 403 AccessDenied", tc.method, tc.path, resp.StatusCode, string(body))
		}
	}

	// DB override of config.json key enforces ReadOnly: true.
	resp, body = doReq(signS3V4Request(t, http.MethodPut, ts.URL+"/bucket-a/fromcfg.txt", []byte("x"), "AKCONFIG0001", "SKCONFIG0001SECRET", nil))
	if resp.StatusCode != http.StatusForbidden || !strings.Contains(string(body), "AccessDenied") {
		t.Fatalf("db-overridden config key PUT = (%d, %s), want 403 AccessDenied", resp.StatusCode, string(body))
	}

	// Legacy global key remains fully functional.
	resp, body = doReq(signS3V4Request(t, http.MethodPut, ts.URL+"/bucket-b/legacy.txt", []byte("ok"), "AKLEGACY0001", "SKLEGACY0001SECRET", nil))
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("legacy key PUT status = %d, body = %s", resp.StatusCode, string(body))
	}

	// 3. Fail-closed when only disabled keys remain configured.
	conf.Conf.S3.AccessKeys = nil
	_ = op.SaveSettingItem(&model.SettingItem{Key: conf.S3AccessKeyId, Value: ""})
	_ = op.SaveSettingItem(&model.SettingItem{Key: conf.S3SecretAccessKey, Value: ""})
	onlyDisabledJSON, _ := json.Marshal([]conf.S3AccessKey{
		{Name: "only-disabled", AccessKeyID: "AKDISABLED01", SecretAccessKey: "SKDISABLED01SECRET", Disabled: true},
	})
	_ = op.SaveSettingItem(&model.SettingItem{Key: conf.S3AccessKeys, Value: string(onlyDisabledJSON)})

	resp, _ = doReq(signS3V4Request(t, http.MethodGet, ts.URL+"/", nil, "", "", nil))
	if resp.StatusCode == http.StatusOK {
		t.Fatalf("expected fail-closed when only disabled keys exist, got 200")
	}
}

func TestS3AuthPerKeyRateLimit(t *testing.T) {
	resetS3AuthSettings(t)
	setupTwoBuckets(t)

	keysJSON, _ := json.Marshal([]conf.S3AccessKey{
		{
			Name:            "throttled",
			AccessKeyID:     "AKLIMIT00001",
			SecretAccessKey: "SKLIMIT00001SECRET",
			RateLimit:       1, // 1 req/s, burst 1
		},
	})
	if err := op.SaveSettingItem(&model.SettingItem{Key: conf.S3AccessKeys, Value: string(keysJSON)}); err != nil {
		t.Fatal(err)
	}

	handler, err := NewServer(context.Background())
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	ts := httptest.NewServer(handler)
	defer ts.Close()

	// First request consumes the burst token and succeeds.
	resp1, err := http.DefaultClient.Do(signS3V4Request(t, http.MethodGet, ts.URL+"/", nil, "AKLIMIT00001", "SKLIMIT00001SECRET", nil))
	if err != nil {
		t.Fatal(err)
	}
	resp1.Body.Close()
	if resp1.StatusCode != http.StatusOK {
		t.Fatalf("first request status = %d, want 200", resp1.StatusCode)
	}

	// Immediate second request exceeds rate limit and returns 503 SlowDown.
	resp2, err := http.DefaultClient.Do(signS3V4Request(t, http.MethodGet, ts.URL+"/", nil, "AKLIMIT00001", "SKLIMIT00001SECRET", nil))
	if err != nil {
		t.Fatal(err)
	}
	body2, _ := io.ReadAll(resp2.Body)
	resp2.Body.Close()
	if resp2.StatusCode != http.StatusServiceUnavailable || !strings.Contains(string(body2), "SlowDown") {
		t.Fatalf("second request = (%d, %s), want 503 SlowDown", resp2.StatusCode, string(body2))
	}
}

func TestResolveBucketObjectPathPreventsTraversal(t *testing.T) {
	validCases := []struct {
		bucketPath string
		objectName string
		want       string
	}{
		{"/bucket-a", "file.txt", "/bucket-a/file.txt"},
		{"/bucket-a", "nested/dir/file.txt", "/bucket-a/nested/dir/file.txt"},
		{"/bucket-a/", "sub/..hidden.txt", "/bucket-a/sub/..hidden.txt"},
		{"/", "top.txt", "/top.txt"},
	}
	for _, tc := range validCases {
		got, err := resolveBucketObjectPath(tc.bucketPath, tc.objectName)
		if err != nil || got != tc.want {
			t.Errorf("resolveBucketObjectPath(%q, %q) = (%q, %v), want (%q, nil)", tc.bucketPath, tc.objectName, got, err, tc.want)
		}
	}

	invalidCases := []struct {
		bucketPath string
		objectName string
	}{
		{"/bucket-a", ""},
		{"/bucket-a", "."},
		{"/bucket-a", "/"},
		{"/bucket-a", "./file.txt"},
		{"/bucket-a", "dir/./file.txt"},
		{"/bucket-a", "../bucket-b/secret.txt"},
		{"/bucket-a", "a/../../bucket-b/secret.txt"},
		{"/bucket-a", `..\bucket-b\secret.txt`},
		{"/", "."},
		{"/", "/"},
		{"/", "../etc/passwd"},
	}
	for _, tc := range invalidCases {
		if got, err := resolveBucketObjectPath(tc.bucketPath, tc.objectName); err == nil {
			t.Errorf("resolveBucketObjectPath(%q, %q) = %q, expected error", tc.bucketPath, tc.objectName, got)
		}
	}

	// Verify resolveBucketPrefixPath allows root while rejecting traversal.
	if got, err := resolveBucketPrefixPath("/bucket-a", "/"); err != nil || got != "/bucket-a" {
		t.Fatalf("resolveBucketPrefixPath(/bucket-a, /) = (%q, %v), want (/bucket-a, nil)", got, err)
	}
	if _, err := resolveBucketPrefixPath("/bucket-a", "../bucket-b"); err == nil {
		t.Fatal("resolveBucketPrefixPath allowed .. traversal")
	}

	// Verify backend methods reject traversal and bucket-root keys end-to-end.
	resetS3AuthSettings(t)
	setupTwoBuckets(t)
	b := newBackend().(*s3Backend)
	ctx := context.Background()
	for _, badKey := range []string{".", "/", "../bucket-b/secret.txt"} {
		if _, err := b.HeadObject(ctx, "bucket-a", badKey); err == nil {
			t.Fatalf("HeadObject allowed bad key %q", badKey)
		}
		if _, err := b.GetObject(ctx, "bucket-a", badKey, nil); err == nil {
			t.Fatalf("GetObject allowed bad key %q", badKey)
		}
		if _, err := b.PutObject(ctx, "bucket-a", badKey, nil, strings.NewReader("x"), 1); err == nil {
			t.Fatalf("PutObject allowed bad key %q", badKey)
		}
		if _, err := b.DeleteObject(ctx, "bucket-a", badKey); err == nil {
			t.Fatalf("DeleteObject allowed bad key %q", badKey)
		}
		if _, err := b.CopyObject(ctx, "bucket-a", badKey, "bucket-a", "dst.txt", nil); err == nil {
			t.Fatalf("CopyObject allowed bad source key %q", badKey)
		}
		if _, err := b.CreateMultipartUpload(ctx, "bucket-a", badKey, nil); err == nil {
			t.Fatalf("CreateMultipartUpload allowed bad key %q", badKey)
		}
	}
}

func TestS3AuthCorruptJSONFailClosedAndDisabledLegacyNotResurrected(t *testing.T) {
	resetS3AuthSettings(t)
	setupTwoBuckets(t)

	handler, err := NewServer(context.Background())
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	ts := httptest.NewServer(handler)
	defer ts.Close()

	// Case 1: Malformed s3_access_keys JSON must fail CLOSED (not open mode).
	if err := op.SaveSettingItem(&model.SettingItem{Key: conf.S3AccessKeys, Value: "{corrupt-json"}); err != nil {
		t.Fatal(err)
	}
	resp, err := http.DefaultClient.Do(signS3V4Request(t, http.MethodGet, ts.URL+"/", nil, "", "", nil))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("expected corrupt s3_access_keys JSON to fail closed with 403, got %d", resp.StatusCode)
	}
	_ = op.SaveSettingItem(&model.SettingItem{Key: conf.S3AccessKeys, Value: "[]"})

	// Case 1b: Incomplete entries in config.json, DB s3_access_keys, or legacy keys must fail CLOSED.
	invalidSetups := []struct {
		name  string
		setup func()
		clean func()
	}{
		{
			name: "config_missing_sk",
			setup: func() {
				conf.Conf.S3.AccessKeys = []conf.S3AccessKey{{AccessKeyID: "AKONLY0001"}}
			},
			clean: func() { conf.Conf.S3.AccessKeys = nil },
		},
		{
			name: "config_empty_ak",
			setup: func() {
				conf.Conf.S3.AccessKeys = []conf.S3AccessKey{{SecretAccessKey: "SKONLY0001"}}
			},
			clean: func() { conf.Conf.S3.AccessKeys = nil },
		},
		{
			name: "config_negative_rate",
			setup: func() {
				conf.Conf.S3.AccessKeys = []conf.S3AccessKey{{AccessKeyID: "AKNEG", SecretAccessKey: "SKNEG", RateLimit: -1}}
			},
			clean: func() { conf.Conf.S3.AccessKeys = nil },
		},
		{
			name: "db_missing_sk",
			setup: func() {
				raw, _ := json.Marshal([]conf.S3AccessKey{{AccessKeyID: "AKDBONLY01"}})
				_ = op.SaveSettingItem(&model.SettingItem{Key: conf.S3AccessKeys, Value: string(raw)})
			},
			clean: func() { _ = op.SaveSettingItem(&model.SettingItem{Key: conf.S3AccessKeys, Value: "[]"}) },
		},
		{
			name: "legacy_only_ak",
			setup: func() {
				_ = op.SaveSettingItem(&model.SettingItem{Key: conf.S3AccessKeyId, Value: "AKHALF0001"})
			},
			clean: func() { _ = op.SaveSettingItem(&model.SettingItem{Key: conf.S3AccessKeyId, Value: ""}) },
		},
		{
			name: "legacy_only_sk",
			setup: func() {
				_ = op.SaveSettingItem(&model.SettingItem{Key: conf.S3SecretAccessKey, Value: "SKHALF0001"})
			},
			clean: func() { _ = op.SaveSettingItem(&model.SettingItem{Key: conf.S3SecretAccessKey, Value: ""}) },
		},
	}
	for _, tc := range invalidSetups {
		tc.setup()
		r, rerr := http.DefaultClient.Do(signS3V4Request(t, http.MethodGet, ts.URL+"/", nil, "", "", nil))
		tc.clean()
		if rerr != nil {
			t.Fatalf("%s: %v", tc.name, rerr)
		}
		r.Body.Close()
		if r.StatusCode != http.StatusForbidden {
			t.Fatalf("%s: expected 403 fail-closed, got %d", tc.name, r.StatusCode)
		}
	}

	// Case 2: Disabling a key whose AK matches legacy s3_access_key_id must NOT resurrect it.
	if err := op.SaveSettingItem(&model.SettingItem{Key: conf.S3AccessKeyId, Value: "AKLEGACY0001"}); err != nil {
		t.Fatal(err)
	}
	if err := op.SaveSettingItem(&model.SettingItem{Key: conf.S3SecretAccessKey, Value: "SKLEGACY0001SECRET"}); err != nil {
		t.Fatal(err)
	}
	disabledJSON, _ := json.Marshal([]conf.S3AccessKey{
		{Name: "revoke-legacy", AccessKeyID: "AKLEGACY0001", Disabled: true},
	})
	if err := op.SaveSettingItem(&model.SettingItem{Key: conf.S3AccessKeys, Value: string(disabledJSON)}); err != nil {
		t.Fatal(err)
	}
	resp, err = http.DefaultClient.Do(signS3V4Request(t, http.MethodGet, ts.URL+"/", nil, "AKLEGACY0001", "SKLEGACY0001SECRET", nil))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("disabled legacy key status = %d, want 403", resp.StatusCode)
	}
}

func TestS3CopyObjectMetadataDirectiveAndCanonicalMetaKeys(t *testing.T) {
	resetS3AuthSettings(t)
	setupTwoBuckets(t)
	b := newBackend().(*s3Backend)
	ctx := context.Background()

	// Verify lowercase metadata keys are canonicalized so they never duplicate Content-Type.
	if _, err := b.PutObject(ctx, "bucket-a", "src.txt", map[string]string{
		"content-type":   "text/markdown",
		"x-amz-meta-tag": "v1",
	}, strings.NewReader("hello"), 5); err != nil {
		t.Fatalf("PutObject: %v", err)
	}

	// Default COPY directive must NOT let incoming PUT Content-Type clobber source Content-Type.
	if _, err := b.CopyObject(ctx, "bucket-a", "src.txt", "bucket-a", "dst.txt", map[string]string{
		"Content-Type": "application/octet-stream",
	}); err != nil {
		t.Fatalf("CopyObject COPY: %v", err)
	}
	head, err := b.HeadObject(ctx, "bucket-a", "dst.txt")
	if err != nil {
		t.Fatalf("HeadObject dst: %v", err)
	}
	if head.Metadata["Content-Type"] != "text/markdown" {
		t.Fatalf("COPY directive Content-Type = %q, want text/markdown (meta=%#v)", head.Metadata["Content-Type"], head.Metadata)
	}
	if head.Metadata["X-Amz-Meta-Tag"] != "v1" {
		t.Fatalf("COPY directive X-Amz-Meta-Tag = %q, want v1", head.Metadata["X-Amz-Meta-Tag"])
	}
}

func TestS3MultipartUploadOwnershipIsolation(t *testing.T) {
	resetS3AuthSettings(t)
	setupTwoBuckets(t)
	b := newBackend().(*s3Backend)
	ctx := context.Background()

	uploadID, err := b.CreateMultipartUpload(ctx, "bucket-a", "target.bin", nil)
	if err != nil {
		t.Fatalf("CreateMultipartUpload: %v", err)
	}
	etag, err := b.UploadPart(ctx, "bucket-a", "target.bin", uploadID, 1, 5, strings.NewReader("hello"))
	if err != nil {
		t.Fatalf("UploadPart owner: %v", err)
	}

	// Mismatched bucket or object key must not upload, abort, or complete.
	if _, err := b.UploadPart(ctx, "bucket-b", "target.bin", uploadID, 2, 3, strings.NewReader("bad")); err != gofakes3.ErrNoSuchUpload {
		t.Fatalf("cross-bucket UploadPart err = %v, want ErrNoSuchUpload", err)
	}
	if _, _, err := b.CompleteMultipartUpload(ctx, "bucket-b", "target.bin", uploadID, &gofakes3.CompleteMultipartUploadRequest{
		Parts: []gofakes3.CompletedPart{{PartNumber: 1, ETag: etag}},
	}); err != gofakes3.ErrNoSuchUpload {
		t.Fatalf("cross-bucket CompleteMultipartUpload err = %v, want ErrNoSuchUpload", err)
	}
	if err := b.AbortMultipartUpload(ctx, "bucket-b", "target.bin", uploadID); err != nil {
		t.Fatalf("cross-bucket AbortMultipartUpload err = %v", err)
	}

	// Original upload must still be intact and completable by the rightful bucket/key.
	if _, _, err := b.CompleteMultipartUpload(ctx, "bucket-a", "target.bin", uploadID, &gofakes3.CompleteMultipartUploadRequest{
		Parts: []gofakes3.CompletedPart{{PartNumber: 1, ETag: etag}},
	}); err != nil {
		t.Fatalf("rightful CompleteMultipartUpload failed after cross-bucket abort attempt: %v", err)
	}
}

func TestS3AuthSubpathPrefixSigV4AndMalformedCopySource(t *testing.T) {
	resetS3AuthSettings(t)
	setupTwoBuckets(t)

	keysJSON, _ := json.Marshal([]conf.S3AccessKey{
		{
			Name:            "subpath-writer",
			AccessKeyID:     "AKSUBPATH001",
			SecretAccessKey: "SKSUBPATH001SECRET",
			Buckets:         []string{"bucket-a"},
		},
	})
	if err := op.SaveSettingItem(&model.SettingItem{Key: conf.S3AccessKeys, Value: string(keysJSON)}); err != nil {
		t.Fatal(err)
	}

	handler, err := NewServerWithPathPrefix(context.Background(), "/s3")
	if err != nil {
		t.Fatalf("NewServerWithPathPrefix: %v", err)
	}
	ts := httptest.NewServer(handler)
	defer ts.Close()

	doReq := func(req *http.Request) (*http.Response, []byte) {
		t.Helper()
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("http do: %v", err)
		}
		defer resp.Body.Close()
		body, _ := io.ReadAll(resp.Body)
		return resp, body
	}

	// SigV4 signed against /s3/bucket-a/sub.txt must verify cleanly before /s3 is stripped.
	resp, body := doReq(signS3V4Request(t, http.MethodPut, ts.URL+"/s3/bucket-a/sub.txt", []byte("subpath-ok"), "AKSUBPATH001", "SKSUBPATH001SECRET", nil))
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("subpath PUT status = %d, body = %s", resp.StatusCode, string(body))
	}
	resp, body = doReq(signS3V4Request(t, http.MethodGet, ts.URL+"/s3/bucket-a/sub.txt", nil, "AKSUBPATH001", "SKSUBPATH001SECRET", nil))
	if resp.StatusCode != http.StatusOK || string(body) != "subpath-ok" {
		t.Fatalf("subpath GET = (%d, %q), want (200, subpath-ok)", resp.StatusCode, string(body))
	}
	resp, body = doReq(signS3V4Request(t, http.MethodGet, ts.URL+"/s3/", nil, "AKSUBPATH001", "SKSUBPATH001SECRET", nil))
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("subpath ListBuckets status = %d, body = %s", resp.StatusCode, string(body))
	}
	if got := parseListedBuckets(t, body); len(got) != 1 || got[0] != "bucket-a" {
		t.Fatalf("subpath ListBuckets = %v, want [bucket-a]", got)
	}

	// Disallowed bucket and malformed/double-slash X-Amz-Copy-Source must be rejected with 403.
	resp, _ = doReq(signS3V4Request(t, http.MethodGet, ts.URL+"/s3/bucket-b/secret.txt", nil, "AKSUBPATH001", "SKSUBPATH001SECRET", nil))
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("subpath disallowed bucket status = %d, want 403", resp.StatusCode)
	}
	for _, badSrc := range []string{"//bucket-b/secret.txt", "noslash", "/bucket-b/"} {
		resp, body = doReq(signS3V4Request(t, http.MethodPut, ts.URL+"/s3/bucket-a/x.txt", nil, "AKSUBPATH001", "SKSUBPATH001SECRET", map[string]string{
			"X-Amz-Copy-Source": badSrc,
		}))
		if resp.StatusCode != http.StatusForbidden || !strings.Contains(string(body), "AccessDenied") {
			t.Fatalf("copy source %q = (%d, %s), want 403 AccessDenied", badSrc, resp.StatusCode, string(body))
		}
	}
}
