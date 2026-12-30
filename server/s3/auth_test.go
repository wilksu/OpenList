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

func doClientReq(t *testing.T, req *http.Request) (*http.Response, []byte) {
	t.Helper()
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("http do: %v", err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read body: %v", err)
	}
	return resp, body
}

func setupTwoBuckets(t *testing.T) (string, string) {
	t.Helper()
	prefix := "/" + sanitizeTestName(t.Name())
	mountA, mountB := prefix+"_a", prefix+"_b"
	dirA := mountLocalStorage(t, "Local", mountA, true)
	dirB := mountLocalStorage(t, "Local", mountB, true)
	setS3Buckets(t, [][2]string{{"bucket-a", mountA}, {"bucket-b", mountB}})
	return dirA, dirB
}

func resetS3AuthSettings(t *testing.T) {
	t.Helper()
	prevConfKeys := append([]conf.S3AccessKey(nil), conf.Conf.S3.AccessKeys...)
	prevDisableRedirect := conf.Conf.S3.DisableRedirect
	conf.Conf.S3.AccessKeys = nil
	conf.Conf.S3.DisableRedirect = true

	save := func(k, v string) { _ = op.SaveSettingItem(&model.SettingItem{Key: k, Value: v}) }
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

func saveAccessKeysSetting(t *testing.T, keys []conf.S3AccessKey) {
	t.Helper()
	raw, _ := json.Marshal(keys)
	if err := op.SaveSettingItem(&model.SettingItem{Key: conf.S3AccessKeys, Value: string(raw)}); err != nil {
		t.Fatal(err)
	}
}

func parseListedBuckets(t *testing.T, body []byte) []string {
	t.Helper()
	var res struct {
		Buckets []struct {
			Name string `xml:"Name"`
		} `xml:"Buckets>Bucket"`
	}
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

	// 1. Open mode when no keys are configured anywhere.
	resp, body := doClientReq(t, signS3V4Request(t, http.MethodGet, ts.URL+"/", nil, "", "", nil))
	if resp.StatusCode != http.StatusOK || len(parseListedBuckets(t, body)) != 2 {
		t.Fatalf("open mode GET / = (%d, %s), want 200 with 2 buckets", resp.StatusCode, string(body))
	}

	// 2. Hot-reload keys from config.json, DB s3_access_keys, and legacy single key.
	conf.Conf.S3.AccessKeys = []conf.S3AccessKey{{
		Name: "from-config", AccessKeyID: "AKCONFIG0001", SecretAccessKey: "SKCONFIG0001SECRET",
	}}
	saveAccessKeysSetting(t, []conf.S3AccessKey{
		{Name: "writer-a", AccessKeyID: "AKWRITER0001", SecretAccessKey: "SKWRITER0001SECRET", Buckets: []string{"bucket-a"}},
		{Name: "reader-all", AccessKeyID: "AKREADONLY01", SecretAccessKey: "SKREADONLY01SECRET", ReadOnly: true},
		{Name: "disabled-key", AccessKeyID: "AKDISABLED01", SecretAccessKey: "SKDISABLED01SECRET", Disabled: true},
		{Name: "config-override", AccessKeyID: "AKCONFIG0001", SecretAccessKey: "SKCONFIG0001SECRET", ReadOnly: true},
	})
	_ = op.SaveSettingItem(&model.SettingItem{Key: conf.S3AccessKeyId, Value: "AKLEGACY0001"})
	_ = op.SaveSettingItem(&model.SettingItem{Key: conf.S3SecretAccessKey, Value: "SKLEGACY0001SECRET"})

	// Unsigned, wrong secret, and disabled key are rejected.
	if r, _ := doClientReq(t, signS3V4Request(t, http.MethodGet, ts.URL+"/", nil, "", "", nil)); r.StatusCode == http.StatusOK {
		t.Fatal("expected unsigned request to be rejected, got 200")
	}
	for _, pair := range [][2]string{{"AKWRITER0001", "WRONGSECRET"}, {"AKDISABLED01", "SKDISABLED01SECRET"}} {
		if r, _ := doClientReq(t, signS3V4Request(t, http.MethodGet, ts.URL+"/", nil, pair[0], pair[1], nil)); r.StatusCode != http.StatusForbidden {
			t.Fatalf("key %s status = %d, want 403", pair[0], r.StatusCode)
		}
	}

	// Writer scoped to bucket-a: sees only bucket-a, can PUT/GET bucket-a, blocked from bucket-b.
	resp, body = doClientReq(t, signS3V4Request(t, http.MethodGet, ts.URL+"/", nil, "AKWRITER0001", "SKWRITER0001SECRET", nil))
	if got := parseListedBuckets(t, body); resp.StatusCode != http.StatusOK || len(got) != 1 || got[0] != "bucket-a" {
		t.Fatalf("writer ListBuckets = (%d, %v), want [bucket-a]", resp.StatusCode, got)
	}
	if r, b := doClientReq(t, signS3V4Request(t, http.MethodPut, ts.URL+"/bucket-a/hello.txt", []byte("hello-a"), "AKWRITER0001", "SKWRITER0001SECRET", nil)); r.StatusCode != http.StatusOK {
		t.Fatalf("writer PUT bucket-a = (%d, %s)", r.StatusCode, string(b))
	}
	if r, b := doClientReq(t, signS3V4Request(t, http.MethodGet, ts.URL+"/bucket-a/hello.txt", nil, "AKWRITER0001", "SKWRITER0001SECRET", nil)); r.StatusCode != http.StatusOK || string(b) != "hello-a" {
		t.Fatalf("writer GET bucket-a = (%d, %q)", r.StatusCode, string(b))
	}
	for _, tc := range []struct {
		method, path string
		body         []byte
		headers      map[string]string
	}{
		{http.MethodGet, "/bucket-b/secret.txt", nil, nil},
		{http.MethodPut, "/bucket-b/x.txt", []byte("x"), nil},
		{http.MethodPut, "/bucket-a/stolen.txt", nil, map[string]string{"X-Amz-Copy-Source": "/bucket-b/secret.txt"}},
	} {
		r, b := doClientReq(t, signS3V4Request(t, tc.method, ts.URL+tc.path, tc.body, "AKWRITER0001", "SKWRITER0001SECRET", tc.headers))
		if r.StatusCode != http.StatusForbidden || !strings.Contains(string(b), "AccessDenied") {
			t.Fatalf("writer %s %s = (%d, %s), want 403 AccessDenied", tc.method, tc.path, r.StatusCode, string(b))
		}
	}

	// Read-only key can List/GET/HEAD both buckets, cannot PUT/DELETE/POST.
	if r, b := doClientReq(t, signS3V4Request(t, http.MethodGet, ts.URL+"/", nil, "AKREADONLY01", "SKREADONLY01SECRET", nil)); r.StatusCode != http.StatusOK || len(parseListedBuckets(t, b)) != 2 {
		t.Fatalf("readonly ListBuckets = (%d, %s)", r.StatusCode, string(b))
	}
	if r, b := doClientReq(t, signS3V4Request(t, http.MethodGet, ts.URL+"/bucket-a/hello.txt", nil, "AKREADONLY01", "SKREADONLY01SECRET", nil)); r.StatusCode != http.StatusOK || string(b) != "hello-a" {
		t.Fatalf("readonly GET = (%d, %q)", r.StatusCode, string(b))
	}
	if r, _ := doClientReq(t, signS3V4Request(t, http.MethodHead, ts.URL+"/bucket-a/hello.txt", nil, "AKREADONLY01", "SKREADONLY01SECRET", nil)); r.StatusCode != http.StatusOK {
		t.Fatalf("readonly HEAD = %d, want 200", r.StatusCode)
	}
	for _, tc := range []struct {
		method, path string
		body         []byte
	}{
		{http.MethodPut, "/bucket-a/ro.txt", []byte("no")},
		{http.MethodDelete, "/bucket-a/hello.txt", nil},
		{http.MethodPost, "/bucket-a/ro.txt?uploads=", nil},
	} {
		r, b := doClientReq(t, signS3V4Request(t, tc.method, ts.URL+tc.path, tc.body, "AKREADONLY01", "SKREADONLY01SECRET", nil))
		if r.StatusCode != http.StatusForbidden || !strings.Contains(string(b), "AccessDenied") {
			t.Fatalf("readonly %s %s = (%d, %s), want 403 AccessDenied", tc.method, tc.path, r.StatusCode, string(b))
		}
	}

	// DB override of config.json key enforces ReadOnly; legacy global key remains functional.
	if r, b := doClientReq(t, signS3V4Request(t, http.MethodPut, ts.URL+"/bucket-a/fromcfg.txt", []byte("x"), "AKCONFIG0001", "SKCONFIG0001SECRET", nil)); r.StatusCode != http.StatusForbidden || !strings.Contains(string(b), "AccessDenied") {
		t.Fatalf("db-overridden config key PUT = (%d, %s), want 403 AccessDenied", r.StatusCode, string(b))
	}
	if r, b := doClientReq(t, signS3V4Request(t, http.MethodPut, ts.URL+"/bucket-b/legacy.txt", []byte("ok"), "AKLEGACY0001", "SKLEGACY0001SECRET", nil)); r.StatusCode != http.StatusOK {
		t.Fatalf("legacy key PUT = (%d, %s)", r.StatusCode, string(b))
	}

	// 3. Fail-closed when only disabled keys remain configured.
	conf.Conf.S3.AccessKeys = nil
	_ = op.SaveSettingItem(&model.SettingItem{Key: conf.S3AccessKeyId, Value: ""})
	_ = op.SaveSettingItem(&model.SettingItem{Key: conf.S3SecretAccessKey, Value: ""})
	saveAccessKeysSetting(t, []conf.S3AccessKey{{Name: "only-disabled", AccessKeyID: "AKDISABLED01", SecretAccessKey: "SKDISABLED01SECRET", Disabled: true}})
	if r, _ := doClientReq(t, signS3V4Request(t, http.MethodGet, ts.URL+"/", nil, "", "", nil)); r.StatusCode == http.StatusOK {
		t.Fatal("expected fail-closed when only disabled keys exist, got 200")
	}
}

func TestS3AuthPerKeyRateLimit(t *testing.T) {
	resetS3AuthSettings(t)
	setupTwoBuckets(t)
	saveAccessKeysSetting(t, []conf.S3AccessKey{{
		Name: "throttled", AccessKeyID: "AKLIMIT00001", SecretAccessKey: "SKLIMIT00001SECRET", RateLimit: 1,
	}})

	handler, err := NewServer(context.Background())
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	ts := httptest.NewServer(handler)
	defer ts.Close()

	if r, _ := doClientReq(t, signS3V4Request(t, http.MethodGet, ts.URL+"/", nil, "AKLIMIT00001", "SKLIMIT00001SECRET", nil)); r.StatusCode != http.StatusOK {
		t.Fatalf("first request status = %d, want 200", r.StatusCode)
	}
	if r, b := doClientReq(t, signS3V4Request(t, http.MethodGet, ts.URL+"/", nil, "AKLIMIT00001", "SKLIMIT00001SECRET", nil)); r.StatusCode != http.StatusServiceUnavailable || !strings.Contains(string(b), "SlowDown") {
		t.Fatalf("second request = (%d, %s), want 503 SlowDown", r.StatusCode, string(b))
	}
}

func TestResolveBucketObjectPathPreventsTraversal(t *testing.T) {
	for _, tc := range []struct{ bucketPath, objectName, want string }{
		{"/bucket-a", "file.txt", "/bucket-a/file.txt"},
		{"/bucket-a", "nested/dir/file.txt", "/bucket-a/nested/dir/file.txt"},
		{"/bucket-a/", "sub/..hidden.txt", "/bucket-a/sub/..hidden.txt"},
		{"/", "top.txt", "/top.txt"},
	} {
		if got, err := resolveBucketObjectPath(tc.bucketPath, tc.objectName); err != nil || got != tc.want {
			t.Errorf("resolveBucketObjectPath(%q, %q) = (%q, %v), want (%q, nil)", tc.bucketPath, tc.objectName, got, err, tc.want)
		}
	}
	for _, tc := range [][2]string{
		{"/bucket-a", ""}, {"/bucket-a", "."}, {"/bucket-a", "/"}, {"/bucket-a", "./file.txt"},
		{"/bucket-a", "dir/./file.txt"}, {"/bucket-a", "../bucket-b/secret.txt"},
		{"/bucket-a", "a/../../bucket-b/secret.txt"}, {"/bucket-a", `..\bucket-b\secret.txt`},
		{"/", "."}, {"/", "/"}, {"/", "../etc/passwd"},
	} {
		if got, err := resolveBucketObjectPath(tc[0], tc[1]); err == nil {
			t.Errorf("resolveBucketObjectPath(%q, %q) = %q, expected error", tc[0], tc[1], got)
		}
	}
	if got, err := resolveBucketPrefixPath("/bucket-a", "/"); err != nil || got != "/bucket-a" {
		t.Fatalf("resolveBucketPrefixPath(/bucket-a, /) = (%q, %v), want (/bucket-a, nil)", got, err)
	}
	if _, err := resolveBucketPrefixPath("/bucket-a", "../bucket-b"); err == nil {
		t.Fatal("resolveBucketPrefixPath allowed .. traversal")
	}

	resetS3AuthSettings(t)
	setupTwoBuckets(t)
	b, ctx := newBackend().(*s3Backend), context.Background()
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

	// Case 1: Malformed or incomplete credentials in any source must fail CLOSED (403).
	invalidSetups := []struct {
		name  string
		setup func()
		clean func()
	}{
		{"corrupt_db_json", func() { _ = op.SaveSettingItem(&model.SettingItem{Key: conf.S3AccessKeys, Value: "{corrupt-json"}) }, func() { _ = op.SaveSettingItem(&model.SettingItem{Key: conf.S3AccessKeys, Value: "[]"}) }},
		{"config_missing_sk", func() { conf.Conf.S3.AccessKeys = []conf.S3AccessKey{{AccessKeyID: "AKONLY0001"}} }, func() { conf.Conf.S3.AccessKeys = nil }},
		{"config_empty_ak", func() { conf.Conf.S3.AccessKeys = []conf.S3AccessKey{{SecretAccessKey: "SKONLY0001"}} }, func() { conf.Conf.S3.AccessKeys = nil }},
		{"config_negative_rate", func() {
			conf.Conf.S3.AccessKeys = []conf.S3AccessKey{{AccessKeyID: "AKNEG", SecretAccessKey: "SKNEG", RateLimit: -1}}
		}, func() { conf.Conf.S3.AccessKeys = nil }},
		{"db_missing_sk", func() { saveAccessKeysSetting(t, []conf.S3AccessKey{{AccessKeyID: "AKDBONLY01"}}) }, func() { _ = op.SaveSettingItem(&model.SettingItem{Key: conf.S3AccessKeys, Value: "[]"}) }},
		{"legacy_only_ak", func() { _ = op.SaveSettingItem(&model.SettingItem{Key: conf.S3AccessKeyId, Value: "AKHALF0001"}) }, func() { _ = op.SaveSettingItem(&model.SettingItem{Key: conf.S3AccessKeyId, Value: ""}) }},
		{"legacy_only_sk", func() { _ = op.SaveSettingItem(&model.SettingItem{Key: conf.S3SecretAccessKey, Value: "SKHALF0001"}) }, func() { _ = op.SaveSettingItem(&model.SettingItem{Key: conf.S3SecretAccessKey, Value: ""}) }},
	}
	for _, tc := range invalidSetups {
		tc.setup()
		r, _ := doClientReq(t, signS3V4Request(t, http.MethodGet, ts.URL+"/", nil, "", "", nil))
		tc.clean()
		if r.StatusCode != http.StatusForbidden {
			t.Fatalf("%s: expected 403 fail-closed, got %d", tc.name, r.StatusCode)
		}
	}

	// Case 2: Disabling a key whose AK matches legacy s3_access_key_id must NOT resurrect it.
	_ = op.SaveSettingItem(&model.SettingItem{Key: conf.S3AccessKeyId, Value: "AKLEGACY0001"})
	_ = op.SaveSettingItem(&model.SettingItem{Key: conf.S3SecretAccessKey, Value: "SKLEGACY0001SECRET"})
	saveAccessKeysSetting(t, []conf.S3AccessKey{{Name: "revoke-legacy", AccessKeyID: "AKLEGACY0001", Disabled: true}})
	if r, _ := doClientReq(t, signS3V4Request(t, http.MethodGet, ts.URL+"/", nil, "AKLEGACY0001", "SKLEGACY0001SECRET", nil)); r.StatusCode != http.StatusForbidden {
		t.Fatalf("disabled legacy key status = %d, want 403", r.StatusCode)
	}
}

func TestS3CopyObjectMetadataDirectiveAndCanonicalMetaKeys(t *testing.T) {
	resetS3AuthSettings(t)
	setupTwoBuckets(t)
	b, ctx := newBackend().(*s3Backend), context.Background()

	if _, err := b.PutObject(ctx, "bucket-a", "src.txt", map[string]string{
		"content-type": "text/markdown", "x-amz-meta-tag": "v1",
	}, strings.NewReader("hello"), 5); err != nil {
		t.Fatalf("PutObject: %v", err)
	}
	if _, err := b.CopyObject(ctx, "bucket-a", "src.txt", "bucket-a", "dst.txt", map[string]string{
		"Content-Type": "application/octet-stream",
	}); err != nil {
		t.Fatalf("CopyObject COPY: %v", err)
	}
	if head, err := b.HeadObject(ctx, "bucket-a", "dst.txt"); err != nil || head.Metadata["Content-Type"] != "text/markdown" || head.Metadata["X-Amz-Meta-Tag"] != "v1" {
		t.Fatalf("COPY directive HeadObject = (%+v, %v)", head, err)
	}
}

func TestS3MultipartUploadOwnershipIsolation(t *testing.T) {
	resetS3AuthSettings(t)
	setupTwoBuckets(t)
	b, ctx := newBackend().(*s3Backend), context.Background()

	uploadID, err := b.CreateMultipartUpload(ctx, "bucket-a", "target.bin", nil)
	if err != nil {
		t.Fatalf("CreateMultipartUpload: %v", err)
	}
	etag, err := b.UploadPart(ctx, "bucket-a", "target.bin", uploadID, 1, 5, strings.NewReader("hello"))
	if err != nil {
		t.Fatalf("UploadPart owner: %v", err)
	}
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
	if _, _, err := b.CompleteMultipartUpload(ctx, "bucket-a", "target.bin", uploadID, &gofakes3.CompleteMultipartUploadRequest{
		Parts: []gofakes3.CompletedPart{{PartNumber: 1, ETag: etag}},
	}); err != nil {
		t.Fatalf("rightful CompleteMultipartUpload failed after cross-bucket abort attempt: %v", err)
	}
}

func TestS3AuthSubpathPrefixSigV4AndMalformedCopySource(t *testing.T) {
	resetS3AuthSettings(t)
	setupTwoBuckets(t)
	saveAccessKeysSetting(t, []conf.S3AccessKey{{
		Name: "subpath-writer", AccessKeyID: "AKSUBPATH001", SecretAccessKey: "SKSUBPATH001SECRET", Buckets: []string{"bucket-a"},
	}})

	handler, err := NewServerWithPathPrefix(context.Background(), "/s3")
	if err != nil {
		t.Fatalf("NewServerWithPathPrefix: %v", err)
	}
	ts := httptest.NewServer(handler)
	defer ts.Close()

	if r, b := doClientReq(t, signS3V4Request(t, http.MethodPut, ts.URL+"/s3/bucket-a/sub.txt", []byte("subpath-ok"), "AKSUBPATH001", "SKSUBPATH001SECRET", nil)); r.StatusCode != http.StatusOK {
		t.Fatalf("subpath PUT = (%d, %s)", r.StatusCode, string(b))
	}
	if r, b := doClientReq(t, signS3V4Request(t, http.MethodGet, ts.URL+"/s3/bucket-a/sub.txt", nil, "AKSUBPATH001", "SKSUBPATH001SECRET", nil)); r.StatusCode != http.StatusOK || string(b) != "subpath-ok" {
		t.Fatalf("subpath GET = (%d, %q)", r.StatusCode, string(b))
	}
	if r, b := doClientReq(t, signS3V4Request(t, http.MethodGet, ts.URL+"/s3/", nil, "AKSUBPATH001", "SKSUBPATH001SECRET", nil)); r.StatusCode != http.StatusOK || len(parseListedBuckets(t, b)) != 1 || parseListedBuckets(t, b)[0] != "bucket-a" {
		t.Fatalf("subpath ListBuckets = (%d, %s)", r.StatusCode, string(b))
	}

	if r, _ := doClientReq(t, signS3V4Request(t, http.MethodGet, ts.URL+"/s3/bucket-b/secret.txt", nil, "AKSUBPATH001", "SKSUBPATH001SECRET", nil)); r.StatusCode != http.StatusForbidden {
		t.Fatalf("subpath disallowed bucket = %d, want 403", r.StatusCode)
	}
	headRec := httptest.NewRecorder()
	ts.Config.Handler.ServeHTTP(headRec, signS3V4Request(t, http.MethodHead, ts.URL+"/s3/bucket-b/secret.txt", nil, "AKSUBPATH001", "SKSUBPATH001SECRET", nil))
	if headRec.Code != http.StatusForbidden || headRec.Body.Len() != 0 {
		t.Fatalf("HEAD disallowed bucket = (status=%d, body=%q), want (403, empty)", headRec.Code, headRec.Body.String())
	}
	for _, badSrc := range []string{"//bucket-b/secret.txt", "noslash", "/bucket-b/"} {
		r, b := doClientReq(t, signS3V4Request(t, http.MethodPut, ts.URL+"/s3/bucket-a/x.txt", nil, "AKSUBPATH001", "SKSUBPATH001SECRET", map[string]string{"X-Amz-Copy-Source": badSrc}))
		if r.StatusCode != http.StatusForbidden || !strings.Contains(string(b), "AccessDenied") {
			t.Fatalf("copy source %q = (%d, %s), want 403 AccessDenied", badSrc, r.StatusCode, string(b))
		}
	}
}

func TestS3RateLimiterPruneAndConfigCache(t *testing.T) {
	resetS3AuthSettings(t)
	setupTwoBuckets(t)

	store := newS3RateLimiterStore()
	_ = store.allow("AK1", 10)
	_ = store.allow("AK2", 10)
	_ = store.allow("AK3", 10)
	store.prune(map[string]conf.S3AccessKey{"AK2": {AccessKeyID: "AK2"}})
	if len(store.limiters) != 1 || store.limiters["AK2"] == nil {
		t.Fatalf("expected only AK2 to remain after prune, got %#v", store.limiters)
	}

	// parseDBAccessKeys cache returns defensive copies and updates on raw change.
	saveAccessKeysSetting(t, []conf.S3AccessKey{{
		Name: "k1", AccessKeyID: "AKCACHE1", SecretAccessKey: "SKCACHE1", Buckets: []string{"bucket-a"},
	}})
	k1, state, err := resolveAccessKeys()
	if err != nil || state != s3AuthConfigured || len(k1["AKCACHE1"].Buckets) != 1 {
		t.Fatalf("resolveAccessKeys = (%+v, %v, %v)", k1, state, err)
	}
	// Mutate returned slice and ensure subsequent call still sees clean data.
	bSlice := k1["AKCACHE1"].Buckets
	bSlice[0] = "tampered"
	k2, _, err := resolveAccessKeys()
	if err != nil || k2["AKCACHE1"].Buckets[0] != "bucket-a" {
		t.Fatalf("expected defensive copy from cache, got %+v (err=%v)", k2, err)
	}

	// getAndParseBuckets cache returns defensive copies and updates on raw change.
	bkts1, err := getAndParseBuckets()
	if err != nil || len(bkts1) != 2 {
		t.Fatalf("getAndParseBuckets = (%+v, %v)", bkts1, err)
	}
	bkts1[0].Name = "tampered"
	bkts2, err := getAndParseBuckets()
	if err != nil || bkts2[0].Name != "bucket-a" {
		t.Fatalf("expected defensive copy from buckets cache, got %+v (err=%v)", bkts2, err)
	}
}
