package s3

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/OpenListTeam/OpenList/v4/drivers/local"
	"github.com/OpenListTeam/OpenList/v4/internal/conf"
	"github.com/OpenListTeam/OpenList/v4/internal/driver"
	"github.com/OpenListTeam/OpenList/v4/internal/model"
)

func TestS3RequestGuardRejectsUnsupportedOpsWithZeroSideEffects(t *testing.T) {
	ctx := context.Background()
	resetS3AuthSettings(t)

	var putCalls, removeCalls, linkCalls atomic.Int64
	hooks := localDriverHooks{
		config: func(c driver.Config) driver.Config {
			c.OnlyProxy = false
			c.NoLinkURL = false
			return c
		},
		put: func(ctx context.Context, d *local.Local, dstDir model.Obj, st model.FileStreamer, up driver.UpdateProgress) error {
			putCalls.Add(1)
			return d.Put(ctx, dstDir, st, up)
		},
		remove: func(ctx context.Context, d *local.Local, obj model.Obj) error {
			removeCalls.Add(1)
			return d.Remove(ctx, obj)
		},
		link: func(ctx context.Context, d *local.Local, file model.Obj, args model.LinkArgs) (*model.Link, error) {
			linkCalls.Add(1)
			if args.Redirect {
				return &model.Link{URL: "https://cdn.example.invalid/direct-file"}, nil
			}
			return d.Link(ctx, file, args)
		},
	}

	for _, disableRedirect := range []bool{false, true} {
		mode := "redirect_on"
		if disableRedirect {
			mode = "redirect_off"
		}
		t.Run(mode, func(t *testing.T) {
			prevDisable := conf.Conf.S3.DisableRedirect
			conf.Conf.S3.DisableRedirect = disableRedirect
			t.Cleanup(func() { conf.Conf.S3.DisableRedirect = prevDisable })

			_, root := setupHookBucket(t, "TestGuardSpyDriver", "gb", hooks)
			h, err := NewServer(ctx)
			if err != nil {
				t.Fatalf("NewServer: %v", err)
			}

			origBody := "sacred-original-file-content"
			origETag := md5Quoted(origBody)
			if rec := doHTTP(h, http.MethodPut, "/gb/file.txt", origBody, map[string]string{"X-Amz-Meta-Owner": "alice"}); rec.Code != http.StatusOK {
				t.Fatalf("seed PUT failed: %d %s", rec.Code, rec.Body.String())
			}
			putCalls.Store(0)
			removeCalls.Store(0)
			linkCalls.Store(0)

			assertOriginalIntact := func(t *testing.T, label string) {
				t.Helper()
				if got, err := os.ReadFile(filepath.Join(root, "file.txt")); err != nil || string(got) != origBody {
					t.Fatalf("[%s] disk content changed: got=(%q, %v), want %q", label, got, err, origBody)
				}
				hRec := doHTTP(h, http.MethodHead, "/gb/file.txt", "", nil)
				if hRec.Code != http.StatusOK || hRec.Header().Get("ETag") != origETag || hRec.Header().Get("X-Amz-Meta-Owner") != "alice" {
					t.Fatalf("[%s] original HEAD drifted: status=%d ETag=%q owner=%q", label, hRec.Code, hRec.Header().Get("ETag"), hRec.Header().Get("X-Amz-Meta-Owner"))
				}
			}

			cases := []struct {
				name, method, target, body string
				headers                    map[string]string
				wantStatus                 int
				wantCode                   string
			}{
				{"get_object_tagging", http.MethodGet, "/gb/file.txt?tagging", "", nil, http.StatusNotImplemented, "NotImplemented"},
				{"put_object_tagging", http.MethodPut, "/gb/file.txt?tagging", `<Tagging><TagSet><Tag><Key>k</Key><Value>v</Value></Tag></TagSet></Tagging>`, nil, http.StatusNotImplemented, "NotImplemented"},
				{"delete_object_tagging", http.MethodDelete, "/gb/file.txt?tagging", "", nil, http.StatusNotImplemented, "NotImplemented"},
				{"get_object_acl", http.MethodGet, "/gb/file.txt?acl", "", nil, http.StatusNotImplemented, "NotImplemented"},
				{"put_object_acl", http.MethodPut, "/gb/file.txt?acl", `<AccessControlPolicy/>`, nil, http.StatusNotImplemented, "NotImplemented"},
				{"get_object_attributes", http.MethodGet, "/gb/file.txt?attributes", "", nil, http.StatusNotImplemented, "NotImplemented"},
				{"get_object_part_number", http.MethodGet, "/gb/file.txt?partNumber=1", "", nil, http.StatusNotImplemented, "NotImplemented"},
				{"head_object_retention", http.MethodHead, "/gb/file.txt?retention", "", nil, http.StatusNotImplemented, ""},
				{"get_version_id", http.MethodGet, "/gb/file.txt?versionId=v1", "", nil, http.StatusNotImplemented, "NotImplemented"},
				{"head_version_id", http.MethodHead, "/gb/file.txt?versionId=v1", "", nil, http.StatusNotImplemented, ""},
				{"delete_version_id", http.MethodDelete, "/gb/file.txt?versionId=v1", "", nil, http.StatusNotImplemented, "NotImplemented"},
				{"empty_version_id", http.MethodGet, "/gb/file.txt?versionId=", "", nil, http.StatusBadRequest, "InvalidArgument"},
				{"delete_if_match", http.MethodDelete, "/gb/file.txt", "", map[string]string{"If-Match": `"wrong-etag"`}, http.StatusNotImplemented, "NotImplemented"},
				{"delete_if_unmodified", http.MethodDelete, "/gb/file.txt", "", map[string]string{"If-Unmodified-Since": "Wed, 21 Oct 2015 07:28:00 GMT"}, http.StatusNotImplemented, "NotImplemented"},
				{"delete_if_match_size", http.MethodDelete, "/gb/file.txt", "", map[string]string{"X-Amz-If-Match-Size": "999"}, http.StatusNotImplemented, "NotImplemented"},
				{"delete_multi_versioned", http.MethodPost, "/gb?delete", `<Delete><Object><Key>file.txt</Key><VersionId>v1</VersionId></Object></Delete>`, nil, http.StatusNotImplemented, "NotImplemented"},
				{"delete_multi_duplicate_version_id", http.MethodPost, "/gb?delete", `<Delete><Object><Key>file.txt</Key><VersionId>v1</VersionId><VersionId>null</VersionId></Object></Delete>`, nil, http.StatusBadRequest, "MalformedXML"},
				{"delete_multi_etag", http.MethodPost, "/gb?delete", `<Delete><Object><Key>file.txt</Key><ETag>"wrong"</ETag></Object></Delete>`, nil, http.StatusNotImplemented, "NotImplemented"},
				{"delete_multi_size", http.MethodPost, "/gb?delete", `<Delete><Object><Key>file.txt</Key><Size>123</Size></Object></Delete>`, nil, http.StatusNotImplemented, "NotImplemented"},
				{"delete_multi_malformed_xml", http.MethodPost, "/gb?delete", `<Delete><Object>`, nil, http.StatusBadRequest, "MalformedXML"},
				{"upload_part_copy", http.MethodPut, "/gb/file.txt?partNumber=1&uploadId=u123", "", map[string]string{"X-Amz-Copy-Source": "/gb/file.txt"}, http.StatusNotImplemented, "NotImplemented"},
				{"copy_source_version", http.MethodPut, "/gb/dst.txt", "", map[string]string{"X-Amz-Copy-Source": "/gb/file.txt?versionId=v1"}, http.StatusNotImplemented, "NotImplemented"},
				{"copy_source_if_match", http.MethodPut, "/gb/dst.txt", "", map[string]string{"X-Amz-Copy-Source": "/gb/file.txt", "X-Amz-Copy-Source-If-Match": `"wrong"`}, http.StatusNotImplemented, "NotImplemented"},
				{"copy_source_malformed", http.MethodPut, "/gb/dst.txt", "", map[string]string{"X-Amz-Copy-Source": "onlybucket"}, http.StatusBadRequest, "InvalidArgument"},
				{"copy_source_leading_space", http.MethodPut, "/gb/dst.txt", "", map[string]string{"X-Amz-Copy-Source": " /gb/file.txt"}, http.StatusBadRequest, "InvalidArgument"},
				{"copy_bad_directive", http.MethodPut, "/gb/dst.txt", "", map[string]string{"X-Amz-Copy-Source": "/gb/file.txt", "X-Amz-Metadata-Directive": "BOGUS"}, http.StatusBadRequest, "InvalidArgument"},
				{"list_object_versions", http.MethodGet, "/gb?versions", "", nil, http.StatusNotImplemented, "NotImplemented"},
				{"put_bucket_versioning", http.MethodPut, "/gb?versioning", `<VersioningConfiguration/>`, nil, http.StatusNotImplemented, "NotImplemented"},
				{"get_bucket_lifecycle", http.MethodGet, "/gb?lifecycle", "", nil, http.StatusNotImplemented, "NotImplemented"},
				{"post_bucket_browser_upload", http.MethodPost, "/gb", "form", nil, http.StatusNotImplemented, "NotImplemented"},
				{"create_bucket", http.MethodPut, "/gb", "", nil, http.StatusNotImplemented, "NotImplemented"},
				{"delete_bucket", http.MethodDelete, "/gb", "", nil, http.StatusNotImplemented, "NotImplemented"},
				{"get_with_if_range", http.MethodGet, "/gb/file.txt", "", map[string]string{"Range": "bytes=0-3", "If-Range": `"old"`}, http.StatusNotImplemented, "NotImplemented"},
				{"delete_with_mfa", http.MethodDelete, "/gb/file.txt", "", map[string]string{"X-Amz-Mfa": "serial 123456"}, http.StatusNotImplemented, "NotImplemented"},
				{"put_with_negative_decoded_len", http.MethodPut, "/gb/file.txt", "hello", map[string]string{"X-Amz-Decoded-Content-Length": "-1"}, http.StatusBadRequest, "InvalidArgument"},
				{"streaming_on_get_rejected", http.MethodGet, "/gb/file.txt", "", map[string]string{"X-Amz-Content-Sha256": "STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER", "X-Amz-Decoded-Content-Length": "5"}, http.StatusBadRequest, "InvalidArgument"},
				{"streaming_on_copy_rejected", http.MethodPut, "/gb/dst.txt", "", map[string]string{"X-Amz-Copy-Source": "/gb/file.txt", "X-Amz-Content-Sha256": "STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER", "X-Amz-Decoded-Content-Length": "5"}, http.StatusBadRequest, "InvalidArgument"},
				{"streaming_ecdsa_unsupported", http.MethodPut, "/gb/file.txt", "5\r\nhello\r\n0\r\n\r\n", map[string]string{"X-Amz-Content-Sha256": "STREAMING-AWS4-ECDSA-P256-SHA256-PAYLOAD", "X-Amz-Decoded-Content-Length": "5"}, http.StatusNotImplemented, "NotImplemented"},
				{"streaming_ecdsa_trailer_unsupported", http.MethodPut, "/gb/file.txt", "5\r\nhello\r\n0\r\n\r\n", map[string]string{"X-Amz-Content-Sha256": "STREAMING-AWS4-ECDSA-P256-SHA256-PAYLOAD-TRAILER", "X-Amz-Decoded-Content-Length": "5"}, http.StatusNotImplemented, "NotImplemented"},
				{"streaming_missing_decoded_len_put", http.MethodPut, "/gb/file.txt", "5\r\nhello\r\n0\r\n\r\n", map[string]string{"X-Amz-Content-Sha256": "STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER"}, http.StatusBadRequest, "InvalidArgument"},
				{"streaming_missing_decoded_len_upload_part", http.MethodPut, "/gb/file.txt?partNumber=1&uploadId=u123", "5\r\nhello\r\n0\r\n\r\n", map[string]string{"X-Amz-Content-Sha256": "STREAMING-UNSIGNED-PAYLOAD-TRAILER"}, http.StatusBadRequest, "InvalidArgument"},
				{"aws_chunked_on_get_rejected", http.MethodGet, "/gb/file.txt", "", map[string]string{"Content-Encoding": "aws-chunked", "X-Amz-Decoded-Content-Length": "5"}, http.StatusBadRequest, "InvalidArgument"},
				{"aws_chunked_missing_decoded_len", http.MethodPut, "/gb/file.txt", "5\r\nhello\r\n0\r\n\r\n", map[string]string{"Content-Encoding": "gzip, aws-chunked"}, http.StatusBadRequest, "InvalidArgument"},
				{"put_with_tagging_header", http.MethodPut, "/gb/file.txt", "overwrite", map[string]string{"X-Amz-Tagging": "a=b"}, http.StatusNotImplemented, "NotImplemented"},
				{"put_with_object_lock", http.MethodPut, "/gb/file.txt", "overwrite", map[string]string{"X-Amz-Object-Lock-Mode": "GOVERNANCE"}, http.StatusNotImplemented, "NotImplemented"},
			}

			for _, tc := range cases {
				t.Run(tc.name, func(t *testing.T) {
					putBefore, rmBefore, linkBefore := putCalls.Load(), removeCalls.Load(), linkCalls.Load()
					rec := doHTTP(h, tc.method, tc.target, tc.body, tc.headers)
					if rec.Code != tc.wantStatus {
						t.Fatalf("status = %d, want %d (body=%s)", rec.Code, tc.wantStatus, rec.Body.String())
					}
					if rec.Header().Get("Location") != "" {
						t.Fatalf("rejected request must not emit redirect Location=%q", rec.Header().Get("Location"))
					}
					if tc.method == http.MethodHead {
						if rec.Body.Len() != 0 {
							t.Fatalf("HEAD error response must have empty body, got %q", rec.Body.String())
						}
					} else if tc.wantCode != "" && !strings.Contains(rec.Body.String(), "<Code>"+tc.wantCode+"</Code>") {
						t.Fatalf("response body missing <Code>%s</Code>: %s", tc.wantCode, rec.Body.String())
					}
					if putCalls.Load() != putBefore || removeCalls.Load() != rmBefore || linkCalls.Load() != linkBefore {
						t.Fatalf("rejected request had storage side effects: put=%d->%d rm=%d->%d link=%d->%d",
							putBefore, putCalls.Load(), rmBefore, removeCalls.Load(), linkBefore, linkCalls.Load())
					}
					assertOriginalIntact(t, tc.name)
				})
			}

			if optRec := doHTTP(h, http.MethodOptions, "/gb/file.txt", "", nil); optRec.Code == http.StatusMethodNotAllowed || optRec.Code == http.StatusNotImplemented {
				t.Fatalf("OPTIONS preflight unexpectedly rejected: status=%d", optRec.Code)
			}

			for _, ifMatchVal := range []string{`"00000000000000000000000000000000"`, ""} {
				condGet := httptest.NewRequest(http.MethodGet, "/gb/file.txt", nil)
				condGet.Header["If-Match"] = []string{ifMatchVal}
				condGetRec := httptest.NewRecorder()
				h.ServeHTTP(condGetRec, condGet)
				if condGetRec.Code != http.StatusPreconditionFailed || condGetRec.Header().Get("Location") != "" {
					t.Fatalf("conditional GET If-Match=%q = (status=%d, loc=%q), want (412, empty)", ifMatchVal, condGetRec.Code, condGetRec.Header().Get("Location"))
				}
			}

			if rec := doHTTP(h, http.MethodPut, "/gb/file.txt", "overwrite-blocked", map[string]string{"If-Match": `"00000000000000000000000000000000"`}); rec.Code != http.StatusPreconditionFailed {
				t.Fatalf("conditional PUT If-Match mismatch = (%d, %s), want 412", rec.Code, rec.Body.String())
			}
			assertOriginalIntact(t, "conditional_put_412")

			if rec := doHTTP(h, http.MethodGet, "/gb?versioning&x-id=GetBucketVersioning", "", nil); rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "VersioningConfiguration") {
				t.Fatalf("GetBucketVersioning = (%d, %s), want 200", rec.Code, rec.Body.String())
			}
			if rec := doHTTP(h, http.MethodHead, "/gb/file.txt?versionId=null&x-id=HeadObject", "", nil); rec.Code != http.StatusOK || rec.Header().Get("ETag") != origETag {
				t.Fatalf("HEAD versionId=null = (%d, ETag=%q), want (200, %q)", rec.Code, rec.Header().Get("ETag"), origETag)
			}

			delBody := `<Delete xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Object><Key>file.txt</Key></Object></Delete>`
			if rec := doHTTP(h, http.MethodPost, "/gb?delete&x-id=DeleteObjects", delBody, nil); rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "<Key>file.txt</Key>") {
				t.Fatalf("valid DeleteObjects = (%d, %s), want 200", rec.Code, rec.Body.String())
			}
			if _, err := os.Stat(filepath.Join(root, "file.txt")); !os.IsNotExist(err) {
				t.Fatalf("expected valid DeleteObjects to remove file.txt, stat err=%v", err)
			}
		})
	}
}
