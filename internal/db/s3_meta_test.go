package db

import (
	"database/sql"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/OpenListTeam/OpenList/v4/internal/model"
	"github.com/glebarez/sqlite"
	"gorm.io/driver/mysql"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
	"gorm.io/gorm/migrator"
	"gorm.io/gorm/schema"
)

func setupS3MetaTestDB(t *testing.T) {
	t.Helper()
	prev := db
	d, err := gorm.Open(sqlite.Open("file::memory:"), &gorm.Config{})
	if err != nil {
		t.Fatal(err)
	}
	if err := d.AutoMigrate(&model.S3ObjectMeta{}); err != nil {
		t.Fatal(err)
	}
	db = d
	t.Cleanup(func() {
		db = prev
	})
}

func TestS3ObjectMetaMySQLIndexUsesPathHash(t *testing.T) {
	conn, err := sql.Open("mysql", "user:pass@tcp(127.0.0.1:1)/db")
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	d, err := gorm.Open(mysql.New(mysql.Config{Conn: conn, SkipInitializeWithVersion: true}), &gorm.Config{
		DisableAutomaticPing: true,
	})
	if err != nil {
		t.Fatal(err)
	}

	s, err := schema.Parse(&model.S3ObjectMeta{}, &sync.Map{}, d.NamingStrategy)
	if err != nil {
		t.Fatal(err)
	}
	if got := strings.ToLower(d.Dialector.DataTypeOf(s.LookUpField("Path"))); got != "text" {
		t.Fatalf("Path column type = %q, want text", got)
	}
	if got := strings.ToLower(d.Dialector.DataTypeOf(s.LookUpField("PathHash"))); got != "varchar(64)" {
		t.Fatalf("PathHash column type = %q, want varchar(64)", got)
	}
	idx := s.LookIndex("idx_s3_object_meta_path")
	if idx == nil || idx.Class != "UNIQUE" {
		t.Fatalf("unique index idx_s3_object_meta_path not found: %+v", idx)
	}
	stmt := &gorm.Statement{DB: d, Schema: s}
	opts := d.Migrator().(migrator.BuildIndexOptionsInterface).BuildIndexOptions(idx.Fields, stmt)
	if len(opts) != 1 || opts[0].(clause.Expr).SQL != "`path_hash`" {
		t.Fatalf("index parts = %v, want `path_hash`", opts)
	}
}

func TestS3ObjectMetaCRUDAndReplaceAll(t *testing.T) {
	setupS3MetaTestDB(t)

	longPath := "/thunder/" + strings.Repeat("dir/", 100) + "file.bin"
	rec := &model.S3ObjectMeta{
		Path:          longPath,
		ETag:          `"d41d8cd98f00b204e9800998ecf8427e"`,
		MD5:           "d41d8cd98f00b204e9800998ecf8427e",
		MetadataJSON:  `{"X-Amz-Meta-Mtime":"1700000000"}`,
		Size:          123,
		RemoteHash:    "gcid:0123456789abcdef0123456789abcdef01234567",
		RemoteModTime: time.Unix(1700000000, 0).UnixNano(),
	}
	if err := UpsertS3ObjectMeta(rec); err != nil {
		t.Fatalf("UpsertS3ObjectMeta: %v", err)
	}

	got, err := GetS3ObjectMeta(longPath)
	if err != nil {
		t.Fatalf("GetS3ObjectMeta: %v", err)
	}
	if got.ETag != rec.ETag || got.RemoteHash != rec.RemoteHash || got.Size != 123 {
		t.Fatalf("got = %+v, want ETag=%q RemoteHash=%q Size=123", got, rec.ETag, rec.RemoteHash)
	}

	// Upsert same path updates existing row rather than inserting duplicate.
	rec.ETag = `"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"`
	rec.Size = 456
	if err := UpsertS3ObjectMeta(rec); err != nil {
		t.Fatalf("UpsertS3ObjectMeta update: %v", err)
	}
	count, err := CountS3ObjectMeta()
	if err != nil || count != 1 {
		t.Fatalf("CountS3ObjectMeta = (%d, %v), want (1, nil)", count, err)
	}
	got, err = GetS3ObjectMeta(longPath)
	if err != nil || got.Size != 456 || got.ETag != rec.ETag {
		t.Fatalf("after update got = (%+v, %v)", got, err)
	}

	// Batch lookup.
	if err := UpsertS3ObjectMeta(&model.S3ObjectMeta{Path: "/thunder/a.txt", ETag: `"111"`, Size: 1}); err != nil {
		t.Fatal(err)
	}
	batch, err := GetS3ObjectMetaByPaths([]string{longPath, "/thunder/a.txt", "/thunder/missing.txt"})
	if err != nil {
		t.Fatalf("GetS3ObjectMetaByPaths: %v", err)
	}
	if len(batch) != 2 || batch["/thunder/a.txt"].ETag != `"111"` {
		t.Fatalf("batch = %+v, want 2 entries", batch)
	}

	// ListAll ordered by Path ASC.
	all, err := ListAllS3ObjectMeta()
	if err != nil || len(all) != 2 || all[0].Path != "/thunder/a.txt" {
		t.Fatalf("ListAllS3ObjectMeta = (%+v, %v)", all, err)
	}

	// Delete exact path and verify DeleteS3ObjectMetaCount.
	deleted, err := DeleteS3ObjectMetaCount("/thunder/a.txt")
	if err != nil || deleted != 1 {
		t.Fatalf("DeleteS3ObjectMetaCount existing = (%d, %v), want (1, nil)", deleted, err)
	}
	deletedAgain, err := DeleteS3ObjectMetaCount("/thunder/a.txt")
	if err != nil || deletedAgain != 0 {
		t.Fatalf("DeleteS3ObjectMetaCount missing = (%d, %v), want (0, nil)", deletedAgain, err)
	}
	if _, err := GetS3ObjectMeta("/thunder/a.txt"); err == nil {
		t.Fatal("expected deleted record to be missing")
	}

	// ReplaceAll replaces table atomically.
	restored := []model.S3ObjectMeta{
		{Path: "/b/1.txt", ETag: `"aaa"`, Size: 10},
		{Path: "/b/2.txt", ETag: `"bbb"`, Size: 20},
	}
	if err := ReplaceAllS3ObjectMeta(restored); err != nil {
		t.Fatalf("ReplaceAllS3ObjectMeta: %v", err)
	}
	all, err = ListAllS3ObjectMeta()
	if err != nil || len(all) != 2 || all[0].Path != "/b/1.txt" || all[1].Path != "/b/2.txt" {
		t.Fatalf("after ReplaceAll = (%+v, %v)", all, err)
	}

	// MergeS3ObjectMetaMissing inserts missing rows without clobbering existing ones.
	merged, err := MergeS3ObjectMetaMissing([]model.S3ObjectMeta{
		{Path: "/b/1.txt", ETag: `"stale"`, Size: 999},
		{Path: "/b/3.txt", ETag: `"ccc"`, Size: 30},
	})
	if err != nil || merged != 1 {
		t.Fatalf("MergeS3ObjectMetaMissing = (%d, %v), want (1, nil)", merged, err)
	}
	got1, err := GetS3ObjectMeta("/b/1.txt")
	if err != nil || got1.ETag != `"aaa"` || got1.Size != 10 {
		t.Fatalf("existing row was overwritten by merge: (%+v, %v)", got1, err)
	}
	got3, err := GetS3ObjectMeta("/b/3.txt")
	if err != nil || got3.ETag != `"ccc"` || got3.Size != 30 {
		t.Fatalf("missing row was not inserted by merge: (%+v, %v)", got3, err)
	}

	// Batch delete deduplicates paths and returns exact deleted row count.
	batchDeleted, err := DeleteS3ObjectMetaCount("/b/1.txt", "/b/3.txt", "/b/1.txt", "/b/missing.txt")
	if err != nil || batchDeleted != 2 {
		t.Fatalf("DeleteS3ObjectMetaCount batch = (%d, %v), want (2, nil)", batchDeleted, err)
	}
	remaining, err := ListAllS3ObjectMeta()
	if err != nil || len(remaining) != 1 || remaining[0].Path != "/b/2.txt" {
		t.Fatalf("after batch delete remaining = (%+v, %v), want only /b/2.txt", remaining, err)
	}
}
