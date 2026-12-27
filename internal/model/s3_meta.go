package model

import (
	"crypto/sha256"
	"encoding/hex"
	"time"

	"gorm.io/gorm"
)

// S3ObjectMeta stores persisted S3 object metadata (ETag, MD5, user metadata)
// along with underlying storage anchor fields (Size, RemoteHash, RemoteModTime)
// so HeadObject/GetObject/ListBucket remain consistent across restarts while
// automatically invalidating stale records if the file is modified outside S3.
//
// Path is stored as TEXT and indexed via its fixed-size SHA-256 hash so long
// paths work across SQLite, MySQL, and PostgreSQL without key-length errors.
type S3ObjectMeta struct {
	ID            uint      `json:"id,omitempty" gorm:"primaryKey"`
	Path          string    `json:"path" gorm:"type:text"`
	PathHash      string    `json:"-" gorm:"size:64;uniqueIndex:idx_s3_object_meta_path"`
	ETag          string    `json:"etag" gorm:"column:etag;size:128"`
	MD5           string    `json:"md5,omitempty" gorm:"size:64"`
	MetadataJSON  string    `json:"metadata_json,omitempty" gorm:"type:text"`
	Size          int64     `json:"size"`
	RemoteHash    string    `json:"remote_hash,omitempty" gorm:"type:text"`
	RemoteModTime int64     `json:"remote_mod_time,omitempty"`
	UpdatedAt     time.Time `json:"updated_at"`
}

func (m *S3ObjectMeta) BeforeSave(*gorm.DB) error {
	m.PathHash = HashS3ObjectPath(m.Path)
	return nil
}

// HashS3ObjectPath returns a deterministic SHA-256 hex digest of an object path.
func HashS3ObjectPath(p string) string {
	sum := sha256.Sum256([]byte(p))
	return hex.EncodeToString(sum[:])
}
