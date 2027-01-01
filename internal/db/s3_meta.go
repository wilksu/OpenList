package db

import (
	"time"

	"github.com/OpenListTeam/OpenList/v4/internal/model"
	"github.com/pkg/errors"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

const s3MetaBatchChunkSize = 500

// GetS3ObjectMeta loads persisted S3 metadata for an exact virtual path.
func GetS3ObjectMeta(path string) (*model.S3ObjectMeta, error) {
	if db == nil {
		return nil, gorm.ErrRecordNotFound
	}
	var meta model.S3ObjectMeta
	if err := db.Where("path_hash = ?", model.HashS3ObjectPath(path)).First(&meta).Error; err != nil {
		return nil, err
	}
	if meta.Path != path {
		return nil, gorm.ErrRecordNotFound
	}
	return &meta, nil
}

// GetS3ObjectMetaByPaths batch-loads persisted S3 metadata keyed by full virtual path.
func GetS3ObjectMetaByPaths(paths []string) (map[string]*model.S3ObjectMeta, error) {
	result := make(map[string]*model.S3ObjectMeta, len(paths))
	if db == nil || len(paths) == 0 {
		return result, nil
	}

	wanted := make(map[string]struct{}, len(paths))
	hashes := make([]string, 0, len(paths))
	for _, p := range paths {
		if _, dup := wanted[p]; dup {
			continue
		}
		wanted[p] = struct{}{}
		hashes = append(hashes, model.HashS3ObjectPath(p))
	}

	for start := 0; start < len(hashes); start += s3MetaBatchChunkSize {
		end := start + s3MetaBatchChunkSize
		if end > len(hashes) {
			end = len(hashes)
		}
		var rows []model.S3ObjectMeta
		if err := db.Where("path_hash IN ?", hashes[start:end]).Find(&rows).Error; err != nil {
			return nil, errors.Wrap(err, "failed to batch query s3 object metadata")
		}
		for i := range rows {
			if _, ok := wanted[rows[i].Path]; ok {
				row := rows[i]
				result[row.Path] = &row
			}
		}
	}
	return result, nil
}

// UpsertS3ObjectMeta inserts or updates persisted S3 metadata for meta.Path.
func UpsertS3ObjectMeta(meta *model.S3ObjectMeta) error {
	if db == nil {
		return nil
	}
	if meta.UpdatedAt.IsZero() {
		meta.UpdatedAt = time.Now().UTC()
	}
	meta.PathHash = model.HashS3ObjectPath(meta.Path)
	return errors.WithStack(db.Clauses(clause.OnConflict{
		Columns: []clause.Column{{Name: "path_hash"}},
		DoUpdates: clause.AssignmentColumns([]string{
			"path",
			"etag",
			"md5",
			"metadata_json",
			"size",
			"remote_hash",
			"remote_mod_time",
			"updated_at",
		}),
	}).Create(meta).Error)
}

// DeleteS3ObjectMetaCount removes persisted S3 metadata for one or more exact
// virtual paths and returns the total number of deleted rows.
func DeleteS3ObjectMetaCount(paths ...string) (int64, error) {
	if db == nil || len(paths) == 0 {
		return 0, nil
	}
	if len(paths) == 1 {
		res := db.Where("path_hash = ? AND path = ?", model.HashS3ObjectPath(paths[0]), paths[0]).Delete(&model.S3ObjectMeta{})
		return res.RowsAffected, errors.WithStack(res.Error)
	}
	seen := make(map[string]struct{}, len(paths))
	uniqPaths := make([]string, 0, len(paths))
	uniqHashes := make([]string, 0, len(paths))
	for _, p := range paths {
		if _, dup := seen[p]; dup {
			continue
		}
		seen[p] = struct{}{}
		uniqPaths = append(uniqPaths, p)
		uniqHashes = append(uniqHashes, model.HashS3ObjectPath(p))
	}
	const deleteChunkSize = 200
	var total int64
	err := db.Transaction(func(tx *gorm.DB) error {
		for start := 0; start < len(uniqHashes); start += deleteChunkSize {
			end := min(start+deleteChunkSize, len(uniqHashes))
			res := tx.Where("path_hash IN ? AND path IN ?", uniqHashes[start:end], uniqPaths[start:end]).Delete(&model.S3ObjectMeta{})
			if res.Error != nil {
				return errors.Wrap(res.Error, "failed to batch delete s3 object metadata")
			}
			total += res.RowsAffected
		}
		return nil
	})
	return total, err
}

// DeleteS3ObjectMeta removes persisted S3 metadata for an exact path.
func DeleteS3ObjectMeta(path string) error {
	_, err := DeleteS3ObjectMetaCount(path)
	return err
}

// ListAllS3ObjectMeta returns all persisted S3 object metadata ordered by Path ASC.
func ListAllS3ObjectMeta() ([]model.S3ObjectMeta, error) {
	if db == nil {
		return nil, nil
	}
	var rows []model.S3ObjectMeta
	if err := db.Order(quoteIdent("path") + " ASC").Find(&rows).Error; err != nil {
		return nil, errors.Wrap(err, "failed to list s3 object metadata")
	}
	return rows, nil
}

// CountS3ObjectMeta returns the number of persisted S3 object metadata rows.
func CountS3ObjectMeta() (int64, error) {
	if db == nil {
		return 0, nil
	}
	var count int64
	if err := db.Model(&model.S3ObjectMeta{}).Count(&count).Error; err != nil {
		return 0, errors.Wrap(err, "failed to count s3 object metadata")
	}
	return count, nil
}

// ReplaceAllS3ObjectMeta atomically replaces all S3 object metadata rows.
func ReplaceAllS3ObjectMeta(records []model.S3ObjectMeta) error {
	if db == nil {
		return nil
	}
	return db.Transaction(func(tx *gorm.DB) error {
		if err := tx.Session(&gorm.Session{AllowGlobalUpdate: true}).Delete(&model.S3ObjectMeta{}).Error; err != nil {
			return errors.Wrap(err, "failed to clear s3 object metadata")
		}
		if len(records) == 0 {
			return nil
		}
		batch := make([]model.S3ObjectMeta, len(records))
		for i, r := range records {
			r.ID = 0
			r.PathHash = model.HashS3ObjectPath(r.Path)
			if r.UpdatedAt.IsZero() {
				r.UpdatedAt = time.Now().UTC()
			}
			batch[i] = r
		}
		if err := tx.CreateInBatches(batch, 200).Error; err != nil {
			return errors.Wrap(err, "failed to insert restored s3 object metadata")
		}
		return nil
	})
}

// MergeS3ObjectMetaMissing inserts restored S3 object metadata rows that do not
// already exist in the table (OnConflict DoNothing on path_hash), preserving
// any newer metadata written concurrently while a startup auto-restore was
// downloading the snapshot.
func MergeS3ObjectMetaMissing(records []model.S3ObjectMeta) (int, error) {
	if db == nil || len(records) == 0 {
		return 0, nil
	}
	var inserted int64
	err := db.Transaction(func(tx *gorm.DB) error {
		batch := make([]model.S3ObjectMeta, len(records))
		for i, r := range records {
			r.ID = 0
			r.PathHash = model.HashS3ObjectPath(r.Path)
			if r.UpdatedAt.IsZero() {
				r.UpdatedAt = time.Now().UTC()
			}
			batch[i] = r
		}
		res := tx.Clauses(clause.OnConflict{
			Columns:   []clause.Column{{Name: "path_hash"}},
			DoNothing: true,
		}).CreateInBatches(batch, 200)
		if res.Error != nil {
			return errors.Wrap(res.Error, "failed to merge restored s3 object metadata")
		}
		inserted = res.RowsAffected
		return nil
	})
	if err != nil {
		return 0, err
	}
	return int(inserted), nil
}
