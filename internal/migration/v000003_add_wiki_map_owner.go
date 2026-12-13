package migration

import (
	"context"

	"gorm.io/gorm"
)

type wikiMapOwnerV000003 struct {
	TenantID   string `gorm:"primaryKey;size:32;not null"`
	DatasetID  string `gorm:"primaryKey;size:32;not null"`
	DocumentID string `gorm:"primaryKey;size:32;not null"`
	Generation string `gorm:"size:32;not null"`
}

func (wikiMapOwnerV000003) TableName() string { return "wiki_map_owner" }

func init() {
	register("Create the Wiki MAP owner generation table", addWikiMapOwnerTable)
}

func addWikiMapOwnerTable(ctx context.Context, db *gorm.DB) error {
	m := db.WithContext(ctx).Migrator()
	row := &wikiMapOwnerV000003{}
	if m.HasTable(row) {
		return nil
	}
	return m.CreateTable(row)
}
