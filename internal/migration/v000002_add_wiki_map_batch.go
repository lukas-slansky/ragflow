package migration

import (
	"context"
	"fmt"
	"time"

	"gorm.io/gorm"
)

type wikiMapBatchV000002 struct {
	BatchKey            string    `gorm:"primaryKey;size:64;not null"`
	TenantID            string    `gorm:"size:32;not null;index:idx_wiki_map_batch_owner,priority:1"`
	DatasetID           string    `gorm:"size:32;not null;index:idx_wiki_map_batch_owner,priority:2"`
	DocumentID          string    `gorm:"size:32;not null;index:idx_wiki_map_batch_owner,priority:3"`
	SchemaVersion       string    `gorm:"size:32;not null"`
	PackingVersion      string    `gorm:"size:32;not null"`
	PackingBudget       int       `gorm:"not null"`
	TemplateFingerprint string    `gorm:"size:64;not null"`
	LLMFingerprint      string    `gorm:"size:64;not null"`
	MemberCount         int       `gorm:"not null"`
	Payload             []byte    `gorm:"not null"`
	PayloadSHA256       string    `gorm:"column:payload_sha256;size:64;not null"`
	PayloadBytes        int       `gorm:"not null"`
	CreatedAt           time.Time `gorm:"not null"`
}

func (wikiMapBatchV000002) TableName() string {
	return "wiki_map_batch"
}

func init() {
	register("Create the canonical Wiki MAP batch table", addWikiMapBatchTable)
}

func addWikiMapBatchTable(ctx context.Context, db *gorm.DB) error {
	m := db.WithContext(ctx).Migrator()
	row := &wikiMapBatchV000002{}
	if !m.HasTable(row) {
		if err := m.CreateTable(row); err != nil {
			return fmt.Errorf("create Wiki MAP batch table: %w", err)
		}
	}
	// Some dialects create indexes in a separate statement. Repair an
	// interrupted migration before the runner records the completed step.
	const ownerIndex = "idx_wiki_map_batch_owner"
	if !m.HasIndex(row, ownerIndex) {
		if err := m.CreateIndex(row, ownerIndex); err != nil {
			return fmt.Errorf("create Wiki MAP batch owner index: %w", err)
		}
	}
	return nil
}
