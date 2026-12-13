package migration

import (
	"fmt"
	"strings"
	"testing"

	"gorm.io/gorm"
	"gorm.io/gorm/logger"

	"ragflow/internal/entity"
)

func TestMigrateWikiMapBatch(t *testing.T) {
	for _, path := range []string{"fresh", "upgrade", "resume", "resume owner"} {
		t.Run(path, func(t *testing.T) {
			ctx := t.Context()
			db := openMigrationTestDB(t).Session(&gorm.Session{Logger: logger.Discard})
			table := &entity.WikiMapBatch{}
			if path != "fresh" {
				if err := withMigrationLock(ctx, db, func(locked *gorm.DB) error {
					return migrate(ctx, locked, migrateLegacy, []migrationStep{steps[1]})
				}); err != nil {
					t.Fatal(err)
				}
				if db.Migrator().HasTable(table) {
					t.Fatal("previous migration unexpectedly created the canonical table")
				}
				setting := entity.SystemSettings{Name: "migration.test_wiki_map", Value: "keep"}
				if err := db.Create(&setting).Error; err != nil {
					t.Fatal(err)
				}
			}
			if path == "resume" {
				if err := addWikiMapBatchTable(ctx, db); err != nil {
					t.Fatal(err)
				}
				// Model an interruption after table DDL but before the owner
				// index and the migration history entry were made durable.
				if err := db.Migrator().DropIndex(table, "idx_wiki_map_batch_owner"); err != nil {
					t.Fatal(err)
				}
				insertMigratedWikiMapBatch(t, db, strings.Repeat("a", 64))
			}
			if path == "resume owner" {
				if err := migrate(ctx, db, migrateLegacy, []migrationStep{steps[1], steps[2]}); err != nil {
					t.Fatal(err)
				}
				if err := addWikiMapOwnerTable(ctx, db); err != nil {
					t.Fatal(err)
				}
			}
			for range 2 {
				if err := Migrate(ctx, db); err != nil {
					t.Fatal(err)
				}
			}
			if latest, _, err := readVersion(ctx, db); err != nil || latest != 3 {
				t.Fatalf("migration version = %d, err = %v", latest, err)
			}
			if !db.Migrator().HasTable(&entity.WikiMapOwner{}) {
				t.Fatal("missing generation table")
			}
			if err := migrate(ctx, db, migrateLegacy, []migrationStep{steps[1], steps[2]}); err == nil || !strings.Contains(err.Error(), "older than database version") {
				t.Fatal("older binary accepted new schema")
			}
			if need, err := NeedsMigration(ctx, db, false); err != nil || need {
				t.Fatal("migration-aware rollback startup check failed")
			}
			if !db.Migrator().HasIndex(table, "idx_wiki_map_batch_owner") {
				t.Fatal("missing ownership index")
			}
			if path != "fresh" {
				var setting entity.SystemSettings
				if err := db.Take(&setting, "name = ?", "migration.test_wiki_map").Error; err != nil || setting.Value != "keep" {
					t.Fatalf("upgrade changed an existing row: %v", err)
				}
			}
			if path == "resume" {
				var retained entity.WikiMapBatch
				if err := db.Take(&retained, "batch_key = ?", strings.Repeat("a", 64)).Error; err != nil ||
					string(retained.Payload) != "{}" {
					t.Fatalf("retry changed an existing canonical row: %v", err)
				}
			}
			row := insertMigratedWikiMapBatch(t, db, strings.Repeat("b", 64))
			if err := db.Create(&row).Error; err == nil {
				t.Fatal("canonical batch key is not unique")
			}
		})
	}
}

func insertMigratedWikiMapBatch(t *testing.T, db *gorm.DB, key string) entity.WikiMapBatch {
	t.Helper()
	row := entity.WikiMapBatch{
		BatchKey: key, TenantID: "tenant", DatasetID: "dataset", DocumentID: "document",
		SchemaVersion: "canonical-batch-v1", PackingVersion: "greedy-v1", PackingBudget: 1024,
		TemplateFingerprint: strings.Repeat("c", 64), LLMFingerprint: strings.Repeat("d", 64),
		MemberCount: 1, Payload: []byte("{}"), PayloadSHA256: fmt.Sprintf("%064x", 0), PayloadBytes: 2,
	}
	if err := db.Create(&row).Error; err != nil {
		t.Fatal(err)
	}
	return row
}
