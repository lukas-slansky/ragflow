//go:build integration

package migration

import (
	"bytes"
	"os"
	"strings"
	"testing"
	"time"

	"gorm.io/driver/mysql"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"

	"ragflow/internal/entity"
	kc "ragflow/internal/ingestion/component/knowledge_compiler/common"
	"ragflow/internal/ingestion/knowledge_compile"
)

// Each DSN must target a dedicated empty test database. The test removes the
// tables it creates, and never uses an application database configuration.
func TestWikiMapBatchMetadataBackends(t *testing.T) {
	for _, tc := range []struct {
		name, env string
		dialector func(string) gorm.Dialector
	}{
		{"MySQL", "RAGFLOW_TEST_WIKI_MAP_MYSQL_DSN", mysql.Open},
		{"OceanBase", "RAGFLOW_TEST_WIKI_MAP_OCEANBASE_DSN", mysql.Open},
		{"Vastbase", "RAGFLOW_TEST_WIKI_MAP_VASTBASE_DSN", postgres.Open},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dsn := os.Getenv(tc.env)
			if dsn == "" {
				t.Skipf("%s is unset; a dedicated test database is required", tc.env)
			}
			open := func() *gorm.DB {
				t.Helper()
				db, err := gorm.Open(tc.dialector(dsn), &gorm.Config{TranslateError: true, Logger: logger.Discard})
				if err != nil {
					t.Fatal("could not connect to dedicated test database")
				}
				pool, err := db.DB()
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { pool.Close() })
				return db
			}
			db := open()
			tables, err := db.Migrator().GetTables()
			if err != nil || len(tables) != 0 {
				t.Fatal("a dedicated empty test database is required")
			}
			owners := []any{&entity.DatabaseVersion{}, &entity.Knowledgebase{}, &entity.Document{}}
			t.Cleanup(func() {
				if err := db.Migrator().DropTable(&entity.WikiMapBatch{}, &entity.Document{}, &entity.Knowledgebase{}, &entity.DatabaseVersion{}); err != nil {
					t.Error("failed to clean up dedicated test database")
				}
			})
			if err := db.Migrator().CreateTable(owners...); err != nil {
				t.Fatal(err)
			}
			if err := recordVersion(db, 1, "Previous version"); err != nil {
				t.Fatal(err)
			}
			if err := Migrate(t.Context(), db); err != nil {
				t.Fatal(err)
			}
			if err := addWikiMapBatchTable(t.Context(), db); err != nil {
				t.Fatal(err)
			}

			batch := kc.WikiMapBatch{
				WikiMapBatchKey: kc.WikiMapBatchKey{
					BatchKey: strings.Repeat("a", 64), TenantID: "test-tenant", DatasetID: "test-dataset", DocumentID: "test-document",
				},
				SchemaVersion: "canonical-batch-v1", PackingVersion: "greedy-v1", PackingBudget: 1024, MemberCount: 1,
				TemplateFingerprint: strings.Repeat("b", 64), LLMFingerprint: strings.Repeat("c", 64),
				Payload: bytes.Repeat([]byte{0xae}, 1<<20),
			}
			if err := db.Create(&entity.Knowledgebase{ID: batch.DatasetID, TenantID: batch.TenantID}).Error; err != nil {
				t.Fatal(err)
			}
			if err := db.Create(&entity.Document{ID: batch.DocumentID, KbID: batch.DatasetID, ParserConfig: entity.JSONMap{}}).Error; err != nil {
				t.Fatal(err)
			}
			type result struct {
				winner  *kc.WikiMapBatch
				outcome kc.WikiMapBatchWriteOutcome
				err     error
			}
			stores := []kc.WikiMapBatchStore{knowledge_compile.NewWikiMapBatchStore(db), knowledge_compile.NewWikiMapBatchStore(open())}
			start := make(chan struct{})
			results := make(chan result, len(stores))
			for i, store := range stores {
				candidate := batch
				candidate.Payload = bytes.Clone(batch.Payload)
				candidate.Payload[0] = byte(i)
				go func() {
					<-start
					winner, outcome, err := store.CreateOrGet(t.Context(), candidate)
					results <- result{winner, outcome, err}
				}()
			}
			close(start)
			var rows []result
			timer := time.NewTimer(30 * time.Second)
			defer timer.Stop()
			for range stores {
				select {
				case row := <-results:
					rows = append(rows, row)
				case <-timer.C:
					t.Fatal("writers did not settle")
				}
			}
			if rows[0].outcome != kc.WikiMapBatchCreated {
				rows[0], rows[1] = rows[1], rows[0]
			}
			if rows[0].err != nil || rows[1].err != nil || rows[0].outcome != kc.WikiMapBatchCreated ||
				rows[1].outcome != kc.WikiMapBatchReused || rows[0].winner == nil || rows[1].winner == nil ||
				!bytes.Equal(rows[0].winner.Payload, rows[1].winner.Payload) {
				t.Fatalf("canonical winner not shared, outcomes %q/%q and errors %v/%v",
					rows[0].outcome, rows[1].outcome, rows[0].err, rows[1].err)
			}
			if err := db.Transaction(func(tx *gorm.DB) error {
				if err := tx.Where("id = ?", batch.DocumentID).Delete(&entity.Document{}).Error; err != nil {
					return err
				}
				return tx.Where("batch_key = ?", batch.BatchKey).Delete(&entity.WikiMapBatch{}).Error
			}); err != nil {
				t.Fatal(err)
			}
			if _, _, err := stores[0].CreateOrGet(t.Context(), batch); err == nil {
				t.Fatal("stale writer recreated batch after owner deletion")
			}
		})
	}
}
