//go:build integration

package migration

import (
	"bytes"
	"context"
	"errors"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	driver "github.com/go-sql-driver/mysql"
	"gorm.io/driver/mysql"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"

	"ragflow/internal/dao"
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
				if err := db.Migrator().DropTable(&entity.WikiMapOwner{}, &entity.WikiMapBatch{}, &entity.Document{}, &entity.Knowledgebase{}, &entity.DatabaseVersion{}); err != nil {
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
			bind := func(db *gorm.DB) kc.WikiMapBatchStore {
				t.Helper()
				store, err := knowledge_compile.OpenWikiMapBatchStore(t.Context(), db, batch.TenantID, batch.DatasetID, batch.DocumentID)
				if err != nil {
					t.Fatal(err)
				}
				return store
			}
			stores := []kc.WikiMapBatchStore{bind(db), bind(open())}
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
				if err := dao.ReclaimWikiMapBatches(tx, batch.TenantID, batch.DatasetID, []string{batch.DocumentID}); err != nil {
					return err
				}
				return tx.Where("id = ?", batch.DocumentID).Delete(&entity.Document{}).Error
			}); err != nil {
				t.Fatal(err)
			}
			if _, _, err := stores[0].CreateOrGet(t.Context(), batch); err == nil {
				t.Fatal("stale writer recreated batch after owner deletion")
			}
			if tc.name == "MySQL" {
				for _, scope := range []string{"document", "dataset"} {
					for _, order := range []string{"insert_first", "delete_first"} {
						t.Run(scope+"/"+order, func(t *testing.T) {
							testMySQLWikiMapReclamation(t, open(), open(), batch, scope == "dataset", order == "insert_first")
						})
					}
				}
			}
		})
	}
}

// A real InnoDB lock timeout on the second connection proves overlap, rather
// than relying on the goroutine scheduler or an arbitrary sleep.
func testMySQLWikiMapReclamation(t *testing.T, writer, deleter *gorm.DB, batch kc.WikiMapBatch, dataset, insertFirst bool) {
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	for _, db := range []*gorm.DB{writer, deleter} {
		pool, err := db.DB()
		if err != nil {
			t.Fatal(err)
		}
		pool.SetMaxOpenConns(1)
		if db.Exec("SET SESSION innodb_lock_wait_timeout = 1").Error != nil {
			t.Fatal("could not set session lock timeout")
		}
	}
	if writer.Create(&entity.Document{ID: batch.DocumentID, KbID: batch.DatasetID, ParserConfig: entity.JSONMap{}}).Error != nil {
		t.Fatal("create test document")
	}
	store, err := knowledge_compile.OpenWikiMapBatchStore(ctx, writer, batch.TenantID, batch.DatasetID, batch.DocumentID)
	if err != nil {
		t.Fatal(err)
	}
	var ids []string
	if !dataset {
		ids = []string{batch.DocumentID}
	}
	reclaim := func(tx *gorm.DB) error {
		if err := dao.ReclaimWikiMapBatches(tx, batch.TenantID, batch.DatasetID, ids); err != nil {
			return err
		}
		if err := tx.Where("id = ?", batch.DocumentID).Delete(&entity.Document{}).Error; err != nil {
			return err
		}
		if dataset {
			return tx.Where("id = ?", batch.DatasetID).Delete(&entity.Knowledgebase{}).Error
		}
		return nil
	}
	blocked := make(chan struct{})
	var once sync.Once
	waiter := writer
	if insertFirst {
		waiter = deleter
	}
	if err := waiter.Callback().Query().After("gorm:query").Register("test:observe_lock", func(tx *gorm.DB) {
		var me *driver.MySQLError
		if tx.Statement.Table == "knowledgebase" && errors.As(tx.Error, &me) && me.Number == 1205 {
			once.Do(func() { close(blocked) })
		}
	}); err != nil {
		t.Fatal(err)
	}
	wait := func(ch <-chan struct{}) {
		t.Helper()
		select {
		case <-ch:
		case <-ctx.Done():
			t.Fatal("expected transaction overlap was not observed")
		}
	}
	insert := func() <-chan error {
		done := make(chan error, 1)
		go func() {
			_, _, err := store.CreateOrGet(ctx, batch)
			done <- err
		}()
		return done
	}
	if insertFirst {
		ready, release := make(chan struct{}), make(chan struct{})
		if err := writer.Callback().Create().Before("gorm:create").Register("test:hold_owner", func(tx *gorm.DB) {
			close(ready)
			select {
			case <-release:
			case <-ctx.Done():
				tx.AddError(ctx.Err())
			}
		}); err != nil {
			t.Fatal(err)
		}
		done := insert()
		wait(ready)
		err := deleter.WithContext(ctx).Transaction(reclaim)
		close(release)
		if err == nil {
			t.Fatal("reclamation bypassed insert lock")
		}
		wait(blocked)
		if err := <-done; err != nil {
			t.Fatal(err)
		}
		if err := deleter.WithContext(ctx).Transaction(reclaim); err != nil {
			t.Fatal(err)
		}
	} else {
		tx := deleter.WithContext(ctx).Begin()
		defer tx.Rollback()
		if err := reclaim(tx); err != nil {
			t.Fatal(err)
		}
		done := insert()
		wait(blocked)
		if err := tx.Commit().Error; err != nil {
			t.Fatal(err)
		}
		if err := <-done; !errors.Is(err, dao.ErrWikiMapOwner) {
			t.Fatalf("expected stale writer rejection, got %v", err)
		}
	}
	for _, table := range []any{&entity.WikiMapBatch{}, &entity.WikiMapOwner{}} {
		var n int64
		if err := deleter.Model(table).Count(&n).Error; err != nil || n != 0 {
			t.Fatal("cache survived reclamation")
		}
	}
	if dataset && deleter.Create(&entity.Knowledgebase{ID: batch.DatasetID, TenantID: batch.TenantID}).Error != nil {
		t.Fatal("recreate dataset")
	}
}
