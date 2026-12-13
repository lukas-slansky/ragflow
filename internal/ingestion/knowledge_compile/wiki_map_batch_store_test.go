//
//  Copyright 2026 The InfiniFlow Authors. All Rights Reserved.
//
//  Licensed under the Apache License, Version 2.0 (the "License");
//  you may not use this file except in compliance with the License.
//  You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
//  Unless required by applicable law or agreed to in writing, software
//  distributed under the License is distributed on an "AS IS" BASIS,
//  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
//  See the License for the specific language governing permissions and
//  limitations under the License.

package knowledge_compile

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/glebarez/sqlite"
	"github.com/go-sql-driver/mysql"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"

	"ragflow/internal/dao"
	"ragflow/internal/entity"
	kc "ragflow/internal/ingestion/component/knowledge_compiler/common"
)

func openWikiMapBatchTestDB(t *testing.T, path string, sqlLogger logger.Interface) *gorm.DB {
	t.Helper()
	db, err := gorm.Open(sqlite.Open(path+"?_pragma=busy_timeout(5000)&_pragma=journal_mode(WAL)"),
		&gorm.Config{TranslateError: true, Logger: sqlLogger})
	if err != nil {
		t.Fatal(err)
	}
	pool, err := db.DB()
	if err != nil {
		t.Fatal(err)
	}
	pool.SetMaxOpenConns(1)
	t.Cleanup(func() { pool.Close() })
	return db
}

func wikiMapBatchFixture(t *testing.T) (string, *gorm.DB, kc.WikiMapBatch) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "metadata.db")
	db := openWikiMapBatchTestDB(t, path, logger.Discard)
	// Use the same owner models as production. The numbered migration has
	// separate tests that compare the actual migrated schema to this model.
	if err := db.AutoMigrate(&entity.Knowledgebase{}, &entity.Document{}, &entity.WikiMapBatch{}, &entity.WikiMapOwner{}); err != nil {
		t.Fatal(err)
	}
	batch := kc.WikiMapBatch{
		WikiMapBatchKey: kc.WikiMapBatchKey{
			BatchKey: strings.Repeat("a", 64), TenantID: "fixture-tenant", DatasetID: "fixture-dataset", DocumentID: "fixture-document",
		},
		SchemaVersion: "canonical-batch-v1", PackingVersion: "greedy-v1", PackingBudget: 1024, MemberCount: 1,
		TemplateFingerprint: strings.Repeat("b", 64), LLMFingerprint: strings.Repeat("c", 64),
		Payload: []byte(`{"members":["fixture-chunk"],"extract":{"claims":[]}}`),
	}
	if err := db.Create(&entity.Knowledgebase{ID: batch.DatasetID, TenantID: batch.TenantID}).Error; err != nil {
		t.Fatal(err)
	}
	if err := db.Create(&entity.Document{ID: batch.DocumentID, KbID: batch.DatasetID, ParserConfig: entity.JSONMap{}}).Error; err != nil {
		t.Fatal(err)
	}
	return path, db, batch
}

func openTestBatchStore(t *testing.T, db *gorm.DB) *wikiMapBatchStore {
	t.Helper()
	store, err := OpenWikiMapBatchStore(t.Context(), db, "fixture-tenant", "fixture-dataset", "fixture-document")
	if err != nil {
		t.Fatal(err)
	}
	return store.(*wikiMapBatchStore)
}

func TestWikiMapBatchConcurrentWinnerAndReopen(t *testing.T) {
	path, db1, batch := wikiMapBatchFixture(t)
	db2 := openWikiMapBatchTestDB(t, path, logger.Discard)
	stores := []kc.WikiMapBatchStore{openTestBatchStore(t, db1), openTestBatchStore(t, db2)}
	candidates := []kc.WikiMapBatch{batch, batch}
	candidates[1].Payload = []byte(`{"members":["fixture-chunk"],"extract":{"claims":["different execution"]}}`)
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	type result struct {
		winner  *kc.WikiMapBatch
		outcome kc.WikiMapBatchWriteOutcome
		err     error
	}
	start := make(chan struct{})
	results := make(chan result, len(stores))
	for i, store := range stores {
		if got, err := store.Get(ctx, batch.WikiMapBatchKey); err != nil || got != nil {
			t.Fatalf("expected a cold miss, got %v, %v", got, err)
		}
		go func() {
			<-start
			winner, outcome, err := store.CreateOrGet(ctx, candidates[i])
			results <- result{winner, outcome, err}
		}()
	}
	close(start)
	a, b := <-results, <-results
	if a.err != nil || b.err != nil || a.winner == nil || b.winner == nil ||
		!bytes.Equal(a.winner.Payload, b.winner.Payload) {
		t.Fatalf("writers did not converge: %+v %+v", a, b)
	}
	if a.outcome != kc.WikiMapBatchCreated {
		a, b = b, a
	}
	if a.outcome != kc.WikiMapBatchCreated || b.outcome != kc.WikiMapBatchReused {
		t.Fatalf("outcomes: %q, %q", a.outcome, b.outcome)
	}
	var count int64
	if err := db1.Model(&entity.WikiMapBatch{}).Count(&count).Error; err != nil || count != 1 {
		t.Fatalf("count = %d, err = %v", count, err)
	}
	for _, db := range []*gorm.DB{db1, db2} {
		pool, _ := db.DB()
		if err := pool.Close(); err != nil {
			t.Fatal(err)
		}
	}
	reopened := openTestBatchStore(t, openWikiMapBatchTestDB(t, path, logger.Discard))
	got, err := reopened.Get(ctx, batch.WikiMapBatchKey)
	if err != nil || got == nil || !bytes.Equal(got.Payload, a.winner.Payload) {
		t.Fatalf("reopened store did not read the winner: %v", err)
	}
}

func TestWikiMapBatchAmbiguousWrite(t *testing.T) {
	for _, tc := range []struct {
		name        string
		commitFirst bool
		recover     bool
		calls       int
		want        kc.WikiMapBatchWriteOutcome
		writeErr    error
	}{
		{"commit then lose acknowledgement", true, true, 1, kc.WikiMapBatchRecovered, io.EOF},
		{"lost MySQL connection before commit", false, true, 2, kc.WikiMapBatchCreated, mysql.ErrInvalidConn},
		{"persistent connection loss", false, false, 3, "", io.EOF},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, db, batch := wikiMapBatchFixture(t)
			store := openTestBatchStore(t, db)
			calls := 0
			got, outcome, err := store.createOrGet(t.Context(), batch, func(ctx context.Context, row *entity.WikiMapBatch) error {
				calls++
				if (tc.commitFirst && calls == 1) || (tc.recover && calls == 2) {
					if err := store.insert(ctx, row); err != nil {
						return err
					}
					if calls == 2 {
						return nil
					}
				}
				return tc.writeErr
			})
			if calls != tc.calls || outcome != tc.want {
				t.Fatalf("calls=%d, outcome=%q, err=%v", calls, outcome, err)
			}
			if tc.recover {
				if err != nil || got == nil || !bytes.Equal(got.Payload, batch.Payload) {
					t.Fatalf("reconciliation failed: %v", err)
				}
			} else if !errors.Is(err, errWikiMapBatchWrite) || got != nil {
				t.Fatalf("failed write returned a candidate: %v", err)
			}
		})
	}
}

func TestWikiMapBatchScopeAndReclamation(t *testing.T) {
	for _, tc := range []struct {
		name  string
		owner any
		id    func(kc.WikiMapBatch) string
	}{
		{"document", &entity.Document{}, func(batch kc.WikiMapBatch) string { return batch.DocumentID }},
		{"dataset", &entity.Knowledgebase{}, func(batch kc.WikiMapBatch) string { return batch.DatasetID }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path, db, batch := wikiMapBatchFixture(t)
			writerDB := openWikiMapBatchTestDB(t, path, logger.Discard)
			store := openTestBatchStore(t, writerDB)
			if _, _, err := store.CreateOrGet(t.Context(), batch); err != nil {
				t.Fatal(err)
			}
			for _, mutate := range []func(*kc.WikiMapBatch){
				func(batch *kc.WikiMapBatch) { batch.TenantID = "another-tenant" },
				func(batch *kc.WikiMapBatch) { batch.DatasetID = "another-dataset" },
				func(batch *kc.WikiMapBatch) { batch.DocumentID = "another-document" },
			} {
				wrong := batch
				mutate(&wrong)
				if got, err := store.Get(t.Context(), wrong.WikiMapBatchKey); got != nil || err != nil {
					t.Fatalf("scope mismatch did not produce a miss: %v", err)
				}
				if got, _, err := store.CreateOrGet(t.Context(), wrong); got != nil || !errors.Is(err, errWikiMapBatchOwner) {
					t.Fatalf("scope mismatch did not reject creation: %v", err)
				}
			}

			tx := db.WithContext(t.Context()).Begin()
			defer tx.Rollback()
			var ids []string
			if tc.name == "document" {
				ids = []string{batch.DocumentID}
			}
			if err := dao.ReclaimWikiMapBatches(tx, batch.TenantID, batch.DatasetID, ids); err != nil {
				t.Fatal(err)
			}
			if err := tx.Where("id = ?", tc.id(batch)).Delete(tc.owner).Error; err != nil {
				t.Fatal(err)
			}
			started := make(chan struct{})
			done := make(chan error, 1)
			go func() {
				var signal sync.Once
				_, _, err := store.createOrGet(t.Context(), batch, func(ctx context.Context, row *entity.WikiMapBatch) error {
					signal.Do(func() { close(started) })
					return store.insert(ctx, row)
				})
				done <- err
			}()
			<-started
			if err := tx.Commit().Error; err != nil {
				t.Fatal(err)
			}
			if err := <-done; !errors.Is(err, errWikiMapBatchOwner) {
				t.Fatalf("stale writer after reclamation: %v", err)
			}
			var count int64
			if err := db.Model(&entity.WikiMapBatch{}).Count(&count).Error; err != nil || count != 0 {
				t.Fatalf("reclamation left %d records: %v", count, err)
			}
		})
	}
}

func TestWikiMapBatchInsertHoldsOwnershipUntilCommit(t *testing.T) {
	for _, scope := range []string{"document", "dataset"} {
		t.Run(scope, func(t *testing.T) {
			testInsertHoldsOwnership(t, scope == "dataset")
		})
	}
}
func testInsertHoldsOwnership(t *testing.T, dataset bool) {
	path, db, batch := wikiMapBatchFixture(t)
	writer := openWikiMapBatchTestDB(t, path, logger.Discard)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	store := openTestBatchStore(t, writer)
	atInsert := make(chan struct{})
	continueInsert := make(chan struct{})
	if err := writer.Callback().Create().Before("gorm:create").Register("test:pause_batch_insert", func(tx *gorm.DB) {
		close(atInsert)
		select {
		case <-continueInsert:
		case <-tx.Statement.Context.Done():
			tx.AddError(tx.Statement.Context.Err())
		}
	}); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() {
		_, _, err := store.CreateOrGet(ctx, batch)
		done <- err
	}()
	select {
	case <-atInsert:
	case <-ctx.Done():
		t.Fatal("writer did not reach insert")
	}
	if err := db.Exec("PRAGMA busy_timeout = 0").Error; err != nil {
		t.Fatal(err)
	}
	reclaim := func(tx *gorm.DB) error {
		ids := []string{batch.DocumentID}
		if dataset {
			ids = nil
		}
		if err := dao.ReclaimWikiMapBatches(tx, batch.TenantID, batch.DatasetID, ids); err != nil {
			return err
		}
		if err := tx.Delete(&entity.Document{}, "id = ?", batch.DocumentID).Error; err != nil {
			return err
		}
		if dataset {
			return tx.Delete(&entity.Knowledgebase{}, "id = ?", batch.DatasetID).Error
		}
		return nil
	}
	err := db.Transaction(reclaim)
	close(continueInsert)
	if err == nil {
		t.Fatal("cleanup bypassed outstanding insert")
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if err := db.Transaction(reclaim); err != nil {
		t.Fatal(err)
	}
	for _, model := range []any{&entity.WikiMapOwner{}, &entity.WikiMapBatch{}} {
		var n int64
		if db.Model(model).Count(&n).Error != nil || n != 0 {
			t.Fatal("reclamation left cache rows")
		}
	}
	if got, err := store.Get(ctx, batch.WikiMapBatchKey); err != nil || got != nil {
		t.Fatalf("cache row without its owner should be invisible: %v", err)
	}
}

func TestWikiMapBatchPayloadAndIntegrity(t *testing.T) {
	_, db, batch := wikiMapBatchFixture(t)
	store := openTestBatchStore(t, db)
	for _, size := range []int{0, kc.MaxWikiMapBatchPayloadBytes + 1} {
		invalid := batch
		invalid.Payload = make([]byte, size)
		if got, _, err := store.CreateOrGet(t.Context(), invalid); got != nil || !errors.Is(err, errWikiMapBatchSize) {
			t.Fatalf("payload size %d was not rejected: %v", size, err)
		}
	}
	batch.Payload = bytes.Repeat([]byte{0xab}, kc.MaxWikiMapBatchPayloadBytes)
	if got, _, err := store.CreateOrGet(t.Context(), batch); got == nil || err != nil {
		t.Fatalf("boundary size not accepted: %v", err)
	}
	got, err := store.Get(t.Context(), batch.WikiMapBatchKey)
	if err != nil || got == nil || !bytes.Equal(got.Payload, batch.Payload) {
		t.Fatalf("boundary size did not round-trip: %v", err)
	}
	other := batch
	other.PackingBudget++
	if got, _, err := store.CreateOrGet(t.Context(), other); got != nil || !errors.Is(err, kc.ErrWikiMapBatchIntegrity) {
		t.Fatalf("winner metadata mismatch accepted: %v", err)
	}
	if err := db.Model(&entity.WikiMapBatch{}).Where("batch_key = ?", batch.BatchKey).
		Update("payload_sha256", strings.Repeat("0", 64)).Error; err != nil {
		t.Fatal(err)
	}
	if got, err := store.Get(t.Context(), batch.WikiMapBatchKey); got != nil || !errors.Is(err, kc.ErrWikiMapBatchIntegrity) {
		t.Fatalf("corrupt payload served: %v", err)
	}
	if got, _, err := store.CreateOrGet(t.Context(), batch); got != nil || !errors.Is(err, kc.ErrWikiMapBatchIntegrity) {
		t.Fatalf("corrupt winner accepted: %v", err)
	}
}

func TestWikiMapBatchCancellationAndSQLLogging(t *testing.T) {
	path, _, batch := wikiMapBatchFixture(t)
	var logged bytes.Buffer
	sqlLogger := logger.New(log.New(&logged, "", 0), logger.Config{LogLevel: logger.Info})
	db := openWikiMapBatchTestDB(t, path, sqlLogger)
	logged.Reset()
	store := openTestBatchStore(t, db)
	ctx, cancel := context.WithCancel(t.Context())
	calls := 0
	if got, _, err := store.createOrGet(ctx, batch, func(ctx context.Context, row *entity.WikiMapBatch) error {
		calls++
		err := store.insert(ctx, row)
		cancel()
		return err
	}); got != nil || !errors.Is(err, context.Canceled) || calls != 1 {
		t.Fatalf("cancelled write: got=%v err=%v calls=%d", got != nil, err, calls)
	}
	if got, err := store.Get(ctx, batch.WikiMapBatchKey); got != nil || !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled lookup returned a result: %v", err)
	}
	if got, _, err := store.CreateOrGet(ctx, batch); got != nil || !errors.Is(err, context.Canceled) {
		t.Fatalf("already-cancelled creation returned a result: %v", err)
	}
	if got, err := store.Get(t.Context(), batch.WikiMapBatchKey); got == nil || err != nil {
		t.Fatalf("committed winner lost after cancellation: %v", err)
	}
	if _, _, err := store.CreateOrGet(t.Context(), batch); err != nil {
		t.Fatal(err)
	}
	if got, _, err := store.createOrGet(t.Context(), batch, func(context.Context, *entity.WikiMapBatch) error {
		return errors.New("sensitive driver failure")
	}); got == nil || err != nil {
		t.Fatalf("expected reconciliation: %v", err)
	}
	missing := batch
	missing.BatchKey = strings.Repeat("f", 64)
	if _, _, err := store.createOrGet(t.Context(), missing, func(context.Context, *entity.WikiMapBatch) error {
		return errors.New("sensitive driver failure")
	}); err != errWikiMapBatchWrite {
		t.Fatalf("driver error was not sanitized: %v", err)
	}
	if logged.Len() != 0 {
		t.Fatal("canonical store emitted SQL diagnostics at INFO")
	}
}

func TestWikiMapBatchReclaimIsolationAndRollback(t *testing.T) {
	_, db, batch := wikiMapBatchFixture(t)
	store := openTestBatchStore(t, db)
	if _, _, err := store.CreateOrGet(t.Context(), batch); err != nil {
		t.Fatal(err)
	}
	if err := dao.ReclaimWikiMapBatches(db, batch.TenantID, batch.DatasetID, nil); err == nil {
		t.Fatal("nontransactional reclamation accepted")
	}
	if err := db.Transaction(func(tx *gorm.DB) error { return dao.ReclaimWikiMapBatches(tx, "other", batch.DatasetID, nil) }); !errors.Is(err, dao.ErrWikiMapOwner) {
		t.Fatal("tenant mismatch accepted")
	}
	rollback := errors.New("rollback")
	if err := db.Transaction(func(tx *gorm.DB) error {
		if err := dao.ReclaimWikiMapBatches(tx, batch.TenantID, batch.DatasetID, []string{batch.DocumentID}); err != nil {
			return err
		}
		return rollback
	}); !errors.Is(err, rollback) {
		t.Fatal(err)
	}
	if got, err := store.Get(t.Context(), batch.WikiMapBatchKey); err != nil || got == nil {
		t.Fatal("rollback lost generation or payload")
	}
}
