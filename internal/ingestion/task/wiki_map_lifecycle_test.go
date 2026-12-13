package task

import (
	"context"
	"errors"
	"path/filepath"
	"strings"
	"testing"

	"github.com/glebarez/sqlite"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"

	"ragflow/internal/dao"
	"ragflow/internal/engine/types"
	"ragflow/internal/entity"
	kc "ragflow/internal/ingestion/component/knowledge_compiler/common"
	"ragflow/internal/ingestion/component/knowledge_compiler/wiki"
	"ragflow/internal/ingestion/pipeline"
	"ragflow/internal/migration"
)

// The document engine holds an existing historical row. The real version
// store must query it only after rollback, never in canonical mode.
type rollbackWikiEngine struct {
	wikiPageStoreEngine
	historicalReads int
}

func (e *rollbackWikiEngine) Search(ctx context.Context, req *types.SearchRequest) (*types.SearchResult, error) {
	if req.Filter["type_kwd"] == "wiki_map_extract" {
		e.historicalReads++
		return &types.SearchResult{Chunks: []map[string]any{{"id": req.Filter["id"].([]string)[0], "type_kwd": "wiki_map_extract", "content_with_weight": "{}"}}}, nil
	}
	return e.wikiPageStoreEngine.Search(ctx, req)
}

type wikiMapTestEmbedder struct{}

func (wikiMapTestEmbedder) Dimensions() int { return 2 }
func (wikiMapTestEmbedder) Encode(_ context.Context, texts []string) ([][]float32, error) {
	vectors := make([][]float32, len(texts))
	for i := range vectors {
		vectors[i] = []float32{1, 0}
	}
	return vectors, nil
}

type emptyWikiMapChat struct{ mapCalls int }

func (c *emptyWikiMapChat) Chat(_ context.Context, req kc.ChatRequest) (*kc.ChatResponse, error) {
	if strings.Contains(req.UserPrompt, "[CHUNK_ID a]") {
		c.mapCalls++
	}
	return &kc.ChatResponse{Content: "{}", FinishReason: "stop"}, nil
}

func TestWikiMapProductionAdmissionAndRollback(t *testing.T) {
	const flag = "KNOWLEDGE_COMPILER_WIKI_CANONICAL_MAP"
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "migration.db")
	open := func() *gorm.DB {
		t.Helper()
		db, err := gorm.Open(sqlite.Open(path), &gorm.Config{Logger: logger.Discard})
		if err != nil {
			t.Fatal(err)
		}
		pool, err := db.DB()
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { pool.Close() })
		return db
	}
	db := open()
	if err := migration.Migrate(ctx, db); err != nil {
		t.Fatal(err)
	}
	previous, oldDB := kcWiringDeps, dao.DB
	dao.DB = db
	t.Cleanup(func() { kcWiringDeps = previous; dao.DB = oldDB })
	task := makeTaskCtx()
	task.Doc.ParserConfig = entity.JSONMap{}
	for _, row := range []any{&task.KB, &task.Doc} {
		if err := db.Create(row).Error; err != nil {
			t.Fatal(err)
		}
	}
	eng := &rollbackWikiEngine{}
	chat := &emptyWikiMapChat{}
	resolve := func(ctx context.Context) kc.Deps {
		t.Helper()
		deps, err := kc.ResolveDeps(ctx, task.Tenant.ID, "model", "embed")
		if err != nil {
			t.Fatal(err)
		}
		deps.Chat = chat
		deps.Embed = wikiMapTestEmbedder{}
		deps.TenantID = task.Tenant.ID
		deps.DatasetID = task.KB.ID
		return deps
	}
	run := func(ctx context.Context) error {
		_, err := wiki.Run(ctx, resolve(ctx), kc.Param{TemplateID: "template"}, kc.Inputs{DocID: task.Doc.ID, LLMID: "model", Chunks: []kc.Chunk{{ID: "a", Text: "test"}}})
		return err
	}
	pin := func() context.Context { return withWikiMapRun(ctx, task.Tenant.ID, task.KB.ID, task.Doc.ID) }
	for _, value := range []string{"", "invalid", "false"} {
		t.Setenv(flag, value)
		InitKnowledgeCompilerDeps(db, eng)
		if d := resolve(pin()); d.WikiMapBatches != nil || d.WikiMapBatchErr != nil || d.WikiMapVersions == nil {
			t.Fatal("expected historical MAP by default")
		}
	}
	t.Setenv(flag, "true")
	InitKnowledgeCompilerDeps(db, eng)
	t.Setenv(flag, "false") // Held until the next process initialization.
	if err := run(ctx); err == nil {
		t.Fatal("missing admission silently fell back")
	}
	executor := mustNewPipelineExecutor(t, task, "pipeline", 1)
	pipe := func(component string) *pipeline.Pipeline {
		t.Helper()
		p, err := pipeline.NewPipelineFromDSL([]byte(`{"components":{"node":{"obj":{"component_name":"`+component+`"}}}}`), "test")
		if err != nil {
			t.Fatal(err)
		}
		return p
	}
	if executor.withCompilerRun(ctx, pipe("Parser")) != ctx {
		t.Fatal("unrelated pipeline admitted")
	}
	if err := run(executor.withCompilerRun(ctx, pipe("Compiler"))); err != nil {
		t.Fatalf("pipeline admission: %v", err)
	}
	if err := run(pin()); err != nil || chat.mapCalls != 1 {
		t.Fatalf("expected one MAP inference across two runs, got %d: %v", chat.mapCalls, err)
	}
	if eng.historicalReads != 0 {
		t.Fatal("canonical execution consulted historical versions")
	}
	// Re-open with a fresh connection and use the same startup gate as a
	// migration-aware application running the previous MAP path.
	pool, err := db.DB()
	if err != nil {
		t.Fatal(err)
	}
	if err := pool.Close(); err != nil {
		t.Fatal(err)
	}
	db = open()
	dao.DB = db
	if need, err := migration.NeedsMigration(ctx, db, false); err != nil || need {
		t.Fatal("rollback binary did not accept migrated database")
	}
	InitKnowledgeCompilerDeps(db, eng)
	if d := resolve(pin()); d.WikiMapBatches != nil || d.WikiMapBatchErr != nil || d.WikiMapVersions == nil {
		t.Fatal("functional rollback did not restore historical path")
	}
	if err := run(pin()); err != nil || eng.historicalReads != 1 || chat.mapCalls != 1 {
		t.Fatalf("rollback failed to reuse historical MAP: %v", err)
	}
	var n int64
	if db.Model(&entity.WikiMapBatch{}).Count(&n).Error != nil || n != 1 {
		t.Fatal("rollback changed canonical batches")
	}
	t.Setenv(flag, "true")
	InitKnowledgeCompilerDeps(nil, eng)
	if err := run(pin()); err == nil {
		t.Fatal("missing metadata accepted")
	}
	InitKnowledgeCompilerDeps(db, nil)
	if err := run(pin()); err == nil {
		t.Fatal("missing active store accepted")
	}
	InitKnowledgeCompilerDeps(db, eng)
	for _, table := range []any{&entity.WikiMapOwner{}, &entity.WikiMapBatch{}} {
		if err := db.Migrator().DropTable(table); err != nil {
			t.Fatal(err)
		}
		if err := run(pin()); err == nil || chat.mapCalls != 1 {
			t.Fatalf("missing canonical table did not fail before inference: %v", err)
		}
		if err := db.Migrator().CreateTable(table); err != nil {
			t.Fatal(err)
		}
		if _, owner := table.(*entity.WikiMapOwner); owner {
			if err := run(pin()); !errors.Is(err, kc.ErrWikiMapBatchIntegrity) || eng.historicalReads != 1 {
				t.Fatalf("orphaned extraction accepted: %v", err)
			}
		}
	}
}
