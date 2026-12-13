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

package wiki

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/glebarez/sqlite"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"

	appcommon "ragflow/internal/common"
	"ragflow/internal/dao"
	"ragflow/internal/entity"
	"ragflow/internal/ingestion/component/knowledge_compiler/common"
	"ragflow/internal/ingestion/knowledge_compile"
)

func openCanonicalMapDB(t *testing.T, path string) *gorm.DB {
	t.Helper()
	db, err := gorm.Open(sqlite.Open(path+"?_pragma=busy_timeout(5000)&_pragma=journal_mode(WAL)"),
		&gorm.Config{TranslateError: true, Logger: logger.Discard})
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

func openCanonicalStore(t *testing.T, db *gorm.DB) common.WikiMapBatchStore {
	t.Helper()
	store, err := knowledge_compile.OpenWikiMapBatchStore(t.Context(), db, "tenant-1", "kb-1", "doc-1")
	if err != nil {
		t.Fatal(err)
	}
	return store
}

func canonicalMapExecutionFixture(t *testing.T) (*wikiPipeline, *gorm.DB, string) {
	t.Helper()
	// With the fixture budget, each nonempty input is its own batch.
	t.Setenv(wikiMapBatchTokensEnv, "1")
	path := filepath.Join(t.TempDir(), "metadata.db")
	db := openCanonicalMapDB(t, path)
	if err := db.AutoMigrate(&entity.Knowledgebase{}, &entity.Document{}, &entity.WikiMapBatch{}, &entity.WikiMapOwner{}); err != nil {
		t.Fatal(err)
	}
	if err := db.Create(&entity.Knowledgebase{ID: "kb-1", TenantID: "tenant-1"}).Error; err != nil {
		t.Fatal(err)
	}
	if err := db.Create(&entity.Document{ID: "doc-1", KbID: "kb-1", ParserConfig: entity.JSONMap{}}).Error; err != nil {
		t.Fatal(err)
	}
	p := &wikiPipeline{
		ctx: t.Context(), tenantID: "tenant-1", datasetID: "kb-1", docID: "doc-1", llmID: "model",
		inputs: common.Inputs{DocID: "doc-1", LLMID: "model", Chunks: []common.Chunk{
			{ID: "a", Text: "private-alpha source text"}, {ID: "b", Text: "private-beta source text"},
		}},
		param: common.Param{TemplateID: "template"},
		deps:  common.Deps{TenantID: "tenant-1", DatasetID: "kb-1", WikiMapBatches: openCanonicalStore(t, db)},
	}
	return p, db, path
}

func countCanonicalMapRows(t *testing.T, db *gorm.DB) int64 {
	t.Helper()
	var count int64
	if err := db.Model(&entity.WikiMapBatch{}).Count(&count).Error; err != nil {
		t.Fatal(err)
	}
	return count
}

func mapClaimResponse(statement, source string) *common.ChatResponse {
	return &common.ChatResponse{Content: fmt.Sprintf(`{"claims":[{"statement":%q,"source_chunk_id":%q}]}`, statement, source), FinishReason: "stop"}
}

func mapRequestChunk(req common.ChatRequest) string {
	switch {
	case strings.Contains(req.UserPrompt, "[CHUNK_ID a]"):
		return "a"
	case strings.Contains(req.UserPrompt, "[CHUNK_ID b]"):
		return "b"
	default:
		return "chunk-1"
	}
}

func mapClaimStatements(extracts []wikiExtract) []string {
	var statements []string
	for _, extract := range extracts {
		for _, claim := range extract.Claims {
			statements = append(statements, claim.Statement)
		}
	}
	return statements
}

func collectCanonicalMapDiagnostics(t *testing.T) *observer.ObservedLogs {
	t.Helper()
	core, logs := observer.New(zap.DebugLevel)
	previous := appcommon.Logger
	if previous == nil {
		appcommon.InitLogger("info", appcommon.FileOutput{}, "")
	}
	appcommon.Logger = zap.New(core)
	t.Cleanup(func() { appcommon.Logger = previous })
	return logs
}

func canonicalMapStages(logs *observer.ObservedLogs) []string {
	var stages []string
	for _, event := range logs.FilterMessage("wiki: canonical MAP batch").All() {
		stages = append(stages, event.ContextMap()["stage"].(string))
	}
	return stages
}

func TestCanonicalMapExecutionColdAndWarm(t *testing.T) {
	serialProgressBatches(t)
	logs := collectCanonicalMapDiagnostics(t)
	p, db, path := canonicalMapExecutionFixture(t)
	var calls []string
	p.deps.Chat = chatFunc(func(_ context.Context, req common.ChatRequest) (*common.ChatResponse, error) {
		id := mapRequestChunk(req)
		calls = append(calls, id)
		return mapClaimResponse("private-extract-"+id, id), nil
	})
	if err := p.runMap(); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(calls, []string{"a", "b"}) || countCanonicalMapRows(t, db) != 2 {
		t.Fatalf("unexpected cold calls %v", calls)
	}
	if !slices.Equal(canonicalMapStages(logs), []string{"extraction_completed", "persistence_completed", "extraction_completed", "persistence_completed"}) {
		t.Fatalf("incorrect cold diagnostics: %v", canonicalMapStages(logs))
	}
	batchEvents := map[any]map[string]any{}
	for _, event := range logs.FilterMessage("wiki: MAP batch finished").All() {
		fields := event.ContextMap()
		batchEvents[fields["batch_id"]] = fields
	}
	attempts := logs.FilterMessage("knowledge_compiler: JSON attempt finished").All()
	if len(attempts) != 2 || len(batchEvents) != 2 {
		t.Fatalf("expected two correlated batches and chat attempts, got %d and %d", len(batchEvents), len(attempts))
	}
	for _, event := range attempts {
		if batchEvents[event.ContextMap()["batch_id"]] == nil {
			t.Fatal("JSON attempt does not reference its scheduled batch")
		}
	}
	for _, event := range logs.FilterMessage("wiki: canonical MAP batch").All() {
		fields := event.ContextMap()
		finished := batchEvents[fields["batch_id"]]
		if finished == nil || fields["map_run_id"] != finished["map_run_id"] || fields["batch_index"] != finished["batch_index"] {
			t.Fatal("canonical event lacks batch correlation")
		}
		for key := range fields {
			switch key {
			case "map_run_id", "batch_id", "batch_index", "stage", "outcome":
			default:
				t.Fatalf("unexpected diagnostic field %q", key)
			}
		}
	}

	warm := *p
	warm.mapExtracts = nil
	warm.deps.WikiMapBatches = openCanonicalStore(t, openCanonicalMapDB(t, path))
	logs.TakeAll()
	if err := warm.runMap(); err != nil {
		t.Fatal(err)
	}
	if len(calls) != 2 || !reflect.DeepEqual(p.mapExtracts, warm.mapExtracts) || !reflect.DeepEqual(p.nextActiveState, warm.nextActiveState) ||
		!slices.Equal(canonicalMapStages(logs), []string{"cache_hit", "cache_hit"}) {
		t.Fatalf("warm execution changed results or repeated inference: %v", calls)
	}
}

type canonicalMapStoreHook struct {
	common.WikiMapBatchStore
	create func(context.Context, common.WikiMapBatch) (*common.WikiMapBatch, common.WikiMapBatchWriteOutcome, error)
}

func (s canonicalMapStoreHook) CreateOrGet(ctx context.Context, batch common.WikiMapBatch) (*common.WikiMapBatch, common.WikiMapBatchWriteOutcome, error) {
	return s.create(ctx, batch)
}

func TestCanonicalMapExecutionResumeAfterFailure(t *testing.T) {
	serialProgressBatches(t)
	inferenceError := errors.New("fixture provider rejected request with status 400")
	for _, reason := range []string{"inference", "validation", "length", "storage"} {
		t.Run(reason, func(t *testing.T) {
			logs := collectCanonicalMapDiagnostics(t)
			p, db, _ := canonicalMapExecutionFixture(t)
			active := &claimGuidanceCacheStore{activeStates: make(map[string][]byte)}
			p.deps.WikiMapVersions = active
			fingerprint, err := p.wikiMapTemplateFingerprint()
			if err != nil {
				t.Fatal(err)
			}
			if err := p.loadPreviousMapState(fingerprint, wikiMapHash(p.llmID)); err != nil {
				t.Fatal(err)
			}
			key := p.activeStateKey
			previous := []byte(`{"chunks":{},"plan":[{"slug":"previous-page"}]}`)
			active.activeStates[key] = bytes.Clone(previous)
			baseStore := p.deps.WikiMapBatches
			var calls []string
			p.deps.Chat = chatFunc(func(_ context.Context, req common.ChatRequest) (*common.ChatResponse, error) {
				id := mapRequestChunk(req)
				calls = append(calls, id)
				if id == "b" {
					switch reason {
					case "inference":
						return nil, inferenceError
					case "validation":
						return mapClaimResponse("invalid attribution", "outside-batch"), nil
					case "length":
						return &common.ChatResponse{Content: `{"claims":[]}`, FinishReason: "length"}, nil
					}
				}
				return mapClaimResponse(id, id), nil
			})
			if reason == "storage" {
				writes := 0
				p.deps.WikiMapBatches = canonicalMapStoreHook{WikiMapBatchStore: baseStore, create: func(ctx context.Context, batch common.WikiMapBatch) (*common.WikiMapBatch, common.WikiMapBatchWriteOutcome, error) {
					writes++
					if writes == 2 {
						return nil, "", errors.New("private SQL error and payload")
					}
					return baseStore.CreateOrGet(ctx, batch)
				}}
			}

			out, err := Run(p.ctx, p.deps, p.param, p.inputs)
			var lengthErr *common.OutputLengthError
			switch reason {
			case "inference":
				if !errors.Is(err, inferenceError) {
					t.Fatalf("provider rejection lost: %v", err)
				}
			case "validation":
				if !errors.Is(err, errCanonicalWikiMapSource) {
					t.Fatalf("validation rejection lost: %v", err)
				}
			case "length":
				if !errors.As(err, &lengthErr) {
					t.Fatalf("length rejection lost: %v", err)
				}
			case "storage":
				if !errors.Is(err, errCanonicalMapPersist) || strings.Contains(fmt.Sprint(logs.All()), "private SQL") {
					t.Fatalf("storage error escaped sanitization: %v", err)
				}
				if !slices.Equal(canonicalMapStages(logs), []string{"extraction_completed", "persistence_completed", "extraction_completed", "persistence_failed"}) {
					t.Fatal("failed persistence was reported as durable")
				}
			}
			if err == nil || len(out.Products) != 0 || len(out.WikiActiveStates) != 0 || len(out.RemovedPageSlugs) != 0 ||
				len(active.activeStates) != 1 || !bytes.Equal(active.activeStates[key], previous) ||
				!slices.Equal(calls, []string{"a", "b"}) || countCanonicalMapRows(t, db) != 1 {
				t.Fatalf("partial run reached publication, lost a batch, or retried: %v, calls %v", err, calls)
			}

			p.deps.WikiMapBatches = baseStore
			p.deps.Chat = chatFunc(func(_ context.Context, req common.ChatRequest) (*common.ChatResponse, error) {
				id := mapRequestChunk(req)
				calls = append(calls, id)
				return mapClaimResponse(id, id), nil
			})
			if err := p.runMap(); err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(calls, []string{"a", "b", "b"}) || countCanonicalMapRows(t, db) != 2 ||
				p.activeStateKey != key || !slices.Equal(mapClaimStatements(p.mapExtracts), []string{"a", "b"}) {
				t.Fatalf("resumed run repeated committed work or changed lineage: %v", calls)
			}
		})
	}
}

func TestCanonicalMapExecutionCancellation(t *testing.T) {
	serialProgressBatches(t)
	for _, afterCommit := range []bool{false, true} {
		t.Run(fmt.Sprintf("after_commit_%t", afterCommit), func(t *testing.T) {
			p, db, _ := canonicalMapExecutionFixture(t)
			p.inputs.Chunks = p.inputs.Chunks[:1]
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			p.ctx = ctx
			store := p.deps.WikiMapBatches
			writes := 0
			p.deps.WikiMapBatches = canonicalMapStoreHook{WikiMapBatchStore: store, create: func(ctx context.Context, batch common.WikiMapBatch) (*common.WikiMapBatch, common.WikiMapBatchWriteOutcome, error) {
				writes++
				winner, outcome, err := store.CreateOrGet(ctx, batch)
				cancel()
				return winner, outcome, err
			}}
			calls := 0
			p.deps.Chat = chatFunc(func(context.Context, common.ChatRequest) (*common.ChatResponse, error) {
				calls++
				if !afterCommit {
					cancel()
				}
				return mapClaimResponse("a", "a"), nil
			})
			wantWrites := 0
			if afterCommit {
				wantWrites = 1
			}
			if err := p.runMap(); !errors.Is(err, context.Canceled) || writes != wantWrites ||
				countCanonicalMapRows(t, db) != int64(wantWrites) || len(p.mapExtracts) != 0 || p.nextActiveState.Chunks != nil {
				t.Fatalf("incorrect cancellation boundary, writes=%d, error=%v", writes, err)
			}
			p.ctx = t.Context()
			p.deps.WikiMapBatches = store
			p.deps.Chat = chatFunc(func(context.Context, common.ChatRequest) (*common.ChatResponse, error) {
				calls++
				return mapClaimResponse("a", "a"), nil
			})
			if err := p.runMap(); err != nil || calls != 2-wantWrites || countCanonicalMapRows(t, db) != 1 {
				t.Fatalf("cancelled run recovered incorrectly, calls=%d, error=%v", calls, err)
			}
		})
	}
}

func TestCanonicalMapExecutionConcurrentWinner(t *testing.T) {
	serialProgressBatches(t)
	logs := collectCanonicalMapDiagnostics(t)
	first, db, path := canonicalMapExecutionFixture(t)
	first.inputs.Chunks = first.inputs.Chunks[:1]
	second := *first
	second.deps.WikiMapBatches = openCanonicalStore(t, openCanonicalMapDB(t, path))
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	first.ctx, second.ctx = ctx, ctx
	loserMissed := make(chan struct{})
	winnerCommitted := make(chan struct{})
	first.deps.Chat = chatFunc(func(ctx context.Context, _ common.ChatRequest) (*common.ChatResponse, error) {
		select {
		case <-loserMissed:
			return mapClaimResponse("winning claim", "a"), nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	})
	second.deps.Chat = chatFunc(func(ctx context.Context, _ common.ChatRequest) (*common.ChatResponse, error) {
		close(loserMissed)
		select {
		case <-winnerCommitted:
			return mapClaimResponse("losing claim", "a"), nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	})
	done := make(chan error, 1)
	go func() { done <- second.runMap() }()
	err := first.runMap()
	close(winnerCommitted)
	secondErr := <-done
	if err != nil || secondErr != nil || countCanonicalMapRows(t, db) != 1 {
		t.Fatalf("canonical writer outcomes: first=%v, second=%v", err, secondErr)
	}
	if !slices.Equal(mapClaimStatements(second.mapExtracts), []string{"winning claim"}) ||
		!reflect.DeepEqual(first.nextActiveState, second.nextActiveState) ||
		!slices.Contains(canonicalMapStages(logs), "concurrent_winner_reused") {
		t.Fatal("losing writer did not derive projections from the durable winner")
	}
}

func TestCanonicalMapExecutionOrdersResultsAfterWorkerCompletion(t *testing.T) {
	p, _, _ := canonicalMapExecutionFixture(t)
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	p.ctx = ctx
	prior := batchSubmitter
	t.Cleanup(func() { SetBatchSubmitter(prior) })
	secondFinished := make(chan struct{})
	SetBatchSubmitter(func(_ context.Context, jobs []func() error) error {
		if len(jobs) != 2 {
			return errors.New("expected two MAP batches")
		}
		firstDone := make(chan error, 1)
		go func() { firstDone <- jobs[0]() }()
		secondErr := jobs[1]()
		close(secondFinished)
		return errors.Join(<-firstDone, secondErr)
	})
	p.deps.Chat = chatFunc(func(ctx context.Context, req common.ChatRequest) (*common.ChatResponse, error) {
		id := mapRequestChunk(req)
		if id == "a" {
			select {
			case <-secondFinished:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
		return mapClaimResponse(id, id), nil
	})
	if err := p.runMap(); err != nil || !slices.Equal(mapClaimStatements(p.mapExtracts), []string{"a", "b"}) ||
		p.nextActiveState.Chunks["a"].Position != 0 || p.nextActiveState.Chunks["b"].Position != 1 {
		t.Fatalf("completion order leaked into MAP projections: %v", err)
	}
}

func TestCanonicalMapExecutionAmbiguousAcknowledgement(t *testing.T) {
	serialProgressBatches(t)
	logs := collectCanonicalMapDiagnostics(t)
	p, db, _ := canonicalMapExecutionFixture(t)
	p.inputs.Chunks = p.inputs.Chunks[:1]
	store := p.deps.WikiMapBatches
	p.deps.WikiMapBatches = canonicalMapStoreHook{WikiMapBatchStore: store, create: func(ctx context.Context, candidate common.WikiMapBatch) (*common.WikiMapBatch, common.WikiMapBatchWriteOutcome, error) {
		_, _, err := store.CreateOrGet(ctx, candidate)
		if err != nil {
			return nil, "", err
		}
		// The storage contract reconciles a lost commit response by reading
		// durable state. The storage suite exercises its retry loop separately.
		winner, err := store.Get(ctx, candidate.WikiMapBatchKey)
		return winner, common.WikiMapBatchRecovered, err
	}}
	calls := 0
	p.deps.Chat = chatFunc(func(context.Context, common.ChatRequest) (*common.ChatResponse, error) {
		calls++
		return mapClaimResponse("recovered", "a"), nil
	})
	if err := p.runMap(); err != nil || calls != 1 || countCanonicalMapRows(t, db) != 1 ||
		!slices.Equal(mapClaimStatements(p.mapExtracts), []string{"recovered"}) ||
		!slices.Equal(canonicalMapStages(logs), []string{"extraction_completed", "ambiguous_persistence_recovered"}) {
		t.Fatalf("ambiguous acknowledgement repeated inference or lost the winner: %v, calls=%d", err, calls)
	}
}

func TestCanonicalMapExecutionFailsClosedOnCorruption(t *testing.T) {
	serialProgressBatches(t)
	for _, validChecksum := range []bool{false, true} {
		t.Run(fmt.Sprintf("valid_checksum_%t", validChecksum), func(t *testing.T) {
			logs := collectCanonicalMapDiagnostics(t)
			p, db, _ := canonicalMapExecutionFixture(t)
			p.inputs.Chunks = p.inputs.Chunks[:1]
			calls := 0
			p.deps.Chat = chatFunc(func(context.Context, common.ChatRequest) (*common.ChatResponse, error) {
				calls++
				return mapClaimResponse("fact", "a"), nil
			})
			if err := p.runMap(); err != nil {
				t.Fatal(err)
			}
			logs.TakeAll()
			// A mismatched manifest can have valid storage integrity metadata.
			var row entity.WikiMapBatch
			if err := db.Take(&row).Error; err != nil {
				t.Fatal(err)
			}
			payload := bytes.Replace(row.Payload, []byte(`"chunk_id":"a"`), []byte(`"chunk_id":"z"`), 1)
			fields := map[string]any{"payload": payload}
			if validChecksum {
				fields["payload_sha256"] = wikiMapHash(string(payload))
			}
			if err := db.Model(&entity.WikiMapBatch{}).Where("batch_key = ?", row.BatchKey).Updates(fields).Error; err != nil {
				t.Fatal(err)
			}
			p.mapExtracts = nil
			p.nextActiveState = wikiMapActiveSnapshot{}
			if err := p.runMap(); !errors.Is(err, common.ErrWikiMapBatchIntegrity) || calls != 1 ||
				len(p.mapExtracts) != 0 || p.nextActiveState.Chunks != nil || countCanonicalMapRows(t, db) != 1 ||
				!slices.Equal(canonicalMapStages(logs), []string{"integrity_validation_failed"}) {
				t.Fatalf("corruption triggered inference or partial output: %v", err)
			}
		})
	}
}

func TestCanonicalMapExecutionActivationAndLegacyIsolation(t *testing.T) {
	serialProgressBatches(t)
	p, db, _ := canonicalMapExecutionFixture(t)
	canonical := p.deps.WikiMapBatches
	p.deps.WikiMapBatches = nil
	legacy := &claimGuidanceCacheStore{activeStates: make(map[string][]byte)}
	p.deps.WikiMapVersions = legacy
	all := slices.Clone(p.inputs.Chunks)
	p.inputs.Chunks = all[:1]
	p.deps.Chat = chatFunc(func(context.Context, common.ChatRequest) (*common.ChatResponse, error) {
		return mapClaimResponse("legacy", "a"), nil
	})
	if err := p.runMap(); err != nil || countCanonicalMapRows(t, db) != 0 || len(legacy.payloads) != 1 ||
		!slices.Equal(mapClaimStatements(p.mapExtracts), []string{"legacy"}) {
		t.Fatalf("disabled canonical execution did not preserve WCR-03 behavior: %v", err)
	}
	snapshot, err := json.Marshal(p.nextActiveState)
	if err != nil {
		t.Fatal(err)
	}
	key := p.activeStateKey
	legacy.activeStates[key] = snapshot

	p.deps.WikiMapBatches = canonical
	p.mapExtracts = nil
	p.inputs.Chunks = append(all, common.Chunk{Text: "private ID-less source"})
	var calls []string
	p.deps.Chat = chatFunc(func(_ context.Context, req common.ChatRequest) (*common.ChatResponse, error) {
		id := mapRequestChunk(req)
		calls = append(calls, id)
		return mapClaimResponse(id, id), nil
	})
	if err := p.runMap(); err != nil || len(legacy.payloads) != 1 || countCanonicalMapRows(t, db) != 2 ||
		!slices.Equal(calls, []string{"a", "b", "chunk-1"}) ||
		!slices.Equal(mapClaimStatements(p.mapExtracts), calls) || len(p.nextActiveState.Chunks) != 2 ||
		p.activeStateKey != key || !p.mapChanged || !bytes.Equal(legacy.activeStates[key], snapshot) {
		t.Fatalf("canonical MAP reused historical extraction, persisted an ID-less result, or changed lineage: %v, calls=%v", err, calls)
	}
	p.mapExtracts = nil
	calls = nil
	if err := p.runMap(); err != nil || !slices.Equal(calls, []string{"chunk-1"}) ||
		!slices.Equal(mapClaimStatements(p.mapExtracts), []string{"a", "b", "chunk-1"}) {
		t.Fatalf("mixed warm execution had unexpected cache misses: %v, calls=%v", err, calls)
	}
	// Functional rollback still finds the original immutable version, and
	// re-enabling canonical execution still finds the committed batches.
	p.inputs.Chunks = all[:1]
	p.deps.WikiMapBatches = nil
	p.mapExtracts = nil
	calls = nil
	if err := p.runMap(); err != nil || len(calls) != 0 || !slices.Equal(mapClaimStatements(p.mapExtracts), []string{"legacy"}) || p.activeStateKey != key || countCanonicalMapRows(t, db) != 2 {
		t.Fatalf("rollback lost historical state: %v", err)
	}
	p.deps.WikiMapBatches = openCanonicalStore(t, db)
	p.inputs.Chunks = all
	p.inputs.Chunks[1].Text = "changed source"
	if err := p.runMap(); err != nil || !slices.Equal(calls, []string{"b"}) || countCanonicalMapRows(t, db) != 3 {
		t.Fatalf("content edit failed to reuse intact batch: %v, calls=%v", err, calls)
	}
	t.Setenv(wikiMapBatchTokensEnv, "2")
	if err := p.runMap(); err != nil || len(calls) != 3 {
		t.Fatalf("budget change failed: %v, calls=%v", err, calls)
	}
	t.Setenv(wikiMapBatchTokensEnv, "1")
	if err := p.runMap(); err != nil || len(calls) != 3 {
		t.Fatalf("budget rollback missed intact batches: %v, calls=%v", err, calls)
	}
}

func TestCanonicalMapExecutionSurvivesRefineFailure(t *testing.T) {
	serialProgressBatches(t)
	p, db, _ := canonicalMapExecutionFixture(t)
	p.inputs.Chunks = p.inputs.Chunks[:1]
	p.deps.ModelContextLen = common.DefaultLLMContextLength
	failure := errors.New("REFINE failed")
	var mapCalls, refineCalls int
	p.deps.Chat = chatFunc(func(_ context.Context, req common.ChatRequest) (*common.ChatResponse, error) {
		if req.SystemPrompt == wikiMapSystem {
			mapCalls++
			return &common.ChatResponse{Content: `{"entities":[{"name":"Pump","type":"device","source_chunk_id":"a"}]}`}, nil
		}
		refineCalls++
		return nil, failure
	})
	for range 2 {
		out, err := Run(p.ctx, p.deps, p.param, p.inputs)
		if !errors.Is(err, failure) || len(out.Products) != 0 || len(out.WikiActiveStates) != 0 ||
			countCanonicalMapRows(t, db) != 1 {
			t.Fatalf("REFINE failure lost canonical extraction or emitted partial output: %v", err)
		}
	}
	if mapCalls != 1 || refineCalls != 2 {
		t.Fatalf("unexpected MAP and REFINE calls: %d and %d", mapCalls, refineCalls)
	}
}

func TestCanonicalMapExecutionPoolCancellationAfterCommit(t *testing.T) {
	logs := collectCanonicalMapDiagnostics(t)
	p, db, _ := canonicalMapExecutionFixture(t)
	p.inputs.Chunks = p.inputs.Chunks[:1]
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	p.ctx = ctx
	previous := batchSubmitter
	t.Cleanup(func() { SetBatchSubmitter(previous) })
	workerDone := make(chan error, 1)
	SetBatchSubmitter(func(ctx context.Context, jobs []func() error) error {
		job := jobs[0]
		return knowledge_compile.SubmitCompilerLLMJobs(ctx, []knowledge_compile.CompilerJob{func() error {
			err := job()
			workerDone <- err
			return err
		}})
	})

	store := p.deps.WikiMapBatches
	committed, acknowledge := make(chan struct{}), make(chan struct{})
	p.deps.WikiMapBatches = canonicalMapStoreHook{WikiMapBatchStore: store, create: func(ctx context.Context, batch common.WikiMapBatch) (*common.WikiMapBatch, common.WikiMapBatchWriteOutcome, error) {
		winner, outcome, err := store.CreateOrGet(ctx, batch)
		if err == nil {
			close(committed)
			<-acknowledge
		}
		return winner, outcome, err
	}}
	p.deps.Chat = chatFunc(func(context.Context, common.ChatRequest) (*common.ChatResponse, error) {
		return mapClaimResponse("persisted", "a"), nil
	})
	runDone := make(chan error, 1)
	go func() { runDone <- p.runMap() }()
	var runErr, workerErr error
	select {
	case <-committed:
		cancel()
		select {
		case runErr = <-runDone:
		case <-time.After(5 * time.Second):
			runErr = errors.New("cancelled pool wait did not return")
		}
	case runErr = <-runDone:
		t.Errorf("run ended before committing: %v", runErr)
	case <-ctx.Done():
		t.Error("worker did not commit within the fixture deadline")
	}
	close(acknowledge)
	select {
	case workerErr = <-workerDone:
	case <-time.After(5 * time.Second):
		t.Fatal("worker did not finish after releasing the acknowledgement")
	}
	if !errors.Is(runErr, context.Canceled) || !errors.Is(workerErr, context.Canceled) ||
		len(p.mapExtracts) != 0 || p.nextActiveState.Chunks != nil || countCanonicalMapRows(t, db) != 1 ||
		!slices.Equal(canonicalMapStages(logs), []string{"extraction_completed", "persistence_completed"}) {
		t.Fatalf("cancelled pool run lost a commit or reported partial MAP success: run=%v worker=%v stages=%v", runErr, workerErr, canonicalMapStages(logs))
	}

	p.ctx = t.Context()
	p.deps.WikiMapBatches = store
	p.deps.Chat = chatFunc(func(context.Context, common.ChatRequest) (*common.ChatResponse, error) {
		return nil, errors.New("unexpected inference for committed batch with status 400")
	})
	if err := p.runMap(); err != nil || !slices.Equal(mapClaimStatements(p.mapExtracts), []string{"persisted"}) {
		t.Fatalf("next run did not reuse the committed batch: %v", err)
	}
}

func TestCanonicalMapExecutionPoolFailureRetainsCommit(t *testing.T) {
	p, db, _ := canonicalMapExecutionFixture(t)
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	p.ctx = ctx
	previous := batchSubmitter
	t.Cleanup(func() { SetBatchSubmitter(previous) })
	SetBatchSubmitter(knowledge_compile.SubmitCompilerLLMJobs)

	store := p.deps.WikiMapBatches
	committed := make(chan struct{})
	p.deps.WikiMapBatches = canonicalMapStoreHook{WikiMapBatchStore: store, create: func(ctx context.Context, batch common.WikiMapBatch) (*common.WikiMapBatch, common.WikiMapBatchWriteOutcome, error) {
		winner, outcome, err := store.CreateOrGet(ctx, batch)
		if err == nil {
			close(committed)
		}
		return winner, outcome, err
	}}
	failure := errors.New("later batch failed with status 400")
	p.deps.Chat = chatFunc(func(ctx context.Context, req common.ChatRequest) (*common.ChatResponse, error) {
		if mapRequestChunk(req) == "a" {
			return mapClaimResponse("persisted", "a"), nil
		}
		select {
		case <-committed:
			return nil, failure
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	})
	if err := p.runMap(); !errors.Is(err, failure) || len(p.mapExtracts) != 0 ||
		p.nextActiveState.Chunks != nil || countCanonicalMapRows(t, db) != 1 {
		t.Fatalf("failed pool run discarded its commit or exposed incomplete MAP: %v", err)
	}

	p.deps.WikiMapBatches = store
	p.deps.Chat = chatFunc(func(_ context.Context, req common.ChatRequest) (*common.ChatResponse, error) {
		if mapRequestChunk(req) != "b" {
			return nil, errors.New("unexpected inference for committed batch with status 400")
		}
		return mapClaimResponse("retried", "b"), nil
	})
	if err := p.runMap(); err != nil || !slices.Equal(mapClaimStatements(p.mapExtracts), []string{"persisted", "retried"}) ||
		countCanonicalMapRows(t, db) != 2 {
		t.Fatalf("resumed pool run failed to reuse its commit: %v", err)
	}
}

func TestCanonicalMapDelayedInferenceAfterReclamation(t *testing.T) {
	for _, scope := range []string{"retained", "document", "dataset"} {
		t.Run(scope, func(t *testing.T) {
			serialProgressBatches(t)
			p, db, path := canonicalMapExecutionFixture(t)
			p.inputs.Chunks = p.inputs.Chunks[:1]
			cleanup := openCanonicalMapDB(t, path)
			var fresh common.WikiMapBatchStore
			p.deps.Chat = chatFunc(func(ctx context.Context, _ common.ChatRequest) (*common.ChatResponse, error) {
				// Reclaim while the old job is waiting for its provider. No SQL lock
				// from compilation may be held across this call.
				err := cleanup.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
					ids := []string{p.docID}
					if scope == "dataset" {
						ids = nil
					}
					for range 2 {
						if err := dao.ReclaimWikiMapBatches(tx, p.tenantID, p.datasetID, ids); err != nil {
							return err
						}
					}
					if scope == "retained" {
						return nil
					}
					if err := tx.Delete(&entity.Document{}, "id = ?", p.docID).Error; err != nil {
						return err
					}
					if scope == "dataset" {
						if err := tx.Delete(&entity.Knowledgebase{}, "id = ?", p.datasetID).Error; err != nil {
							return err
						}
						if err := tx.Create(&entity.Knowledgebase{ID: p.datasetID, TenantID: p.tenantID}).Error; err != nil {
							return err
						}
					}
					return tx.Create(&entity.Document{ID: p.docID, KbID: p.datasetID, ParserConfig: entity.JSONMap{}}).Error
				})
				if err != nil {
					return nil, err
				}
				fresh = openCanonicalStore(t, cleanup)
				return mapClaimResponse("stale", "a"), nil
			})
			if err := p.runMap(); !errors.Is(err, errCanonicalMapPersist) || fresh == nil || countCanonicalMapRows(t, db) != 0 || len(p.mapExtracts) != 0 {
				t.Fatalf("delayed inference escaped fence: %v", err)
			}
			stale := p.deps.WikiMapBatches
			p.deps.WikiMapBatches = fresh
			p.deps.Chat = chatFunc(func(context.Context, common.ChatRequest) (*common.ChatResponse, error) {
				return mapClaimResponse("fresh", "a"), nil
			})
			if err := p.runMap(); err != nil || countCanonicalMapRows(t, db) != 1 {
				t.Fatalf("new lifetime blocked: %v", err)
			}
			p.deps.WikiMapBatches = stale
			if err := p.runMap(); !errors.Is(err, errCanonicalMapPersist) {
				t.Fatalf("old lifetime adopted new winner: %v", err)
			}
		})
	}
}
