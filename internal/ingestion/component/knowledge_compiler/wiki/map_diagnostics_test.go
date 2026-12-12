package wiki

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	appcommon "ragflow/internal/common"
	"ragflow/internal/ingestion/component/knowledge_compiler/common"

	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
)

type mapDiagnosticChat struct {
	arrived func(context.Context)
}

func (c mapDiagnosticChat) Chat(ctx context.Context, _ common.ChatRequest) (*common.ChatResponse, error) {
	if c.arrived != nil {
		c.arrived(ctx)
	}
	return &common.ChatResponse{Content: `{"claims":[]}`, FinishReason: "stop"}, nil
}

func TestWikiMapDiagnostics(t *testing.T) {
	t.Setenv(wikiMapBatchTokensEnv, "512")
	const budget = 512
	core, logs := observer.New(zap.DebugLevel)
	previous := appcommon.Logger
	appcommon.Logger = zap.New(core)
	t.Cleanup(func() { appcommon.Logger = previous })

	// Run two non-versioned jobs concurrently and verify each JSON attempt
	// references the corresponding finished batch, whichever finishes first.
	prior := batchSubmitter
	t.Cleanup(func() { SetBatchSubmitter(prior) })
	SetBatchSubmitter(func(_ context.Context, jobs []func() error) error {
		var wg sync.WaitGroup
		errs := make(chan error, len(jobs))
		for _, job := range jobs {
			wg.Go(func() { errs <- job() })
		}
		wg.Wait()
		close(errs)
		for err := range errs {
			if err != nil {
				return err
			}
		}
		return nil
	})
	oversized := common.Chunk{ID: "private-chunk", Text: strings.Repeat("x", budget*4+1)}
	short := common.Chunk{Text: "private-source"}
	p := wikiPipeline{
		ctx: t.Context(), docID: "private-doc", tenantID: "private-tenant", datasetID: "private-dataset",
		inputs: common.Inputs{Chunks: []common.Chunk{oversized, short}},
	}
	gate := make(chan struct{})
	var arrivals atomic.Int32
	p.deps.Chat = mapDiagnosticChat{arrived: func(context.Context) {
		if arrivals.Add(1) == 2 {
			close(gate)
		}
		select {
		case <-gate:
		case <-time.After(5 * time.Second):
			t.Error("MAP batches did not reach chat concurrently")
		}
	}}
	if err := p.runMap(); err != nil {
		t.Fatal(err)
	}
	batches := logs.FilterMessage("wiki: MAP batch finished").All()
	attempts := logs.FilterMessage("knowledge_compiler: JSON attempt finished").All()
	if len(batches) != 2 || len(attempts) != 2 {
		t.Fatalf("batches=%d JSON attempts=%d", len(batches), len(attempts))
	}
	seen := map[any]bool{}
	for _, entry := range batches {
		fields := entry.ContextMap()
		id := fields["batch_id"]
		if id == nil || seen[id] || fields["batch_total"] != int64(2) ||
			fields["packing_budget"] != int64(budget) || fields["outcome"] != "success" ||
			fields["source_chunks"] != int64(1) ||
			fields["oversized_chunk"] != (fields["batch_index"] == int64(1)) {
			t.Fatalf("unexpected batch: %v", fields)
		}
		seen[id] = true
		wantTokens := int64(common.EstimateTokens(short.Text))
		if fields["batch_index"] == int64(1) {
			wantTokens = budget + 1
		}
		if fields["estimated_source_tokens"] != wantTokens {
			t.Fatalf("unexpected source token count: %v", fields)
		}
	}
	for _, entry := range attempts {
		fields := entry.ContextMap()
		if fields["phase"] != "wiki_map" || !seen[fields["batch_id"]] {
			t.Fatalf("uncorrelated JSON attempt: %v", fields)
		}
		delete(seen, fields["batch_id"])
	}

	// Warm one stable chunk, then compile it together with a fresh stable
	// chunk and a chunk with no ID. Only the two dispatch groups make calls.
	p.deps.WikiMapVersions = &memoryWikiMapVersionStore{}
	p.deps.Chat = mapDiagnosticChat{}
	p.inputs.Chunks = []common.Chunk{oversized}
	if err := p.runVersionedMap(budget); err != nil {
		t.Fatal(err)
	}
	logs.TakeAll()
	p.inputs.Chunks = append(p.inputs.Chunks, common.Chunk{ID: "new-chunk", Text: "new"}, short)
	if err := p.runVersionedMap(budget); err != nil {
		t.Fatal(err)
	}
	cache := logs.FilterMessage("wiki: MAP cache lookup").All()
	if len(cache) != 1 {
		t.Fatalf("cache events=%d", len(cache))
	}
	fields := cache[0].ContextMap()
	if fields["packing_budget"] != int64(budget) || fields["cache_hits"] != int64(1) ||
		fields["cache_misses"] != int64(1) || fields["uncacheable_chunks"] != int64(1) {
		t.Fatalf("unexpected cache counts: %v", fields)
	}
	groups := map[any]bool{"cache_miss": true, "uncacheable": true}
	for _, entry := range logs.FilterMessage("wiki: MAP batch finished").All() {
		batch := entry.ContextMap()
		if batch["map_run_id"] != fields["map_run_id"] || !groups[batch["batch_group"]] || batch["packing_budget"] != int64(budget) {
			t.Fatalf("unexpected batch: %v", batch)
		}
		delete(groups, batch["batch_group"])
	}
	if len(groups) != 0 {
		t.Fatal("missing batch group diagnostics")
	}
	for _, entry := range logs.All() {
		for _, secret := range []string{"private-chunk", "private-source", "private-doc", "private-tenant", "private-dataset", short.Text} {
			if strings.Contains(fmt.Sprint(entry.Message, entry.ContextMap()), secret) {
				t.Fatalf("private value escaped into %s", entry.Message)
			}
		}
	}
}
