package wiki

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"testing"

	"ragflow/internal/ingestion/component/knowledge_compiler/common"
)

func TestWikiMapBatchTokenConfig(t *testing.T) {
	for _, tc := range []struct {
		value string
		want  int
	}{
		{"", 2048}, {"2048", 2048}, {"1024", 1024}, {" 512 ", 512},
		{"1", 1}, {"8192", 8192}, {"8193", 2048}, {"99999999999999999999999", 2048},
		{"0", 2048}, {"-1", 2048}, {"512 tokens", 2048}, {"1.5", 2048}, {" ", 2048},
	} {
		t.Run(tc.value, func(t *testing.T) {
			t.Setenv(wikiMapBatchTokensEnv, tc.value)
			if got := getWikiMapBatchTokens(); got != tc.want {
				t.Fatalf("budget=%d, want %d", got, tc.want)
			}
		})
	}
}

func wikiMapPromptIDs(prompt string) []string {
	var ids []string
	for line := range strings.SplitSeq(prompt, "\n") {
		if label, ok := strings.CutPrefix(line, "[CHUNK_ID "); ok {
			ids = append(ids, strings.TrimSuffix(label, "]"))
		}
	}
	return ids
}

func TestWikiMapPackingUsesConfiguredBudget(t *testing.T) {
	chunks := []common.Chunk{
		{ID: "a", Text: strings.Repeat("é", 512)}, // 256 estimated tokens
		{ID: "b", Content: strings.Repeat("b", 1024)},
		{ID: "c", Text: "c"},
		{ID: "d", Text: strings.Repeat("d", 2052)}, // 513 tokens, oversized at 512
	}
	for _, tc := range []struct {
		budget string
		want   []string
	}{
		{"", []string{"a,b,c,d"}},
		{"2048", []string{"a,b,c,d"}},
		{"1024", []string{"a,b,c", "d"}},
		{"512", []string{"a,b", "c", "d"}},
	} {
		t.Run(tc.budget, func(t *testing.T) {
			for _, versioned := range []bool{false, true} {
				t.Setenv(wikiMapBatchTokensEnv, tc.budget)
				var requests []string
				p := wikiPipeline{
					ctx: t.Context(), tenantID: "tenant", datasetID: "dataset", docID: "document",
					inputs: common.Inputs{Chunks: chunks},
					deps: common.Deps{Chat: chatFunc(func(_ context.Context, req common.ChatRequest) (*common.ChatResponse, error) {
						requests = append(requests, strings.Join(wikiMapPromptIDs(req.UserPrompt), ","))
						if strings.Contains(requests[len(requests)-1], "d") && !strings.Contains(req.UserPrompt, chunks[3].Text) {
							t.Fatal("oversized source was split or shortened")
						}
						// A later group in this run must still use the original budget.
						t.Setenv(wikiMapBatchTokensEnv, "1")
						return &common.ChatResponse{Content: `{"claims":[]}`}, nil
					})},
				}
				want := tc.want
				if versioned {
					p.deps.WikiMapVersions = &memoryWikiMapVersionStore{}
					p.inputs.Chunks = append(slices.Clone(chunks),
						common.Chunk{Text: chunks[0].Text}, common.Chunk{ID: "  ", Text: chunks[0].Text})
					want = append(slices.Clone(want), "chunk-1,chunk-2")
				}
				if err := p.runMap(); err != nil {
					t.Fatal(err)
				}
				if !slices.Equal(requests, want) || (versioned && len(p.nextActiveState.Chunks) != 4) {
					t.Fatalf("versioned=%t batches=%v want=%v active chunks=%d", versioned, requests, want, len(p.nextActiveState.Chunks))
				}
			}
		})
	}
}

func TestWikiMapBatchCacheIdentityAndPartialHit(t *testing.T) {
	t.Setenv(wikiMapBatchTokensEnv, "1024")
	store := &memoryWikiMapVersionStore{}
	var requests []string
	revision := "first"
	chat := chatFunc(func(_ context.Context, req common.ChatRequest) (*common.ChatResponse, error) {
		ids := wikiMapPromptIDs(req.UserPrompt)
		requests = append(requests, strings.Join(ids, ","))
		raw, err := json.Marshal(wikiExtract{Claims: []wikiClaim{{
			Subject: "shared", Statement: revision, SourceChunkIDs: append(ids, "unknown"),
		}}})
		return &common.ChatResponse{Content: string(raw)}, err
	})
	run := func(chunks ...common.Chunk) wikiMapActiveSnapshot {
		t.Helper()
		p := wikiPipeline{
			ctx: t.Context(), deps: common.Deps{Chat: chat, WikiMapVersions: store},
			inputs: common.Inputs{Chunks: chunks}, tenantID: "tenant", datasetID: "dataset", docID: "document",
		}
		if err := p.runMap(); err != nil {
			t.Fatal(err)
		}
		return p.nextActiveState
	}
	a, b := common.Chunk{ID: "a", Text: "alpha"}, common.Chunk{ID: "b", Text: "beta"}
	c := common.Chunk{ID: "c", Text: strings.Repeat("c", 4096)}
	first := run(a, b, c)
	aKey, bKey, cKey := first.Chunks["a"].Key, first.Chunks["b"].Key, first.Chunks["c"].Key
	if !slices.Equal(requests, []string{"a,b", "c"}) {
		t.Fatalf("cold requests=%v", requests)
	}
	originalA := string(store.payloads[aKey])
	delete(store.payloads, bKey) // Simulate a partially stored batch.
	requests = nil
	revision = "second"
	partial := run(a, b, c)
	if !slices.Equal(requests, []string{"a,b"}) || string(store.payloads[aKey]) != originalA {
		t.Fatalf("partial hit did not rerun only the exact affected batch: %v", requests)
	}
	for id, expected := range map[string]string{"a": "first", "b": "second", "c": "first"} {
		chunk := partial.Chunks[id]
		claims := chunk.Extract.Claims
		if chunk.Key != first.Chunks[id].Key || len(claims) != 1 || claims[0].Statement != expected ||
			!slices.Equal(claims[0].SourceChunkIDs, []string{id}) {
			t.Fatalf("incorrect identity or provenance for %q: %#v", id, chunk)
		}
	}
	requests = nil
	run(a, b, c)
	if len(requests) != 0 {
		t.Fatalf("unchanged recompilation dispatched %v", requests)
	}
	moved := run(c, a, b)
	if len(requests) != 0 || moved.Chunks["c"].Key != cKey || moved.Chunks["c"].Position != 0 {
		t.Fatalf("moving an intact batch should reuse the extract at its new position: %v", requests)
	}

	changedB := common.Chunk{ID: b.ID, Text: "new beta"}
	for _, tc := range []struct {
		chunks []common.Chunk
		want   string
	}{
		{[]common.Chunk{a, changedB, c}, "a,b"},
		{[]common.Chunk{b, a, c}, "b,a"},
		{[]common.Chunk{a, c}, "a"},
	} {
		requests = nil
		next := run(tc.chunks...)
		if !slices.Equal(requests, []string{tc.want}) || next.Chunks["a"].Key == aKey || next.Chunks["c"].Key != cKey {
			t.Fatalf("changed batch=%q requests=%v state=%v", tc.want, requests, next.Chunks)
		}
	}
}

func TestWikiMapActiveContinuityAcrossCacheVersions(t *testing.T) {
	// Scope and key from the pre-WCR-03 fixture with no custom guidance.
	const legacyKey = "2452ff89474f54b2b0fc137cba1e958fb1c99fb84f32e2a0032c8c4d8470e933"
	const legacyRow = "e1a30f6aa9da75ae27839f4b561326cc5751c7bcb3e26c5997081ecc45ea673e"
	legacyExtract := wikiExtract{Entities: []wikiEntity{{Name: "Obsolete", Type: "thing", SourceChunkIDs: []string{"c1", "retired"}}}}
	obsoleteSlug := entityPageSlug("Obsolete", "thing")
	old, err := json.Marshal(wikiMapActiveSnapshot{
		Chunks: map[string]wikiMapActiveChunk{
			"c1": {Key: legacyRow, Extract: legacyExtract}, "retired": {Key: "retired-key", Extract: legacyExtract},
		},
		Plan: []wikiPlanPage{{Slug: obsoleteSlug, EntityNames: []string{"Obsolete"}}},
	})
	if err != nil {
		t.Fatal(err)
	}
	store := &claimGuidanceCacheStore{
		memoryWikiMapVersionStore: memoryWikiMapVersionStore{payloads: map[string][]byte{legacyRow: []byte(`{"entities":[]}`)}},
		activeStates:              map[string][]byte{legacyKey: old},
	}
	var mapCalls int
	var refineAction func() error
	chat := chatFunc(func(_ context.Context, req common.ChatRequest) (*common.ChatResponse, error) {
		if req.SystemPrompt != wikiMapSystem {
			if refineAction != nil {
				if err := refineAction(); err != nil {
					return nil, err
				}
			}
			return &common.ChatResponse{Content: "# Evidence\n\nCurrent source evidence.\n"}, nil
		}
		mapCalls++
		ids := wikiMapPromptIDs(req.UserPrompt)
		extract := wikiExtract{}
		for _, id := range ids {
			name := id
			if id == "c1" && len(ids) == 1 {
				name = "narrow"
			}
			extract.Entities = append(extract.Entities, wikiEntity{Name: name, Type: "thing", SourceChunkIDs: []string{id}})
		}
		raw, err := json.Marshal(extract)
		return &common.ChatResponse{Content: string(raw)}, err
	})
	deps := common.Deps{
		TenantID: "tenant-1", DatasetID: "kb-1", Chat: chat, Embed: staticWikiEmbedder{},
		WikiMapVersions: store, ModelContextLen: common.DefaultLLMContextLength,
	}
	param := (common.Param{TemplateID: "tpl-claim", LLMID: "llm-1", Language: "English", TemplateConfig: map[string]any{}}).Defaults()
	input := common.Inputs{
		DocID: "doc-1", Chunks: []common.Chunk{
			{ID: "c1", Text: strings.Repeat("a", 1200)}, {ID: "c2", Text: strings.Repeat("b", 1200)},
		},
		VariantSpecific: map[string]any{"wiki_incremental": true},
	}
	wideSlug, narrowSlug := entityPageSlug("c1", "thing"), entityPageSlug("narrow", "thing")
	for _, tc := range []struct {
		budget, removed, added string
		calls                  int
	}{
		{"2048", obsoleteSlug, wideSlug, 1},
		{"1024", "", wideSlug, 1}, // Same membership, new budget identity.
		{"512", wideSlug, narrowSlug, 2},
		{"2048", narrowSlug, wideSlug, 0}, // Reuse extraction, reconcile with 512.
		{"2048", "", "", 0},
	} {
		t.Setenv(wikiMapBatchTokensEnv, tc.budget)
		mapCalls = 0
		before := string(store.activeStates[legacyKey])
		out, err := Run(t.Context(), deps, param, input)
		if err != nil {
			t.Fatal(err)
		}
		if len(out.WikiActiveStates) != 1 || out.WikiActiveStates[0].Key != legacyKey ||
			string(store.activeStates[legacyKey]) != before || mapCalls != tc.calls {
			t.Fatalf("budget=%s unexpected active publication or MAP calls=%d", tc.budget, mapCalls)
		}
		if (tc.removed == "" && len(out.RemovedPageSlugs) != 0) ||
			(tc.removed != "" && !slices.Equal(out.RemovedPageSlugs, []string{tc.removed})) ||
			(tc.added != "" && (!slices.Contains(out.AffectedPageSlugs, tc.added) || len(out.Products) == 0)) ||
			(tc.added == "" && (len(out.AffectedPageSlugs) > 0 || len(out.Products) > 0)) {
			t.Fatalf("budget=%s affected=%v removed=%v products=%d", tc.budget, out.AffectedPageSlugs, out.RemovedPageSlugs, len(out.Products))
		}
		var active wikiMapActiveSnapshot
		if err := json.Unmarshal(out.WikiActiveStates[0].Payload, &active); err != nil {
			t.Fatal(err)
		}
		if len(active.Chunks) != 2 || active.Chunks["c1"].Key == legacyRow ||
			(tc.removed != "" && slices.ContainsFunc(active.Plan, func(page wikiPlanPage) bool { return page.Slug == tc.removed })) {
			t.Fatalf("obsolete evidence remains active at budget %s: %+v", tc.budget, active)
		}
		if err := store.PutWikiMapActiveState(t.Context(), out.WikiActiveStates[0]); err != nil {
			t.Fatal(err)
		}
	}
	if string(store.payloads[legacyRow]) != `{"entities":[]}` {
		t.Fatal("legacy extraction row changed")
	}

	withUncacheable := input
	withUncacheable.Chunks = append(slices.Clone(input.Chunks), common.Chunk{Text: "ID-less evidence"})
	out, err := Run(t.Context(), deps, param, withUncacheable)
	if err != nil || len(out.WikiActiveStates) != 1 {
		t.Fatalf("compile with ID-less evidence: %v", err)
	}
	if err := store.PutWikiMapActiveState(t.Context(), out.WikiActiveStates[0]); err != nil {
		t.Fatal(err)
	}
	out, err = Run(t.Context(), deps, param, input)
	if err != nil || !slices.Equal(out.RemovedPageSlugs, []string{entityPageSlug("chunk-1", "thing")}) {
		t.Fatalf("expected to retract ID-less evidence after removal: %v, %v", out.RemovedPageSlugs, err)
	}
	if err := store.PutWikiMapActiveState(t.Context(), out.WikiActiveStates[0]); err != nil {
		t.Fatal(err)
	}

	// A successful MAP may populate reusable rows even when a later stage
	// fails. It must not publish the new plan or any partial active outputs.
	t.Setenv(wikiMapBatchTokensEnv, "256")
	before := string(store.activeStates[legacyKey])
	fail := errors.New("refine failed")
	refineAction = func() error { return fail }
	out, err = Run(t.Context(), deps, param, input)
	if !errors.Is(err, fail) || len(out.WikiActiveStates) != 0 || len(out.Products) != 0 || string(store.activeStates[legacyKey]) != before {
		t.Fatalf("failed compile returned partial active outputs: %+v, %v", out, err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	refineAction = func() error { cancel(); return nil }
	out, err = Run(ctx, deps, param, input)
	if !errors.Is(err, context.Canceled) || len(out.WikiActiveStates) != 0 || len(out.Products) != 0 || string(store.activeStates[legacyKey]) != before {
		t.Fatalf("cancelled compile returned partial active outputs: %+v, %v", out, err)
	}
}
