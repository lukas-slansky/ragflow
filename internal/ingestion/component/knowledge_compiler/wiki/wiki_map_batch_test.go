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
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"ragflow/internal/ingestion/component/knowledge_compiler/common"
)

func canonicalMapFixture() (*wikiPipeline, []common.Chunk) {
	return &wikiPipeline{
		tenantID: "tenant", datasetID: "dataset", docID: "document", llmID: "model",
		inputs: common.Inputs{DocID: "document"}, param: common.Param{TemplateID: "template"},
	}, []common.Chunk{{ID: "a", Text: " alpha ", Content: "ignored"}, {ID: "b", Content: " beta "}}
}

func requireCanonicalMapBatch(t *testing.T, p *wikiPipeline, chunks []common.Chunk, budget int) *canonicalWikiMapBatch {
	t.Helper()
	batches, err := p.identifyCanonicalMapBatches([][]common.Chunk{chunks}, budget)
	if err != nil || len(batches) != 1 || batches[0] == nil {
		t.Fatalf("canonical identification failed: %v", err)
	}
	return batches[0]
}

func TestCanonicalMapBatchIdentity(t *testing.T) {
	p, chunks := canonicalMapFixture()
	original := requireCanonicalMapBatch(t, p, chunks, 1024)
	key := original.header.BatchKey
	if original.header.SchemaVersion != "canonical-batch-v1" || original.header.PackingVersion != wikiMapPackingVersion ||
		original.header.PackingBudget != 1024 || original.header.LLMFingerprint != wikiMapHash(p.llmID) || original.header.MemberCount != 2 {
		t.Fatal("invalid record header")
	}
	if !slices.Equal(original.members, []wikiMapBatchMember{{"a", wikiMapHash("alpha")}, {"b", wikiMapHash("beta")}}) {
		t.Fatalf("unexpected ordered manifest: %+v", original.members)
	}
	for name, modify := range map[string]func(*wikiPipeline, []common.Chunk){
		"tenant":   func(p *wikiPipeline, _ []common.Chunk) { p.tenantID = "elsewhere" },
		"dataset":  func(p *wikiPipeline, _ []common.Chunk) { p.datasetID = "elsewhere" },
		"document": func(p *wikiPipeline, _ []common.Chunk) { p.inputs.DocID = "elsewhere" },
		"model":    func(p *wikiPipeline, _ []common.Chunk) { p.llmID = "other" },
		"template": func(p *wikiPipeline, _ []common.Chunk) { p.param.TemplateID = "other" },
		"language": func(p *wikiPipeline, _ []common.Chunk) { p.param.Language = "German" },
		"guidance": func(p *wikiPipeline, _ []common.Chunk) {
			p.inputs.VariantSpecific = map[string]any{"parser_config": map[string]any{"global_rules": "other"}}
		},
		"chunk ID": func(_ *wikiPipeline, chunks []common.Chunk) { chunks[0].ID = "c" },
		"text":     func(_ *wikiPipeline, chunks []common.Chunk) { chunks[0].Text = "new alpha" },
		"fallback": func(_ *wikiPipeline, chunks []common.Chunk) { chunks[1].Content = "new beta" },
		"ordering": func(_ *wikiPipeline, chunks []common.Chunk) { slices.Reverse(chunks) },
	} {
		t.Run(name, func(t *testing.T) {
			p, chunks := canonicalMapFixture()
			modify(p, chunks)
			if requireCanonicalMapBatch(t, p, chunks, 1024).header.BatchKey == key {
				t.Fatal("changed input kept its original key")
			}
		})
	}
	if requireCanonicalMapBatch(t, p, chunks[:1], 1024).header.BatchKey == key ||
		requireCanonicalMapBatch(t, p, chunks, 512).header.BatchKey == key ||
		requireCanonicalMapBatch(t, p, chunks, 1024).header.BatchKey != key {
		t.Fatal("membership or budget changes and rollback produced unexpected keys")
	}
	chunks[0].Content = "changed but shadowed"
	chunks[0].Text = "alpha"
	moved, err := p.identifyCanonicalMapBatches([][]common.Chunk{{{ID: "irrelevant", Text: "first"}}, chunks}, 1024)
	if err != nil || moved[1] == nil || moved[1].header.BatchKey != key {
		t.Fatalf("moving the intact batch changed its identity: %v", err)
	}
}

func TestCanonicalMapBatchIneligibleIdentities(t *testing.T) {
	for _, doc := range []string{"", " ", "unknown", "dataset"} {
		p, chunks := canonicalMapFixture()
		p.inputs.DocID = doc
		got, err := p.identifyCanonicalMapBatches([][]common.Chunk{chunks}, 1024)
		if err != nil || got[0] != nil {
			t.Fatalf("ineligible document identity accepted: %v", err)
		}
	}
	for _, id := range []string{"", " ", " c ", "newline\nid", "a]b"} {
		p, chunks := canonicalMapFixture()
		chunks[1].ID = id
		got, err := p.identifyCanonicalMapBatches([][]common.Chunk{chunks}, 1024)
		if err != nil || got[0] != nil {
			t.Fatalf("ineligible chunk identity accepted: %v", err)
		}
	}
	p, chunks := canonicalMapFixture()
	for _, batches := range [][][]common.Chunk{
		{{chunks[0], chunks[0]}},
		{{chunks[0]}, {{ID: " a ", Text: "different source"}}},
	} {
		if _, err := p.identifyCanonicalMapBatches(batches, 1024); !errors.Is(err, errDuplicateWikiMapMember) {
			t.Fatalf("ambiguous prompt identity error = %v", err)
		}
	}
}

func TestCanonicalMapBatchProvenanceAndVersions(t *testing.T) {
	p, chunks := canonicalMapFixture()
	b := requireCanonicalMapBatch(t, p, chunks, 1024)
	raw := decodeMapFixture(t, `{
	  "entities":[{"name":"Pump","source_chunk_ids":["b","a"]}],
	  "concepts":[{"term":"Flow","source_chunk_id":"b"}],
	  "claims":[{"statement":"operates","source_chunk_ids":["b","a"]}],
	  "relations":[{"from":"Pump","to":"Flow","source_chunk_ids":["b","a"]}],
	  "topics":[{"path":"Plant/Pumps","source_chunk_ids":["b","a"]}]
	}`)
	record, err := b.encodeExtraction(raw)
	if err != nil {
		t.Fatal(err)
	}
	var payload canonicalWikiMapPayload[wikiExtract]
	if err := json.Unmarshal(record.Payload, &payload); err != nil {
		t.Fatal(err)
	}
	for _, ids := range [][]string{payload.Extract.Entities[0].SourceChunkIDs, payload.Extract.Claims[0].SourceChunkIDs,
		payload.Extract.Relations[0].SourceChunkIDs, payload.Extract.Topics[0].SourceChunkIDs} {
		if !slices.Equal(ids, []string{"b", "a"}) {
			t.Fatal("whole extraction lost ordered multi-source provenance")
		}
	}
	versions, extracts, err := b.projectExtraction(record)
	if err != nil {
		t.Fatal(err)
	}
	legacy := splitWikiExtractByChunk(parseWikiExtract(raw), chunks)
	legacyVersions, _ := p.identifyWikiMapVersions([][]common.Chunk{chunks}, len(chunks), 1024,
		record.TemplateFingerprint, record.LLMFingerprint)
	for i, chunk := range chunks {
		if !reflect.DeepEqual(extracts[i], legacy[chunk.ID]) {
			t.Fatalf("projection differs from legacy extraction for %s", chunk.ID)
		}
		digest := wikiMapHash(string(record.Payload))
		if versions[i].key != wikiMapHash(record.BatchKey+digest+strconv.Itoa(i)) ||
			versions[i].key == legacyVersions[i].key || versions[i].contentHash != b.members[i].ContentHash {
			t.Fatal("incorrect digest-derived chunk version")
		}
	}
	raw["claims"] = []any{map[string]any{"statement": "other finding", "source_chunk_id": "b"}}
	winner, err := b.encodeExtraction(raw)
	if err != nil {
		t.Fatal(err)
	}
	winnerVersions, winnerExtracts, err := b.projectExtraction(winner)
	if err != nil || winner.BatchKey != record.BatchKey || winnerVersions[0].key == versions[0].key ||
		winnerVersions[1].key == versions[1].key || len(winnerExtracts[0].Claims) != 0 ||
		len(winnerExtracts[1].Claims) != 1 || winnerExtracts[1].Claims[0].Statement != "other finding" {
		t.Fatalf("projections did not use only the winning payload: %v", err)
	}
}

func decodeMapFixture(t *testing.T, input string) map[string]any {
	t.Helper()
	var raw map[string]any
	if err := json.Unmarshal([]byte(input), &raw); err != nil {
		t.Fatal(err)
	}
	return raw
}

func TestCanonicalMapBatchRejectsInvalidPayload(t *testing.T) {
	p, chunks := canonicalMapFixture()
	b := requireCanonicalMapBatch(t, p, chunks, 1024)
	empty, err := b.encodeExtraction(map[string]any{})
	if err != nil {
		t.Fatal(err)
	}
	explicitEmpty, err := b.encodeExtraction(decodeMapFixture(t, `{"claims":[],"entities":[]}`))
	if err != nil || !bytes.Equal(empty.Payload, explicitEmpty.Payload) {
		t.Fatalf("valid empty responses have distinct encodings: %v", err)
	}
	if versions, extracts, err := b.projectExtraction(empty); err != nil || len(versions) != 2 ||
		wikiExtractHasContent(extracts[0]) || wikiExtractHasContent(extracts[1]) {
		t.Fatalf("empty extraction did not project empty evidence: %v", err)
	}
	for name, payload := range map[string][]byte{
		"empty": nil, "malformed JSON": []byte("{"), "null envelope": []byte("null"),
		"absent extraction":        bytes.Replace(empty.Payload, []byte(`"extract":{`), []byte(`"other":{`), 1),
		"duplicated envelope key":  append([]byte(`{"extract":{},`), empty.Payload[1:]...),
		"different manifest":       bytes.Replace(empty.Payload, []byte(`"chunk_id":"a"`), []byte(`"chunk_id":"z"`), 1),
		"invalid normalized entry": bytes.Replace(empty.Payload, []byte(`"claims":[]`), []byte(`"claims":[{}]`), 1),
		"unknown citation":         bytes.Replace(empty.Payload, []byte(`"claims":[]`), []byte(`"claims":[{"statement":"fact","source_chunk_ids":["z"]}]`), 1),
		"oversized":                make([]byte, common.MaxWikiMapBatchPayloadBytes+1),
	} {
		t.Run(name, func(t *testing.T) {
			record := empty
			record.Payload = payload
			if versions, extracts, err := b.projectExtraction(record); err == nil || versions != nil || extracts != nil {
				t.Fatal("invalid record reached projection")
			}
		})
	}
	if _, err := b.encodeExtraction(nil); !errors.Is(err, errCanonicalWikiMapPayload) {
		t.Fatalf("null extraction: %v", err)
	}
	oversized := map[string]any{"claims": []any{map[string]any{"statement": strings.Repeat("x", common.MaxWikiMapBatchPayloadBytes)}}}
	if _, err := b.encodeExtraction(oversized); !errors.Is(err, errCanonicalWikiMapSize) {
		t.Fatalf("oversized extraction: %v", err)
	}
	mismatched := empty
	mismatched.PackingBudget++
	if _, _, err := b.projectExtraction(mismatched); !errors.Is(err, errCanonicalWikiMapPayload) {
		t.Fatalf("inconsistent batch header: %v", err)
	}
}

func TestCanonicalMapBatchResponseCompatibility(t *testing.T) {
	for _, tc := range []struct {
		name, response string
		wantError      error
		wantClaims     [2]int
	}{
		{"repaired JSON and scalar source", `{claims:[{statement:"fact",source_chunk_ids:" b ",}],}`, nil, [2]int{0, 1}},
		{"missing attribution and topic string", `{"claims":[{"statement":"fact"}],"topics":["Plant/Pumps"]}`, nil, [2]int{1, 1}},
		{"singular with redundant attribution", `{"claims":[{"statement":"fact","source_chunk_id":"a","source_chunk_ids":["a","a","b",null," "]}]}`, nil, [2]int{1, 1}},
		{"permissive item parsing", `{"claims":[17,{},{"statement":"fact","confidence":17}]}`, nil, [2]int{1, 1}},
		{"unknown reference previously discarded", `{"claims":[{"statement":"fact","source_chunk_ids":["b","z"]}]}`, errCanonicalWikiMapSource, [2]int{0, 1}},
		{"contradictory fields previously resolved by precedence", `{"claims":[{"statement":"fact","source_chunk_id":"a","source_chunk_ids":["b"]}]}`, errCanonicalWikiMapSource, [2]int{0, 1}},
		{"wrong reference type previously treated as absent", `{"claims":[{"statement":"fact","source_chunk_id":["b"]}]}`, errCanonicalWikiMapSource, [2]int{1, 1}},
		{"known reference on a discarded singleton", `{"claims":{"statement":"fact","source_chunk_id":"b"}}`, nil, [2]int{}},
		{"unknown reference on a discarded singleton", `{"claims":{"statement":"fact","source_chunk_id":"z"}}`, errCanonicalWikiMapSource, [2]int{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p, chunks := canonicalMapFixture()
			b := requireCanonicalMapBatch(t, p, chunks, 1024)
			var calls int
			chat := chatFunc(func(context.Context, common.ChatRequest) (*common.ChatResponse, error) {
				calls++
				return &common.ChatResponse{Content: tc.response}, nil
			})
			raw, err := common.GenJSON(t.Context(), chat, common.ChatRequest{})
			if err != nil || calls != 1 {
				t.Fatalf("existing MAP JSON acceptance changed: %v, calls=%d", err, calls)
			}
			legacy := splitWikiExtractByChunk(parseWikiExtract(raw), chunks)
			if len(legacy["a"].Claims) != tc.wantClaims[0] || len(legacy["b"].Claims) != tc.wantClaims[1] {
				t.Fatal("fixture no longer represents legacy attribution")
			}
			record, err := b.encodeExtraction(raw)
			if !errors.Is(err, tc.wantError) {
				t.Fatalf("canonical acceptance: %v", err)
			}
			if err != nil {
				return
			}
			_, extracts, err := b.projectExtraction(record)
			if err != nil || !reflect.DeepEqual(extracts, []wikiExtract{legacy["a"], legacy["b"]}) {
				t.Fatalf("accepted legacy projection changed: %v", err)
			}
		})
	}
}

func TestCanonicalMapBatchUsesExistingChatGuards(t *testing.T) {
	p, chunks := canonicalMapFixture()
	b := requireCanonicalMapBatch(t, p, chunks, 1024)
	for _, reason := range []string{"length", "unknown", ""} {
		calls := 0
		chat := chatFunc(func(context.Context, common.ChatRequest) (*common.ChatResponse, error) {
			calls++
			return &common.ChatResponse{Content: `{claims:[],}`, FinishReason: reason}, nil
		})
		raw, err := common.GenJSON(t.Context(), chat, common.ChatRequest{})
		var lengthErr *common.OutputLengthError
		if reason == "length" {
			if !errors.As(err, &lengthErr) || raw != nil || calls != 1 {
				t.Fatalf("known truncation reached decoding or retry: %v, calls=%d", err, calls)
			}
		} else if err != nil {
			t.Fatal(err)
		} else if _, err := b.encodeExtraction(raw); err != nil {
			t.Fatal(err)
		}
	}
	calls := 0
	chat := chatFunc(func(context.Context, common.ChatRequest) (*common.ChatResponse, error) {
		calls++
		return &common.ChatResponse{Content: "no JSON"}, nil
	})
	ctx := common.WithRetryDelay(t.Context(), time.Nanosecond)
	if _, err := common.GenJSON(ctx, chat, common.ChatRequest{}, 1); err == nil || calls != 2 {
		t.Fatalf("malformed response retry bound changed: %v, calls=%d", err, calls)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	calls = 0
	chat = chatFunc(func(ctx context.Context, _ common.ChatRequest) (*common.ChatResponse, error) {
		calls++
		return nil, ctx.Err()
	})
	if _, err := common.GenJSON(ctx, chat, common.ChatRequest{}); !errors.Is(err, context.Canceled) || calls != 1 {
		t.Fatalf("parent cancellation retried: %v, calls=%d", err, calls)
	}
}
