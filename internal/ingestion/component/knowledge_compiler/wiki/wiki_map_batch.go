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
	"encoding/json"
	"errors"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"

	"ragflow/internal/ingestion/component/knowledge_compiler/common"
)

const canonicalWikiMapVersion = "canonical-batch-v1"

var (
	errDuplicateWikiMapMember  = errors.New("wiki: duplicate MAP chunk identity")
	errCanonicalWikiMapPayload = errors.New("wiki: invalid canonical MAP payload")
	errCanonicalWikiMapSource  = errors.New("wiki: invalid or conflicting MAP source reference")
	errCanonicalWikiMapSize    = errors.New("wiki: canonical MAP payload exceeds 1 MiB")
)

type wikiMapBatchMember struct {
	ChunkID     string `json:"chunk_id"`
	ContentHash string `json:"content_sha256"`
}

type canonicalWikiMapBatch struct {
	header  common.WikiMapBatch
	members []wikiMapBatchMember
}

type canonicalWikiMapPayload[T any] struct {
	Members []wikiMapBatchMember `json:"members"`
	Extract T                    `json:"extract"`
}

// identifyCanonicalMapBatches takes all batches for one document. Each slot
// corresponds to the input batch in the same position. An ineligible batch has
// a nil slot. Compare prompt-visible IDs across batches because the active
// snapshot also indexes evidence by chunk ID.
func (p *wikiPipeline) identifyCanonicalMapBatches(batches [][]common.Chunk, budget int) ([]*canonicalWikiMapBatch, error) {
	if budget <= 0 || budget > maxWikiMapBatchTokens {
		return nil, errors.New("wiki: invalid canonical MAP packing budget")
	}
	out := make([]*canonicalWikiMapBatch, len(batches))
	seen := make(map[string]struct{})
	for _, batch := range batches {
		for _, chunk := range batch {
			id := strings.TrimSpace(chunk.ID)
			if id == "" {
				continue
			}
			if _, duplicate := seen[id]; duplicate {
				return nil, errDuplicateWikiMapMember
			}
			seen[id] = struct{}{}
		}
	}
	// The pipeline's display ID may have been synthesized. Only the original
	// document scope can address durable storage, which verifies actual ownership.
	docID := p.inputs.DocID
	if !validCanonicalMapOwnerID(p.tenantID) || !validCanonicalMapOwnerID(p.datasetID) ||
		!validCanonicalMapOwnerID(docID) || docID == "unknown" || docID == p.datasetID {
		return out, nil
	}
	templateFingerprint, err := p.wikiMapTemplateFingerprint()
	if err != nil {
		return nil, err
	}
	llmFingerprint := wikiMapHash(p.llmID)
	// All variable strings in the scope are hashed before concatenation. The
	// fields within each member are fixed-width digests, in prompt order.
	scope := wikiMapHash(strings.Join([]string{
		canonicalWikiMapVersion, wikiMapPackingVersion, strconv.Itoa(budget),
		wikiMapHash(p.tenantID), wikiMapHash(p.datasetID), wikiMapHash(docID), templateFingerprint, llmFingerprint,
	}, "\x00"))
	for i, batch := range batches {
		members := make([]wikiMapBatchMember, 0, len(batch))
		var identity strings.Builder
		identity.WriteString(scope)
		for _, chunk := range batch {
			// Prompt formatting trims IDs while the active snapshot uses the
			// original string. Require agreement before caching the batch.
			if chunk.ID == "" || strings.TrimSpace(chunk.ID) != chunk.ID ||
				strings.ContainsAny(chunk.ID, "]\r\n") || !utf8.ValidString(chunk.ID) {
				break
			}
			hash := wikiMapHash(common.FirstNonEmpty(chunk.Text, chunk.Content))
			members = append(members, wikiMapBatchMember{ChunkID: chunk.ID, ContentHash: hash})
			identity.WriteString(wikiMapHash(chunk.ID))
			identity.WriteString(hash)
		}
		if len(members) == 0 || len(members) != len(batch) {
			continue
		}
		out[i] = &canonicalWikiMapBatch{
			header: common.WikiMapBatch{
				WikiMapBatchKey: common.WikiMapBatchKey{
					BatchKey: wikiMapHash(identity.String()), TenantID: p.tenantID, DatasetID: p.datasetID, DocumentID: docID,
				},
				SchemaVersion: canonicalWikiMapVersion, PackingVersion: wikiMapPackingVersion, PackingBudget: budget,
				TemplateFingerprint: templateFingerprint, LLMFingerprint: llmFingerprint, MemberCount: len(members),
			},
			members: members,
		}
	}
	return out, nil
}

func validCanonicalMapOwnerID(id string) bool {
	return id != "" && len(id) <= 32 && strings.TrimSpace(id) == id && utf8.ValidString(id)
}

// encodeExtraction accepts the object returned from GenJSON, whose finish
// check, repair and retry policy run before canonical validation.
func (b *canonicalWikiMapBatch) encodeExtraction(raw map[string]any) (common.WikiMapBatch, error) {
	_, payload, err := b.normalizeExtraction(raw)
	if err != nil {
		return common.WikiMapBatch{}, err
	}
	record := b.header
	record.Payload = payload
	return record, nil
}

func (b *canonicalWikiMapBatch) normalizeExtraction(raw map[string]any) (wikiExtract, []byte, error) {
	if raw == nil {
		return wikiExtract{}, nil, errCanonicalWikiMapPayload
	}
	known := make(map[string]struct{}, len(b.members))
	for _, member := range b.members {
		known[member.ChunkID] = struct{}{}
	}
	for _, collection := range []string{"entities", "concepts", "claims", "relations", "topics"} {
		switch items := raw[collection].(type) {
		case map[string]any:
			// A model may omit the array wrapper. The legacy parser ignores
			// the object, but that cannot make an explicit invalid citation safe.
			if !validCanonicalMapSources(items, known) {
				return wikiExtract{}, nil, errCanonicalWikiMapSource
			}
		case []any:
			for _, item := range items {
				fields, ok := item.(map[string]any)
				if ok && !validCanonicalMapSources(fields, known) {
					return wikiExtract{}, nil, errCanonicalWikiMapSource
				}
			}
		}
	}
	extract := parseWikiExtract(raw)
	extract.Entities = nonNilMapItems(extract.Entities)
	extract.Concepts = nonNilMapItems(extract.Concepts)
	extract.Claims = nonNilMapItems(extract.Claims)
	extract.Relations = nonNilMapItems(extract.Relations)
	extract.Topics = nonNilMapItems(extract.Topics)
	payload, err := json.Marshal(canonicalWikiMapPayload[wikiExtract]{Members: b.members, Extract: extract})
	if err != nil {
		return wikiExtract{}, nil, errCanonicalWikiMapPayload
	}
	if len(payload) > common.MaxWikiMapBatchPayloadBytes {
		return wikiExtract{}, nil, errCanonicalWikiMapSize
	}
	return extract, payload, nil
}

func nonNilMapItems[T any](items []T) []T {
	if items == nil {
		return []T{}
	}
	return items
}

func validCanonicalMapSources(fields map[string]any, known map[string]struct{}) bool {
	// Keep the parser's support for a scalar plural field, missing references
	// and redundant references. Check both fields before the parser chooses one.
	switch sources := fields["source_chunk_ids"].(type) {
	case []any:
		for _, source := range sources {
			if _, ok := source.(string); !ok && source != nil {
				return false
			}
		}
	case []string, string, nil:
	default:
		return false
	}
	plural := parseWikiStrings(fields["source_chunk_ids"])
	for _, id := range plural {
		if _, ok := known[id]; !ok {
			return false
		}
	}
	single, ok := fields["source_chunk_id"].(string)
	if !ok && fields["source_chunk_id"] != nil {
		return false
	}
	single = strings.TrimSpace(single)
	if single == "" {
		return true
	}
	_, valid := known[single]
	return valid && (len(plural) == 0 || slices.Contains(plural, single))
}

// projectExtraction derives both results from the persisted winner's exact
// bytes. The store verifies those bytes against its persisted checksum.
func (b *canonicalWikiMapBatch) projectExtraction(record common.WikiMapBatch) ([]wikiMapChunkVersion, []wikiExtract, error) {
	expected := b.header
	if record.WikiMapBatchKey != expected.WikiMapBatchKey || record.SchemaVersion != expected.SchemaVersion ||
		record.PackingVersion != expected.PackingVersion || record.PackingBudget != expected.PackingBudget ||
		record.TemplateFingerprint != expected.TemplateFingerprint || record.LLMFingerprint != expected.LLMFingerprint ||
		record.MemberCount != expected.MemberCount || len(record.Payload) == 0 {
		return nil, nil, errCanonicalWikiMapPayload
	}
	if len(record.Payload) > common.MaxWikiMapBatchPayloadBytes {
		return nil, nil, errCanonicalWikiMapSize
	}
	var payload canonicalWikiMapPayload[map[string]any]
	if err := json.Unmarshal(record.Payload, &payload); err != nil || !slices.Equal(payload.Members, b.members) {
		return nil, nil, errCanonicalWikiMapPayload
	}
	extract, normalized, err := b.normalizeExtraction(payload.Extract)
	if err != nil {
		return nil, nil, err
	}
	// Persisted payloads must have the exact versioned encoding. This also
	// rejects missing fields, duplicate JSON keys and data the parser discarded.
	if !bytes.Equal(record.Payload, normalized) {
		return nil, nil, errCanonicalWikiMapPayload
	}
	batch := make([]common.Chunk, len(b.members))
	for i, member := range b.members {
		batch[i].ID = member.ChunkID
	}
	byChunk := splitWikiExtractByChunk(extract, batch)
	versions := make([]wikiMapChunkVersion, len(batch))
	extracts := make([]wikiExtract, len(batch))
	prefix := record.BatchKey + wikiMapHash(string(record.Payload))
	for i, member := range b.members {
		versions[i] = wikiMapChunkVersion{
			key: wikiMapHash(prefix + strconv.Itoa(i)), contentHash: member.ContentHash,
		}
		extracts[i] = byChunk[member.ChunkID]
	}
	return versions, extracts, nil
}
