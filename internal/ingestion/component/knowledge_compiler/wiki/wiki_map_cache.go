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
	"encoding/json"
	"fmt"
	"reflect"
	"sort"
	"strconv"
	"strings"

	ragflowcommon "ragflow/internal/common"
	"ragflow/internal/ingestion/component/knowledge_compiler/common"
)

const (
	wikiMapActiveStateSchemaVersion = "topic-path-v2"
	wikiMapCacheKeyVersion          = "batch-v1"
	wikiMapPackingVersion           = "greedy-v1"
)

type wikiMapChunkVersion struct {
	key         string
	contentHash string
}

func (p *wikiPipeline) loadPreviousMapState(templateFingerprint, llmFingerprint string) error {
	// Active-state lineage predates batch-aware cache keys and is independent
	// of the packing budget so evidence can be reconciled in either direction.
	p.activeStateKey = wikiMapHash(strings.Join([]string{
		p.tenantID, p.datasetID, p.docID, templateFingerprint, llmFingerprint,
		wikiMapActiveStateSchemaVersion, "active",
	}, "\x00"))
	p.previousActiveState = wikiMapActiveSnapshot{}
	if activeStore, ok := p.deps.WikiMapVersions.(common.WikiMapActiveStateStore); ok {
		payload, err := activeStore.GetWikiMapActiveState(p.ctx, p.tenantID, p.datasetID, p.activeStateKey)
		if err != nil {
			return fmt.Errorf("wiki: load active MAP state: %w", err)
		}
		if len(payload) > 0 {
			if err := json.Unmarshal(payload, &p.previousActiveState); err != nil {
				return fmt.Errorf("wiki: decode active MAP state: %w", err)
			}
		}
	}

	return nil
}

func splitVersionedMapChunks(chunks []common.Chunk) (cacheable, uncacheable []common.Chunk) {
	for _, chunk := range chunks {
		if strings.TrimSpace(chunk.ID) == "" {
			uncacheable = append(uncacheable, chunk)
		} else {
			cacheable = append(cacheable, chunk)
		}
	}
	return cacheable, uncacheable
}

// runVersionedMap reuses immutable per-chunk results for the same ordered
// batch inputs. The active snapshot tracks evidence at chunk granularity.
func (p *wikiPipeline) runVersionedMap(budget int) error {
	templateFingerprint, err := p.wikiMapTemplateFingerprint()
	if err != nil {
		return err
	}
	llmFingerprint := wikiMapHash(p.llmID)
	if err := p.loadPreviousMapState(templateFingerprint, llmFingerprint); err != nil {
		return err
	}

	cacheable, uncacheable := splitVersionedMapChunks(p.inputs.Chunks)
	batches, counts := common.PackBatchesWithTokenCounts(cacheable, budget, p.deps.Tokenizer)
	versions, keys := p.identifyWikiMapVersions(batches, len(cacheable), budget, templateFingerprint, llmFingerprint)
	cached, err := p.deps.WikiMapVersions.GetWikiMapVersions(p.ctx, p.tenantID, p.datasetID, keys)
	if err != nil {
		return fmt.Errorf("wiki: load MAP versions: %w", err)
	}
	extracts := make([]wikiExtract, len(cacheable))
	var missBatches [][]common.Chunk
	var missCounts, missOffsets []int
	hits := 0
	offset := 0
	for i, batch := range batches {
		needsExtraction := false
		for j, chunk := range batch {
			key := versions[offset+j].key
			payload, ok := cached[key]
			if !ok {
				needsExtraction = true
				continue
			}
			if err := json.Unmarshal(payload, &extracts[offset+j]); err != nil {
				return fmt.Errorf("wiki: decode MAP version %s for chunk %s: %w", key, chunk.ID, err)
			}
			hits++
		}
		if needsExtraction {
			missBatches = append(missBatches, batch)
			missCounts = append(missCounts, counts[i])
			missOffsets = append(missOffsets, offset)
		}
		offset += len(batch)
	}

	runID := common.NewDiagnosticID()
	logMapCache(runID, true, budget, hits, len(cacheable)-hits, len(uncacheable))
	group := mapBatchGroup{runID, "cache_miss", budget, missCounts}
	batchExtracts, err := runMapBatches(p.ctx, missBatches, p.deps.Progress.Sub(0, 6).Sub(0, 2), group, p.mapBatch)
	if err != nil {
		return err
	}
	toSave := make([]common.WikiMapVersion, 0, len(cacheable)-hits)
	for i, batch := range missBatches {
		perChunk := splitWikiExtractByChunk(batchExtracts[i], batch)
		for j, chunk := range batch {
			index := missOffsets[i] + j
			version := versions[index]
			// A partial hit still runs the complete original batch. Its existing
			// rows are authoritative; fill only missing rows for this identity.
			if _, found := cached[version.key]; found {
				continue
			}
			extract := perChunk[chunk.ID]
			payload, err := json.Marshal(extract)
			if err != nil {
				return fmt.Errorf("wiki: encode MAP version for chunk %s: %w", chunk.ID, err)
			}
			extracts[index] = extract
			toSave = append(toSave, common.WikiMapVersion{
				Key:                 version.key,
				TenantID:            p.tenantID,
				DatasetID:           p.datasetID,
				DocumentID:          p.docID,
				ChunkID:             chunk.ID,
				ContentHash:         version.contentHash,
				TemplateFingerprint: templateFingerprint,
				LLMFingerprint:      llmFingerprint,
				Payload:             payload,
			})
		}
	}
	if err := p.deps.WikiMapVersions.PutWikiMapVersions(p.ctx, toSave); err != nil {
		return fmt.Errorf("wiki: save MAP versions: %w", err)
	}

	uncacheableBatches, counts := common.PackBatchesWithTokenCounts(uncacheable, budget, p.deps.Tokenizer)
	group = mapBatchGroup{runID, "uncacheable", budget, counts}
	uncachedExtracts, err := runMapBatches(p.ctx, uncacheableBatches, p.deps.Progress.Sub(0, 6).Sub(1, 2), group, p.mapBatch)
	if err != nil {
		return err
	}

	p.trackActiveMapChanges(cacheable, versions, extracts, uncachedExtracts)
	return nil
}

// identifyWikiMapVersions keys each per-chunk row by its position within the
// exact MAP prompt batch. Moving an unchanged batch intact can reuse its rows.
func (p *wikiPipeline) identifyWikiMapVersions(batches [][]common.Chunk, chunkCount, budget int, templateFingerprint, llmFingerprint string) ([]wikiMapChunkVersion, []string) {
	scope := wikiMapHash(strings.Join([]string{
		wikiMapCacheKeyVersion, wikiMapPackingVersion, strconv.Itoa(budget),
		wikiMapHash(p.tenantID), wikiMapHash(p.datasetID), wikiMapHash(p.docID), templateFingerprint, llmFingerprint,
	}, "\x00"))
	versions := make([]wikiMapChunkVersion, 0, chunkCount)
	keys := make([]string, 0, chunkCount)
	for _, batch := range batches {
		start := len(versions)
		var identity strings.Builder
		identity.WriteString(scope)
		for _, chunk := range batch {
			contentHash := wikiMapHash(common.FirstNonEmpty(chunk.Text, chunk.Content))
			// Both digests are fixed width, so member boundaries are unambiguous.
			identity.WriteString(wikiMapHash(chunk.ID))
			identity.WriteString(contentHash)
			versions = append(versions, wikiMapChunkVersion{contentHash: contentHash})
		}
		batchKey := wikiMapHash(identity.String())
		for i := range batch {
			key := wikiMapHash(batchKey + ":" + strconv.Itoa(i))
			versions[start+i].key = key
			keys = append(keys, key)
		}
	}
	return versions, keys
}

func (p *wikiPipeline) trackActiveMapChanges(cacheable []common.Chunk, versions []wikiMapChunkVersion, extracts, uncacheableExtracts []wikiExtract) {
	p.nextActiveState = wikiMapActiveSnapshot{Chunks: make(map[string]wikiMapActiveChunk, len(cacheable))}
	for i, chunk := range cacheable {
		extract := extracts[i]
		// Keep the effective compiler mode in memory and leave cache rows immutable.
		extract.Mode = p.wikiMode()
		if wikiExtractHasContent(extract) {
			p.mapExtracts = append(p.mapExtracts, extract)
		}
		current := wikiMapActiveChunk{Key: versions[i].key, Position: i, Extract: extract}
		p.nextActiveState.Chunks[chunk.ID] = current
		previous, existed := p.previousActiveState.Chunks[chunk.ID]
		if !existed || previous.Key != current.Key || previous.Position != current.Position ||
			!reflect.DeepEqual(previous.Extract, current.Extract) {
			p.mapChanged = true
			p.addAffectedExtractTerms(previous.Extract)
			p.addAffectedExtractTerms(extract)
		}
	}
	for chunkID, previous := range p.previousActiveState.Chunks {
		if _, active := p.nextActiveState.Chunks[chunkID]; active {
			continue
		}
		p.mapChanged = true
		p.addAffectedExtractTerms(previous.Extract)
	}
	p.mapExtracts = append(p.mapExtracts, uncacheableExtracts...)
	// Retain the terms needed to retract ID-less evidence when it disappears.
	// These are reconciliation hints and never participate in cache lookups.
	if len(uncacheableExtracts) > 0 || len(p.previousActiveState.UncacheableTerms) > 0 {
		p.mapChanged = true
		terms := make(map[string]struct{})
		for _, extract := range uncacheableExtracts {
			addWikiExtractTerms(terms, extract)
		}
		p.nextActiveState.UncacheableTerms = sortedStringSet(terms)
		if p.affectedTerms == nil {
			p.affectedTerms = make(map[string]struct{})
		}
		for term := range terms {
			p.affectedTerms[term] = struct{}{}
		}
		for _, term := range p.previousActiveState.UncacheableTerms {
			p.affectedTerms[term] = struct{}{}
		}
	}
}

func wikiExtractHasContent(extract wikiExtract) bool {
	return len(extract.Entities) > 0 || len(extract.Concepts) > 0 || len(extract.Claims) > 0 || len(extract.Relations) > 0 || len(extract.Topics) > 0
}

func (p *wikiPipeline) wikiMapTemplateFingerprint() (string, error) {
	mapConfig := p.param.TemplateConfig
	if configured, ok := p.inputs.VariantSpecific["parser_config"].(map[string]any); ok {
		mapConfig = configured
	}
	// Existing MAP results used generic defaults for canonical claim fields.
	// Refresh only configurations whose claim guidance now renders differently.
	claimGuidanceFormat := ""
	claimFields := wikiTemplateFields(mapConfig, "claim")
	if wikiJoinFields(claimFields, "statement", "\n") != "" || wikiJoinFields(claimFields, "subject", "\n") != "" {
		claimGuidanceFormat = "statement-subject-v1"
	}
	typeGuidanceFormat := ""
	typeGuidanceLanguage := ""
	if len(wikiTemplateFields(mapConfig, "entity")) > 0 || len(wikiTemplateFields(mapConfig, "relation")) > 0 {
		typeGuidanceFormat = "type-description-rule-v1"
		if normalized := normalizeWikiGuidanceLanguage(p.param.Language); normalized != p.param.Language {
			typeGuidanceLanguage = normalized
		}
	}
	payload, err := json.Marshal(struct {
		TemplateID           string         `json:"template_id"`
		TemplateConfig       map[string]any `json:"template_config"`
		Language             string         `json:"language"`
		SystemPrompt         string         `json:"system_prompt"`
		UserTemplate         string         `json:"user_template"`
		ClaimGuidanceFormat  string         `json:"claim_guidance_format,omitempty"`
		TypeGuidanceFormat   string         `json:"type_guidance_format,omitempty"`
		TypeGuidanceLanguage string         `json:"type_guidance_language,omitempty"`
	}{
		TemplateID:           p.param.TemplateID,
		TemplateConfig:       mapConfig,
		Language:             p.param.Language,
		SystemPrompt:         wikiMapSystem,
		UserTemplate:         wikiMapUserTemplate,
		ClaimGuidanceFormat:  claimGuidanceFormat,
		TypeGuidanceFormat:   typeGuidanceFormat,
		TypeGuidanceLanguage: typeGuidanceLanguage,
	})
	if err != nil {
		return "", fmt.Errorf("wiki: fingerprint MAP template: %w", err)
	}
	return wikiMapHash(string(payload)), nil
}

func wikiMapHash(value string) string {
	return ragflowcommon.SHA256Hex(value)
}

func splitWikiExtractByChunk(extract wikiExtract, batch []common.Chunk) map[string]wikiExtract {
	out := make(map[string]wikiExtract, len(batch))
	known := make(map[string]struct{}, len(batch))
	for _, chunk := range batch {
		if chunk.ID != "" {
			known[chunk.ID] = struct{}{}
			out[chunk.ID] = wikiExtract{}
		}
	}

	for _, entity := range extract.Entities {
		for _, chunkID := range wikiMapItemChunkIDs(entity.SourceChunkIDs, known) {
			part := out[chunkID]
			entityCopy := entity
			entityCopy.SourceChunkIDs = []string{chunkID}
			part.Entities = append(part.Entities, entityCopy)
			out[chunkID] = part
		}
	}
	for _, concept := range extract.Concepts {
		for _, chunkID := range wikiMapItemChunkIDs(concept.SourceChunkIDs, known) {
			part := out[chunkID]
			conceptCopy := concept
			conceptCopy.SourceChunkIDs = []string{chunkID}
			part.Concepts = append(part.Concepts, conceptCopy)
			out[chunkID] = part
		}
	}
	for _, claim := range extract.Claims {
		for _, chunkID := range wikiMapItemChunkIDs(claim.SourceChunkIDs, known) {
			part := out[chunkID]
			claimCopy := claim
			claimCopy.SourceChunkIDs = []string{chunkID}
			part.Claims = append(part.Claims, claimCopy)
			out[chunkID] = part
		}
	}
	for _, relation := range extract.Relations {
		for _, chunkID := range wikiMapItemChunkIDs(relation.SourceChunkIDs, known) {
			part := out[chunkID]
			relationCopy := relation
			relationCopy.SourceChunkIDs = []string{chunkID}
			part.Relations = append(part.Relations, relationCopy)
			out[chunkID] = part
		}
	}
	for _, topic := range extract.Topics {
		for _, chunkID := range wikiMapItemChunkIDs(topic.SourceChunkIDs, known) {
			part := out[chunkID]
			topicCopy := topic
			topicCopy.SourceChunkIDs = []string{chunkID}
			part.Topics = append(part.Topics, topicCopy)
			out[chunkID] = part
		}
	}
	return out
}

func wikiMapItemChunkIDs(sourceChunkIDs []string, known map[string]struct{}) []string {
	if len(sourceChunkIDs) == 0 {
		out := make([]string, 0, len(known))
		for chunkID := range known {
			out = append(out, chunkID)
		}
		sort.Strings(out)
		return out
	}
	out := make([]string, 0, len(sourceChunkIDs))
	seen := make(map[string]struct{}, len(sourceChunkIDs))
	for _, chunkID := range sourceChunkIDs {
		if _, ok := known[chunkID]; !ok {
			continue
		}
		if _, duplicate := seen[chunkID]; duplicate {
			continue
		}
		seen[chunkID] = struct{}{}
		out = append(out, chunkID)
	}
	return out
}
