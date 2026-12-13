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
	"context"
	"errors"

	"go.uber.org/zap"

	appcommon "ragflow/internal/common"
	"ragflow/internal/ingestion/component/knowledge_compiler/common"
)

var (
	errCanonicalMapRead    = errors.New("wiki: canonical MAP lookup failed")
	errCanonicalMapPersist = errors.New("wiki: canonical MAP persistence failed")
)

type canonicalMapResult struct {
	versions []wikiMapChunkVersion
	extracts []wikiExtract
}

func (p *wikiPipeline) runCanonicalMap(budget int) error {
	stable, unstable := splitVersionedMapChunks(p.inputs.Chunks)
	batches, counts := common.PackBatchesWithTokenCounts(stable, budget, p.deps.Tokenizer)
	uncachedBatches, uncachedCounts := common.PackBatchesWithTokenCounts(unstable, budget, p.deps.Tokenizer)
	batches = append(batches, uncachedBatches...)
	counts = append(counts, uncachedCounts...)
	identities, err := p.identifyCanonicalMapBatches(batches, budget)
	if err != nil {
		return err
	}
	templateFingerprint, err := p.wikiMapTemplateFingerprint()
	if err != nil {
		return err
	}
	if err := p.loadPreviousMapState(templateFingerprint, wikiMapHash(p.llmID)); err != nil {
		if err := p.ctx.Err(); err != nil {
			return err
		}
		return errors.New("wiki: previous MAP active state could not be loaded")
	}

	group := mapBatchGroup{common.NewDiagnosticID(), "canonical", budget, counts}
	results, err := runMapBatches(p.ctx, batches, p.deps.Progress.Sub(0, 6), group,
		func(ctx context.Context, job mapBatchJob) (canonicalMapResult, error) {
			identity := identities[job.index]
			if identity == nil {
				extract, err := p.mapBatch(ctx, job)
				if err != nil {
					return canonicalMapResult{}, err
				}
				if err := ctx.Err(); err != nil {
					return canonicalMapResult{}, err
				}
				return canonicalMapResult{extracts: []wikiExtract{extract}}, nil
			}
			return p.runCanonicalMapBatch(ctx, group.runID, job, identity)
		})
	if err != nil {
		return err
	}
	if err := p.ctx.Err(); err != nil {
		return err
	}

	// Publish working MAP evidence only after every job succeeds. Individual
	// storage commits are independent and already reusable after a run failure.
	var cacheable []common.Chunk
	var versions []wikiMapChunkVersion
	var extracts, uncached []wikiExtract
	for i, result := range results {
		if identities[i] == nil {
			uncached = append(uncached, result.extracts...)
			continue
		}
		cacheable = append(cacheable, batches[i]...)
		versions = append(versions, result.versions...)
		extracts = append(extracts, result.extracts...)
	}
	p.trackActiveMapChanges(cacheable, versions, extracts, uncached)
	return nil
}

func (p *wikiPipeline) runCanonicalMapBatch(ctx context.Context, runID uint64, job mapBatchJob, identity *canonicalWikiMapBatch) (canonicalMapResult, error) {
	report := func(stage string, err error) {
		appcommon.Info("wiki: canonical MAP batch",
			zap.Uint64("map_run_id", runID), zap.Uint64("batch_id", job.id),
			zap.Int("batch_index", job.index+1), zap.String("stage", stage),
			zap.String("outcome", common.DiagnosticOutcome(ctx, err)))
	}
	project := func(record common.WikiMapBatch) (canonicalMapResult, error) {
		versions, extracts, err := identity.projectExtraction(record)
		if err != nil {
			report("integrity_validation_failed", err)
			return canonicalMapResult{}, common.ErrWikiMapBatchIntegrity
		}
		return canonicalMapResult{versions: versions, extracts: extracts}, nil
	}

	store := p.deps.WikiMapBatches
	existing, err := store.Get(ctx, identity.header.WikiMapBatchKey)
	if err != nil {
		return canonicalMapResult{}, reportCanonicalStoreError(ctx, report, "cache_read_failed", errCanonicalMapRead, err)
	}
	if err := ctx.Err(); err != nil {
		return canonicalMapResult{}, err
	}
	if existing != nil {
		result, err := project(*existing)
		if err != nil {
			return canonicalMapResult{}, err
		}
		if err := ctx.Err(); err != nil {
			return canonicalMapResult{}, err
		}
		report("cache_hit", nil)
		return result, nil
	}

	raw, err := p.requestMapExtraction(ctx, job.chunks)
	if err != nil {
		return canonicalMapResult{}, err
	}
	if err := ctx.Err(); err != nil {
		return canonicalMapResult{}, err
	}
	candidate, err := identity.encodeExtraction(raw)
	if err != nil {
		report("extraction_validation_failed", err)
		return canonicalMapResult{}, err
	}
	report("extraction_completed", nil)
	if err := ctx.Err(); err != nil {
		return canonicalMapResult{}, err
	}

	winner, outcome, err := store.CreateOrGet(ctx, candidate)
	if err != nil {
		return canonicalMapResult{}, reportCanonicalStoreError(ctx, report, "persistence_failed", errCanonicalMapPersist, err)
	}
	if winner == nil {
		report("integrity_validation_failed", common.ErrWikiMapBatchIntegrity)
		return canonicalMapResult{}, common.ErrWikiMapBatchIntegrity
	}
	result, err := project(*winner)
	if err != nil {
		return canonicalMapResult{}, err
	}
	switch outcome {
	case common.WikiMapBatchCreated:
		report("persistence_completed", nil)
	case common.WikiMapBatchReused:
		report("concurrent_winner_reused", nil)
	case common.WikiMapBatchRecovered:
		report("ambiguous_persistence_recovered", nil)
	default:
		report("persistence_failed", errCanonicalMapPersist)
		return canonicalMapResult{}, errCanonicalMapPersist
	}
	// A confirmed commit remains durable if the parent cancels as its
	// acknowledgement arrives. Record that outcome before discarding work
	// for the cancelled compilation.
	if err := ctx.Err(); err != nil {
		return canonicalMapResult{}, err
	}
	return result, nil
}

func reportCanonicalStoreError(ctx context.Context, report func(string, error), stage string, sanitized, err error) error {
	if ctx.Err() != nil {
		sanitized = ctx.Err()
	} else if errors.Is(err, common.ErrWikiMapBatchIntegrity) {
		stage = "integrity_validation_failed"
		sanitized = common.ErrWikiMapBatchIntegrity
	}
	report(stage, sanitized)
	return sanitized
}
