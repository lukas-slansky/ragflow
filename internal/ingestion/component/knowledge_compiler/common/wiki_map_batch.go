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

package common

import (
	"context"
	"errors"
)

// MaxWikiMapBatchPayloadBytes limits the serialized manifest and extraction together.
const MaxWikiMapBatchPayloadBytes = 1 << 20

// ErrWikiMapBatchIntegrity indicates that a canonical record failed verification.
var ErrWikiMapBatchIntegrity = errors.New("wiki MAP batch: canonical record failed integrity verification")

// WikiMapBatchKey scopes a batch digest to its actual metadata owner.
type WikiMapBatchKey struct {
	BatchKey   string
	TenantID   string
	DatasetID  string
	DocumentID string
}

// WikiMapBatch holds the complete, validated extraction and ordered manifest
// encoded by the Wiki compiler. Storage verifies the bytes without decoding
// the variant-owned format.
type WikiMapBatch struct {
	WikiMapBatchKey
	SchemaVersion       string
	PackingVersion      string
	PackingBudget       int
	TemplateFingerprint string
	LLMFingerprint      string
	MemberCount         int
	Payload             []byte
}

type WikiMapBatchWriteOutcome string

const (
	WikiMapBatchCreated   WikiMapBatchWriteOutcome = "created"
	WikiMapBatchReused    WikiMapBatchWriteOutcome = "reused"
	WikiMapBatchRecovered WikiMapBatchWriteOutcome = "recovered"
)

// WikiMapBatchStore uses the authoritative metadata database. Get returns
// (nil, nil) for an absent batch in the given scope. CreateOrGet returns the
// validated canonical winner, which can differ from the proposed payload.
// The caller must pass a validated candidate and use the winner for all
// downstream work. Neither operation publishes active knowledge.
type WikiMapBatchStore interface {
	Get(ctx context.Context, key WikiMapBatchKey) (*WikiMapBatch, error)
	CreateOrGet(ctx context.Context, candidate WikiMapBatch) (*WikiMapBatch, WikiMapBatchWriteOutcome, error)
}
