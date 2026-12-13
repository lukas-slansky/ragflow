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

package entity

import "time"

// WikiMapBatch is one immutable, complete MAP extraction and its ordered manifest.
type WikiMapBatch struct {
	BatchKey            string    `gorm:"primaryKey;size:64;not null"`
	TenantID            string    `gorm:"size:32;not null;index:idx_wiki_map_batch_owner,priority:1"`
	DatasetID           string    `gorm:"size:32;not null;index:idx_wiki_map_batch_owner,priority:2"`
	DocumentID          string    `gorm:"size:32;not null;index:idx_wiki_map_batch_owner,priority:3"`
	SchemaVersion       string    `gorm:"size:32;not null"`
	PackingVersion      string    `gorm:"size:32;not null"`
	PackingBudget       int       `gorm:"not null"`
	TemplateFingerprint string    `gorm:"size:64;not null"`
	LLMFingerprint      string    `gorm:"size:64;not null"`
	MemberCount         int       `gorm:"not null"`
	Payload             []byte    `gorm:"not null"`
	PayloadSHA256       string    `gorm:"column:payload_sha256;size:64;not null"`
	PayloadBytes        int       `gorm:"not null"`
	CreatedAt           time.Time `gorm:"not null"`
}

func (WikiMapBatch) TableName() string {
	return "wiki_map_batch"
}

// WikiMapOwner identifies one lifetime of a document's canonical cache.
// Reclamation removes this row in the same transaction as the batches.
type WikiMapOwner struct {
	TenantID   string `gorm:"primaryKey;size:32;not null"`
	DatasetID  string `gorm:"primaryKey;size:32;not null"`
	DocumentID string `gorm:"primaryKey;size:32;not null"`
	Generation string `gorm:"size:32;not null"`
}

func (WikiMapOwner) TableName() string { return "wiki_map_owner" }
