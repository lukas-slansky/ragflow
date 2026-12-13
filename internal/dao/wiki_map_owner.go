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

package dao

import (
	"errors"
	"slices"

	"gorm.io/gorm"
	"gorm.io/gorm/clause"
	"gorm.io/gorm/logger"

	"ragflow/internal/entity"
)

// ErrWikiMapOwner reports a missing, mismatched or expired cache owner.
var ErrWikiMapOwner = errors.New("wiki MAP: owner no longer exists in scope")

// LockWikiMapOwners serializes cache admission, insertion and reclamation.
// The caller must own the transaction. An empty document list locks the
// dataset alone, which excludes all writers for a dataset-wide deletion.
func LockWikiMapOwners(tx *gorm.DB, tenantID, datasetID string, docIDs []string) error {
	if _, ok := tx.Statement.ConnPool.(gorm.TxCommitter); !ok {
		return errors.New("wiki MAP: owner lock requires a transaction")
	}
	tx = tx.Session(&gorm.Session{Logger: logger.Discard})
	switch tx.Dialector.Name() {
	case "sqlite":
		if err := tx.Exec("UPDATE wiki_map_batch SET batch_key = batch_key WHERE 1 = 0").Error; err != nil {
			return err
		}
	case "mysql", "postgres":
	default:
		return errors.New("wiki MAP: unsupported metadata dialect")
	}
	lock := clause.Locking{Strength: "UPDATE"}
	var dataset entity.Knowledgebase
	err := tx.Clauses(lock).Select("id", "tenant_id").Take(&dataset, "id = ?", datasetID).Error
	if errors.Is(err, gorm.ErrRecordNotFound) || (err == nil && (dataset.TenantID != tenantID || dataset.ID != datasetID)) {
		return ErrWikiMapOwner
	}
	if err != nil {
		return err
	}
	if len(docIDs) == 0 {
		return nil
	}
	var docs []entity.Document
	if err := tx.Clauses(lock).Select("id", "kb_id").Where("id IN ?", docIDs).Order("id").Find(&docs).Error; err != nil {
		return err
	}
	if len(docs) == 0 && len(docIDs) == 1 {
		return gorm.ErrRecordNotFound
	}
	// SQL collation can differ from Go ordering and equality.
	want := make(map[string]bool, len(docIDs))
	for _, id := range docIDs {
		want[id] = true
	}
	for _, doc := range docs {
		if doc.KbID != datasetID || !want[doc.ID] {
			return ErrWikiMapOwner
		}
		delete(want, doc.ID)
	}
	if len(want) != 0 {
		return ErrWikiMapOwner
	}
	return nil
}

// ReclaimWikiMapBatches removes both payloads and admission tokens even when
// canonical inference is disabled. Pass nil for a whole dataset. Call in the
// same transaction as the hard delete, before locking tasks or deleting owners.
func ReclaimWikiMapBatches(tx *gorm.DB, tenantID, datasetID string, docIDs []string) error {
	if docIDs != nil {
		for ids := range slices.Chunk(docIDs, 1000) {
			if err := reclaimWikiMapBatches(tx, tenantID, datasetID, ids); err != nil {
				return err
			}
		}
		return nil
	}
	return reclaimWikiMapBatches(tx, tenantID, datasetID, nil)
}

func reclaimWikiMapBatches(tx *gorm.DB, tenantID, datasetID string, docIDs []string) error {
	tx = tx.Session(&gorm.Session{Logger: logger.Discard})
	if err := LockWikiMapOwners(tx, tenantID, datasetID, docIDs); err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil
		}
		if errors.Is(err, ErrWikiMapOwner) {
			return err
		}
		return errors.New("wiki MAP: could not lock cache owners")
	}
	for _, table := range []any{&entity.WikiMapBatch{}, &entity.WikiMapOwner{}} {
		q := tx.Where("tenant_id = ? AND dataset_id = ?", tenantID, datasetID)
		if docIDs != nil {
			q = q.Where("document_id IN ?", docIDs)
		}
		if q.Delete(table).Error != nil {
			return errors.New("wiki MAP: could not reclaim cache")
		}
	}
	return nil
}
