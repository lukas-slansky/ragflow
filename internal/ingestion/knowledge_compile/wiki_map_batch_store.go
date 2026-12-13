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

package knowledge_compile

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql/driver"
	"encoding/hex"
	"errors"
	"strings"
	"time"

	"github.com/go-sql-driver/mysql"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"

	"ragflow/internal/common"
	"ragflow/internal/dao"
	"ragflow/internal/entity"
	kc "ragflow/internal/ingestion/component/knowledge_compiler/common"
)

const wikiMapBatchStorageTimeout = 10 * time.Second

var (
	errWikiMapBatchInvalid = errors.New("wiki MAP batch: invalid key or metadata")
	errWikiMapBatchSize    = errors.New("wiki MAP batch: payload must be between 1 byte and 1 MiB")
	errWikiMapBatchOwner   = dao.ErrWikiMapOwner
	errWikiMapBatchLookup  = errors.New("wiki MAP batch: canonical lookup failed")
	errWikiMapBatchWrite   = errors.New("wiki MAP batch: canonical write could not be confirmed")
)

type wikiMapBatchStore struct {
	db    *gorm.DB
	owner entity.WikiMapOwner
}

// OpenWikiMapBatchStore pins a lifetime before inference. Only admission can
// mint a token. Jobs, retries and reconciliation always use the pinned value.
func OpenWikiMapBatchStore(ctx context.Context, db *gorm.DB, tenantID, datasetID, documentID string) (kc.WikiMapBatchStore, error) {
	if db == nil || !validWikiMapBatchLabel(tenantID) || !validWikiMapBatchLabel(datasetID) || !validWikiMapBatchLabel(documentID) {
		return nil, errWikiMapBatchInvalid
	}
	if _, inTransaction := db.Statement.ConnPool.(gorm.TxCommitter); inTransaction {
		return nil, errWikiMapBatchWrite
	}
	ctx, cancel := context.WithTimeout(ctx, wikiMapBatchStorageTimeout)
	defer cancel()
	s := &wikiMapBatchStore{db: db.Session(&gorm.Session{Logger: logger.Discard})}
	err := s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if err := dao.LockWikiMapOwners(tx, tenantID, datasetID, []string{documentID}); err != nil {
			if errors.Is(err, gorm.ErrRecordNotFound) {
				return errWikiMapBatchOwner
			}
			return err
		}
		// Do not adopt unowned payloads if lifecycle metadata was lost.
		var keys []string
		if err := tx.Model(&entity.WikiMapBatch{}).Where("tenant_id = ? AND dataset_id = ? AND document_id = ?", tenantID, datasetID, documentID).Limit(1).Pluck("batch_key", &keys).Error; err != nil {
			return err
		}
		err := tx.Take(&s.owner, "tenant_id = ? AND dataset_id = ? AND document_id = ?", tenantID, datasetID, documentID).Error
		if errors.Is(err, gorm.ErrRecordNotFound) {
			if len(keys) > 0 {
				return kc.ErrWikiMapBatchIntegrity
			}
			s.owner = entity.WikiMapOwner{TenantID: tenantID, DatasetID: datasetID, DocumentID: documentID, Generation: common.GenerateUUID()}
			return tx.Create(&s.owner).Error
		}
		if err != nil {
			return err
		}
		if s.owner.TenantID != tenantID || s.owner.DatasetID != datasetID || s.owner.DocumentID != documentID || len(s.owner.Generation) != 32 {
			return errWikiMapBatchOwner
		}
		return nil
	})
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	if errors.Is(err, errWikiMapBatchOwner) || errors.Is(err, kc.ErrWikiMapBatchIntegrity) {
		return nil, err
	}
	if err != nil {
		return nil, errWikiMapBatchWrite
	}
	return s, nil
}

func (s *wikiMapBatchStore) owns(key kc.WikiMapBatchKey) bool {
	return s.owner.TenantID == key.TenantID && s.owner.DatasetID == key.DatasetID && s.owner.DocumentID == key.DocumentID
}

func (s *wikiMapBatchStore) Get(ctx context.Context, key kc.WikiMapBatchKey) (*kc.WikiMapBatch, error) {
	ctx, cancel := context.WithTimeout(ctx, wikiMapBatchStorageTimeout)
	defer cancel()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if !validWikiMapBatchKey(key) {
		return nil, errWikiMapBatchInvalid
	}
	if s.db == nil {
		return nil, errWikiMapBatchLookup
	}
	batch, err := s.load(ctx, key)
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	if err != nil && !errors.Is(err, kc.ErrWikiMapBatchIntegrity) {
		return nil, errWikiMapBatchLookup
	}
	return batch, err
}

func (s *wikiMapBatchStore) load(ctx context.Context, key kc.WikiMapBatchKey) (*kc.WikiMapBatch, error) {
	if !s.owns(key) {
		return nil, nil
	}
	var row entity.WikiMapBatch
	err := s.db.WithContext(ctx).
		Where("batch_key = ? AND tenant_id = ? AND dataset_id = ? AND document_id = ?",
			key.BatchKey, key.TenantID, key.DatasetID, key.DocumentID).
		Where(`EXISTS (SELECT 1 FROM document d JOIN knowledgebase k ON k.id = d.kb_id
			WHERE d.id = wiki_map_batch.document_id AND k.id = wiki_map_batch.dataset_id
			AND k.tenant_id = wiki_map_batch.tenant_id)`).
		Where(`EXISTS (SELECT 1 FROM wiki_map_owner o WHERE o.document_id = wiki_map_batch.document_id AND o.tenant_id = wiki_map_batch.tenant_id AND o.dataset_id = wiki_map_batch.dataset_id AND o.generation = ?)`, s.owner.Generation).
		Take(&row).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	batch := &kc.WikiMapBatch{
		WikiMapBatchKey: kc.WikiMapBatchKey{
			BatchKey: row.BatchKey, TenantID: row.TenantID, DatasetID: row.DatasetID, DocumentID: row.DocumentID,
		},
		SchemaVersion: row.SchemaVersion, PackingVersion: row.PackingVersion, PackingBudget: row.PackingBudget,
		TemplateFingerprint: row.TemplateFingerprint, LLMFingerprint: row.LLMFingerprint,
		MemberCount: row.MemberCount, Payload: row.Payload,
	}
	// Some metadata installations use case-insensitive SQL collations.
	if batch.WikiMapBatchKey != key {
		return nil, nil
	}
	if !validWikiMapBatchMetadata(*batch) || !validWikiMapBatchSize(row.Payload) ||
		len(row.Payload) != row.PayloadBytes || wikiMapBatchChecksum(row.Payload) != row.PayloadSHA256 {
		return nil, kc.ErrWikiMapBatchIntegrity
	}
	return batch, nil
}

func (s *wikiMapBatchStore) CreateOrGet(ctx context.Context, candidate kc.WikiMapBatch) (*kc.WikiMapBatch, kc.WikiMapBatchWriteOutcome, error) {
	return s.createOrGet(ctx, candidate, s.insert)
}

func (s *wikiMapBatchStore) createOrGet(ctx context.Context, candidate kc.WikiMapBatch, insert func(context.Context, *entity.WikiMapBatch) error) (*kc.WikiMapBatch, kc.WikiMapBatchWriteOutcome, error) {
	ctx, cancel := context.WithTimeout(ctx, wikiMapBatchStorageTimeout)
	defer cancel()
	if err := ctx.Err(); err != nil {
		return nil, "", err
	}
	if !validWikiMapBatchMetadata(candidate) {
		return nil, "", errWikiMapBatchInvalid
	}
	if !validWikiMapBatchSize(candidate.Payload) {
		return nil, "", errWikiMapBatchSize
	}
	if s.db == nil {
		return nil, "", errWikiMapBatchWrite
	}
	if !s.owns(candidate.WikiMapBatchKey) {
		return nil, "", errWikiMapBatchOwner
	}
	candidate.Payload = bytes.Clone(candidate.Payload)
	row := entity.WikiMapBatch{
		BatchKey: candidate.BatchKey, TenantID: candidate.TenantID,
		DatasetID: candidate.DatasetID, DocumentID: candidate.DocumentID,
		SchemaVersion: candidate.SchemaVersion, PackingVersion: candidate.PackingVersion, PackingBudget: candidate.PackingBudget,
		TemplateFingerprint: candidate.TemplateFingerprint, LLMFingerprint: candidate.LLMFingerprint,
		MemberCount: candidate.MemberCount, Payload: candidate.Payload,
		PayloadBytes: len(candidate.Payload), PayloadSHA256: wikiMapBatchChecksum(candidate.Payload),
		CreatedAt: time.Now().UTC(),
	}
	var winner *kc.WikiMapBatch
	var outcome kc.WikiMapBatchWriteOutcome
	err := dao.RetryWrite(ctx, func() error {
		if err := ctx.Err(); err != nil {
			return err
		}
		writeErr := insert(ctx, &row)
		if writeErr == nil {
			winner, outcome = &candidate, kc.WikiMapBatchCreated
			return nil
		}
		if ctx.Err() != nil || errors.Is(writeErr, errWikiMapBatchOwner) {
			return writeErr
		}
		// The transaction has finished. A fresh scoped read can observe the
		// winning insert even if this connection lost its commit response.
		existing, err := s.load(ctx, candidate.WikiMapBatchKey)
		if err != nil {
			return wikiMapBatchRetryError(err)
		}
		if existing == nil {
			return wikiMapBatchRetryError(writeErr)
		}
		if existing.SchemaVersion != candidate.SchemaVersion || existing.PackingVersion != candidate.PackingVersion ||
			existing.PackingBudget != candidate.PackingBudget || existing.MemberCount != candidate.MemberCount ||
			existing.TemplateFingerprint != candidate.TemplateFingerprint || existing.LLMFingerprint != candidate.LLMFingerprint {
			return kc.ErrWikiMapBatchIntegrity
		}
		winner, outcome = existing, kc.WikiMapBatchRecovered
		if dao.IsDuplicateKeyErr(writeErr) {
			outcome = kc.WikiMapBatchReused
		}
		return nil
	})
	if ctx.Err() != nil {
		return nil, "", ctx.Err()
	}
	switch {
	case err == nil:
		return winner, outcome, nil
	case errors.Is(err, errWikiMapBatchOwner), errors.Is(err, kc.ErrWikiMapBatchIntegrity):
		return nil, "", err
	default:
		return nil, "", errWikiMapBatchWrite
	}
}

// RetryWrite handles connection loss reported through database/sql. Map the
// dialect-specific equivalents to the same bounded retry, after reading the
// canonical row and before a possible replay of the immutable insert.
func wikiMapBatchRetryError(err error) error {
	if errors.Is(err, mysql.ErrInvalidConn) {
		return driver.ErrBadConn
	}
	var sqlState interface{ SQLState() string }
	if errors.As(err, &sqlState) {
		state := sqlState.SQLState()
		if strings.HasPrefix(state, "08") || state == "40001" || state == "40P01" {
			return driver.ErrBadConn
		}
	}
	return err
}

func (s *wikiMapBatchStore) insert(ctx context.Context, row *entity.WikiMapBatch) error {
	return s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if err := dao.LockWikiMapOwners(tx, row.TenantID, row.DatasetID, []string{row.DocumentID}); err != nil {
			if errors.Is(err, gorm.ErrRecordNotFound) {
				return errWikiMapBatchOwner
			}
			return err
		}
		var owner entity.WikiMapOwner
		err := tx.Take(&owner, "tenant_id = ? AND dataset_id = ? AND document_id = ?", row.TenantID, row.DatasetID, row.DocumentID).Error
		if errors.Is(err, gorm.ErrRecordNotFound) || (err == nil && owner != s.owner) {
			return errWikiMapBatchOwner
		}
		if err != nil {
			return err
		}
		return tx.Create(row).Error
	})
}

func validWikiMapBatchKey(key kc.WikiMapBatchKey) bool {
	return validWikiMapBatchDigest(key.BatchKey) && validWikiMapBatchLabel(key.TenantID) &&
		validWikiMapBatchLabel(key.DatasetID) && validWikiMapBatchLabel(key.DocumentID)
}

func validWikiMapBatchMetadata(batch kc.WikiMapBatch) bool {
	return validWikiMapBatchKey(batch.WikiMapBatchKey) && validWikiMapBatchLabel(batch.SchemaVersion) &&
		validWikiMapBatchLabel(batch.PackingVersion) && batch.PackingBudget > 0 && batch.MemberCount > 0 &&
		validWikiMapBatchDigest(batch.TemplateFingerprint) && validWikiMapBatchDigest(batch.LLMFingerprint)
}

func validWikiMapBatchLabel(value string) bool {
	return value != "" && len(value) <= 32 && strings.TrimSpace(value) == value
}

func validWikiMapBatchDigest(value string) bool {
	if len(value) != sha256.Size*2 {
		return false
	}
	for i := range len(value) {
		c := value[i]
		if !(c >= '0' && c <= '9' || c >= 'a' && c <= 'f') {
			return false
		}
	}
	return true
}

func validWikiMapBatchSize(payload []byte) bool {
	return len(payload) > 0 && len(payload) <= kc.MaxWikiMapBatchPayloadBytes
}

func wikiMapBatchChecksum(payload []byte) string {
	sum := sha256.Sum256(payload)
	return hex.EncodeToString(sum[:])
}
