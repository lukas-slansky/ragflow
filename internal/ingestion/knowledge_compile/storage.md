# Knowledge compilation storage

## Scheduling queues

`knowledge_compile_docs` stores one scheduling row per dataset, including its
lease, lifecycle state, progress, and diagnostics. Events live in two tables:

- `knowledge_compile_docs_backlog`: events waiting to be claimed.
- `knowledge_compile_docs_inflight`: events claimed by a worker.

Both tables contain `dataset_id`, `doc_id`, `queue_position`, `event_type`,
`variants`, and `task_types`. They have no `id`, primary key, or unique
constraint. Duplicate events are retained. A non-unique index on
`(dataset_id, queue_position)` supports ordered batch reads. Routing metadata
is stored as JSON arrays in `variants` and `task_types`.

Publish, claim, acknowledgment, and recovery lock the parent dataset row and
change queue rows in the same transaction. Positions preserve append order;
recovery appends inflight events after the existing backlog. The dataset lease
and claim token continue to control worker ownership. NATS only wakes workers.

For an existing database, stop all services that publish or consume compilation
events, then run `bin/ragflow_server --migrate` before restarting them. The
migration copies each dataset's JSON queues into ordered rows, retains
duplicates and routing metadata, and drops `backlog_doc_ids` and
`inflight_doc_ids`. An interrupted migration can be rerun while services remain
stopped. Server startup rejects a database that still has either source column.

## Compiled products

`compile_kwd` identifies the producing knowledge compilation kind. New rows use
`graph`, `mind_map`, `page_index`, `tree`, `timeline`, or `wiki`. The existing
session kinds remain `session_graph` and `session_essence`.

`type_kwd` identifies the row's role:

| Compilation | Roles |
| --- | --- |
| Graph, mind map, page index | `entity`, `relation`, `kg_build_meta` |
| Tree | Existing entity/relation roles; root/summary metadata remains in `raptor_kwd` |
| Navigation from tree/page index | `nav_doc`, `nav_cluster` |
| Wiki | `wiki_page`, `wiki_section`, `wiki_entity`, `wiki_relation`, `wiki_contribution_state`, `wiki_map_active`, `wiki_map_extract` |

Wiki page categories such as `concept`, `entity`, and `topic` are stored in
`entity_type_kwd`. Inferred structure extraction types such as `list`, `set`,
and `hypergraph` guide extraction but are not persisted. Compilation products do
not write `extra`.

New writes omit `compilation_template_kind_kwd` and `page_type_kwd`.
Their engine columns remain available for reading existing data.

Navigation document leaves retain the source compilation kind. Topic clusters
retain the kind of the compilation that created them; clusters can contain
documents compiled by both tree and page index. Navigation selection uses the
row role, so these clusters remain accessible across both kinds. Navigation
rows remain hidden from ordinary retrieval with `available_int=0`.

Elasticsearch and Infinity translate compilation predicates into one query
covering both stored generations. For example, selecting the `wiki_page` role
matches either `(compile_kwd=wiki AND type_kwd=wiki_page)` or the old
`compile_kwd=wiki_page`. Compilation-kind reads prefer canonical `compile_kwd`
values on rows without the retired template-kind stamp. Stamped rows retain
their original template kind, including when their inferred type happens to
equal a canonical kind. Wiki category reads prefer `entity_type_kwd` and
otherwise read `page_type_kwd`. Tenant/dataset and document constraints remain
outside the alternative branches.

Rebuild cleanup selects navigation by role and merged structure rows by dataset
scope. It must not delete all rows sharing a compilation kind, since document
inputs and dataset outputs now use the same canonical value.

## Canonical Wiki MAP batches

The metadata database table `wiki_map_batch` can store one complete validated
extraction and its ordered source manifest per batch digest. The compiler owns
the payload format and must validate the extraction and manifest before passing
them to the store. The table stores the schema and packing versions, effective
packing budget, model and template fingerprints, and source member count.
The store verifies the encoded payload's byte count and SHA-256 on read.
The serialized manifest and extraction together are limited to 1 MiB.

Reads require the batch digest, tenant, dataset, and document. A missing row
or a missing owner in that scope is a cache miss. An integrity failure is an
error. The database primary key selects the first committed extraction.
The losing writer reads and returns the winner from the primary database.
After an ambiguous write, the store checks the primary for the committed row.
Recoverable failures allow at most three write attempts in a single bounded
operation. The parent context governs the operation, including reconciliation.
A write cancelled around commit may still have committed. A later invocation
can discover that row. The store uses a silent SQL session and returns
sanitized errors.

### Ownership and deletion

Each write locks the dataset and then the document for the duration of its
insert transaction. On SQLite, the write transaction acquires SQLite's
database-wide write lock before reading either owner. The transaction verifies
the dataset's tenant and the document's dataset. A committed metadata deletion
therefore prevents a stale worker from inserting a batch for that owner.
Document and dataset IDs must identify one lifetime and must never be reused
after hard reclamation.

When compiler integration enables writes, the reclamation paths must remove
canonical rows by tenant, dataset, and document in the same metadata transaction
as hard deletion of the owner. Acquire owner locks in dataset-then-document
order before deleting associated cache rows. The scoped ownership index also
supports deleting all canonical records for a dataset. Existing document
engine cleanup cannot remove these metadata rows.

If a later cleanup path needs to reclaim the cache while retaining the
metadata owner, it must first introduce a persistent eligibility fence or owner
generation. The insert transaction must check that fence, and reclamation
must change it and remove the rows atomically. Deleting cache rows while leaving
eligible ownership unchanged would allow an older worker to insert again.
Soft deletion and version retention need to decide when hard reclamation
is permitted before integrating the store.

Canonical execution is available through the compiler's `Deps.WikiMapBatches`
dependency. Tests inject it explicitly. The production resolver leaves it
unset, so deployments continue to use document-engine MAP storage. There is
no environment or template setting that enables canonical execution. Migration
creates an empty table and leaves historical extraction and active-state
records in place.

### Canonical identity and payload

The `canonical-batch-v1` key hashes the scope and the ordered batch members.
The scope includes the packing version and effective budget, tenant, dataset,
document, and the existing MAP template and model fingerprints. Each member
contributes fixed-width hashes of its chunk ID and effective text. The batch's
position within the compilation is excluded. Historical cache rows are outside
the canonical namespace. Active-state lineage continues to use its own key.

The payload encodes the ordered chunk IDs and content digests alongside the
complete normalized extraction. It retains multiple source references on each
item. The store records the byte count and SHA-256 separately. A read verifies
the record header, manifest, and normalized encoding before projecting the
winning extraction by chunk. Each projected version key hashes the batch key,
the exact returned payload's SHA-256, and the zero-based member ordinal.

Canonical validation accepts the existing JSON repair and missing-source
fallback. It rejects explicit unknown, conflicting, or invalid source
references before normalization. The compiler must check finish metadata
through the existing JSON chat path before passing an extraction to this
validator. An encoder error produces no canonical candidate.

### Execution and recovery

With the canonical store injected, each eligible job reads and validates its
canonical record. On a miss it uses the usual MAP inference and JSON retry
policy, validates the normalized extraction once, and calls the store before the
job returns. It uses the returned winner for all projections. Ineligible
batches run ordinary MAP without a cache write. This execution path never reads
or fills historical per-chunk MAP extract records. It still loads the prior
active snapshot for reconciliation.

The durability boundary is the canonical row's metadata transaction commit.
A hit, insert, or reconciled write can supply a batch for later runs even when
the current compilation fails. Batch results are assembled in scheduled order
only after all jobs succeed. Active evidence reconciliation then uses the
existing lineage and retraction rules. Final Wiki products and active state
follow the existing publication path after successful compilation.

| Condition | Result |
|---|---|
| Later inference, validation, storage, or compilation failure | Earlier committed batches remain reusable. Failed compilation emits no new products or active snapshot. |
| Known output length termination or invalid extraction | That batch writes no candidate. Canonical validation adds no inference retries. |
| Corrupt record or mismatched manifest | Fail closed. A corrupt cache hit does not trigger inference. A corrupt winner is never projected or replaced. |
| Ambiguous write acknowledgement | The store reconciles the same candidate under its bounded retry policy. An unresolved write fails the compilation. A later run checks for a committed record before inference. |
| Parent cancellation before persistence | No new insert is attempted once cancellation is observed. A later run may need inference. |
| Parent cancellation during or after persistence | The write uses the parent context. A commit can race cancellation, and a later run reuses a committed row. The cancelled run emits no partial output. |

Canonical jobs emit `wiki: canonical MAP batch` with `map_run_id`,
`batch_id`, `batch_index`, `stage`, and `outcome`. These IDs correlate with
the existing MAP batch and chat events. Stage values include `cache_hit`,
`extraction_completed`, `persistence_completed`, `concurrent_winner_reused`,
`ambiguous_persistence_recovered`, `persistence_failed`,
`integrity_validation_failed`, `cache_read_failed`, and
`extraction_validation_failed`. Extraction completion means validation
produced a candidate. Persistence completion means the store confirmed a
new commit and the returned canonical record passed projection checks.
An acknowledged commit can be reported even if the run returns cancelled.
The events carry no source contents, persistent identifiers, or raw errors.

Before production wiring enables writes, WCR-04D must integrate owner deletion
and cache cleanup, fence delayed workers, verify concurrent owner deletion
and canonical insertion against MySQL, and verify migration-aware rollback.
