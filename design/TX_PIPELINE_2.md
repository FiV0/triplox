# Triplox Transaction Pipeline (V2)

Version 0.4

## Overview

The V2 transaction pipeline removes the external `TxLog` and stores all data in one single-writer SlateDB database on S3.
This document specifies the single-database architecture from `design/NEW_INGEST_ARCHITECTURE.md`.
The database keeps only the six query indices (`EAV`, `AVE`, `AEV`, `AE`, `AV`, and `VAE`) plus `META_INDEX`.

On the single-threaded write path, one `tpx-indexer` thread ran lookups (20%), resolution (20%), key encoding (15%), and SlateDB `batch_writer` memtable inserts (36%) in sequence.
To raise throughput without adding extra persisted indices, V2 runs an overlapped four-stage pipeline across separate threads.
Worker threads prefetch keys with reusable sorted `ScanIterator` seeks and build each `WriteBatch`.
`tpx-indexer` resolves transactions in strict order against a small in-flight overlay.
A dedicated `tpx-slate-writer` thread runs SlateDB `batch_writer`.
Keeping one SlateDB database gives one transaction horizon, zero query indexer lag, and no separate `TX_LOG`.

---

## Storage Layout

The writer node acquires the S3 writer lease (a timed lock object in S3 that names one active writer) before it opens the database.
SlateDB enforces single-writer safety through `writer_epoch` fencing (a guard that stops a stale writer from committing).
The writer updates seven key prefixes in `src/codec.rs`:

| Prefix | Name | Key layout | Value | Purpose |
| --- | --- | --- | --- | --- |
| `0` | `EAV` | `[0][E][A][V][T][op]` | Empty | Canonical temporal entity history, cardinality-one lookups, `RetractEntity`, startup counters, and schema history |
| `1` | `AVE` | `[1][A][V][E][T][op]` | Empty | Attribute-value-entity temporal query index and write-path unique lookups |
| `2` | `AEV` | `[2][A][E][V][T][op]` | Empty | Attribute-entity-value temporal query index |
| `3` | `AE` | `[3][A][E]` | Empty | Atemporal additive attribute-entity candidate index |
| `4` | `AV` | `[4][A][V]` | Empty | Atemporal additive attribute-value candidate index |
| `5` | `VAE` | `[5][V][A][E][T][op]` | Empty | Unique-only temporal index kept for future graph traversals |
| `129` | `META_INDEX` | `[129][key_name]` | Encoded struct | Database version and metadata markers |

Write-path lookups read `AVE` for unique attributes and `EAV` for cardinality-one attributes and `RetractEntity`.
Each lookup groups keys by attribute or entity, sorts the keys, and reuses one `ScanIterator` per group.
Reusing one iterator initializes the SlateDB merge state and SSTable (immutable sorted table file) filters once per batch instead of once per key.
Uncommitted cardinality-one and unique changes live only in temporary hash maps inside `InFlightOverlay`.

---

## Threads and Tasks

The write path splits the four pipeline stages across dedicated threads so they overlap on separate CPU cores:

- Stage 1 collector and prefetch tasks run on shared worker threads (`tpx-rt-worker`). They drain bounded micro-batches, expand syntax, and run sorted `ScanIterator` prefetches at `DurabilityLevel::Memory`.
- Stage 2 serial resolution runs on `tpx-indexer`, a dedicated single-thread Tokio runtime. `tpx-indexer` runs only transaction resolution, `InFlightOverlay` maintenance, and metadata updates. It never runs SlateDB `batch_writer` or builds `WriteBatch` keys.
- Stage 3 key encoding runs on shared worker threads (`tpx-rt-worker`). Workers encode `EAV`, `AVE`, `AEV`, `AE`, `AV`, and `VAE` keys in parallel and build each SlateDB `WriteBatch`.
- Stage 4 ordered commit runs on `tpx-slate-writer`, a separate single-thread Tokio runtime passed to `DbBuilder::with_write_runtime`. Every `db.write_with_options` call, SlateDB `batch_writer`, and `Db::close` runs on `tpx-slate-writer`, so `Node::close` stops it last.
- `tpx-io` drives all S3 HTTP I/O (`SpawnedReqwestConnector`) so pooled HTTP connections do not tie `tpx-indexer` or `tpx-slate-writer` to another runtime.
- SlateDB background flush and GC tasks run on the shared runtime, and writes wait on them only under backpressure.
- A standalone SlateDB compactor process can run separately to offload LSM compaction CPU and S3 I/O without adding a second writer.
- Stateless query nodes and CDC (change data capture) readers read the database through read-only `DbReader` and `WalReader` handles with no shared lock against the writer.

---

## Overlapped Four-Stage Pipeline

Transactions still commit in strict sequential order, but different batches occupy different stages at the same time:

```text
Time --->

Stage 1 (tpx-rt-worker)     [ Prefetch B1 ] [ Prefetch B2 ] [ Prefetch B3 ] [ Prefetch B4 ]
Stage 2 (tpx-indexer)                       [ Resolve  B1 ] [ Resolve  B2 ] [ Resolve  B3 ]
Stage 3 (tpx-rt-worker)                                     [ Encode   B1 ] [ Encode   B2 ]
Stage 4 (tpx-slate-writer)                                                  [ Commit   B1 ]
```

Bounded channels between stages cap the pipeline depth (for example 4 to 8 in-flight batches).
That cap bounds `InFlightOverlay` memory to a few megabytes and applies backpressure when SlateDB flushes slow down.

### Detailed Stage Flow

```text
0. Admission                    Reserve bounded channel capacity and allocate monotonic TxKey
   (caller task)                in strict FIFO order under a short admission mutex
                                For submit_tx (TxDelivery::Async): return TxKey right away
                                For execute_tx (TxDelivery::Durable): await Stage 4 + S3 flush
                                ↓ bounded channel (backpressure)

1. Collect + expand + prefetch  Drain (TxKey, Vec<TxOp>, TxDelivery) up to max_batch_size
   (tpx-rt-worker)              and max_batch_ops; no idle sleep when queued or batch_window is 0
                                Record prefetch_base_seq = committed_seq.load(Acquire)
                                Record schema_version = published_basis.schema_version
                                Expand syntax per tx:
                                  tx::expand_tx_ops_unresolved(ops, &schema_snapshot)
                                  -> Vec<DatomExpanded> + Vec<RetractEntityTarget>
                                Collect unique (A, V) candidates, concrete card-one (E, A)
                                candidates, and concrete RetractEntity targets
                                Group and sort keys, then seek with reusable ScanIterators
                                on AVE and EAV at DurabilityLevel::Memory
                                -> immutable PrefetchCache + prefetch_base_seq
                                ↓ ordered channel (bounded)

2. Serial resolution            Receive PreparedBatch in arrival order on tpx-indexer
   (tpx-indexer, 1 thread)      Evict settled deltas from InFlightOverlay (see watermark rule)
                                Assign monotonic batch_seq
                                If schema_version changed since Stage 1:
                                  re-run syntax expansion and sorted ScanIterator prefetch
                                Clone Metadata -> pending_metadata
                                Create batch-local delta buffer for committed transactions
                                For each transaction i in 1..=N:
                                  - Clone tx_pm = pending_metadata.partition_map.clone()
                                  - Stage a tx-local overlay slice for rollback on abort
                                  - Use the admission-assigned TxKey and tx_eid
                                  - 2a. Resolve lookup refs via InFlightOverlay -> PrefetchCache
                                        (fallback: sorted AVE ScanIterator at Memory durability)
                                        Expand RetractEntity from InFlightOverlay + PrefetchCache/EAV
                                        Reject DB_PARTITION and TX_PARTITION RetractEntity targets
                                        Narrow DatomExpanded -> DatomWithTempids
                                  - 2b. tx::validate_allocated_entity_ids against tx_pm
                                  - 2c. tempids::resolve_tempids (Generation loop on AVE)
                                        Append build_tx_entity_datoms(tx_eid, tx_key, true, None)
                                  - 2d. pending_metadata.schema.validate_datoms(&datoms)
                                        (pre-finalize: judges user intent and detects schema changes)
                                  - 2e. finalize_datoms_for_commit via InFlightOverlay -> PrefetchCache
                                        (fallback: sorted EAV ScanIterator for revealed entities)
                                        Drop no-op card-one asserts and add auto-retracts
                                  - 2f. validate_unique_constraints via InFlightOverlay -> PrefetchCache
                                        (post-finalize: sees auto-generated card-one retracts)
                                  - 2g. prepare_schema_update if schema_changes_detected
                                  - 2h. On semantic abort: discard tx_pm entity allocations and tx-local
                                        slice and reply TxAborted (for Durable) without writing to SlateDB
                                        On success: apply tx-local slice to InFlightOverlay
                                        tagged with batch_seq, append (tx_eid, datoms),
                                        and commit tx_pm and schema into pending_metadata
                                Commit pending_metadata to self.metadata
                                Send ResolvedBatch(batch_seq, schema_arc, committed_txs, deliveries)
                                to Stage 3
                                ↓ ordered worker pipeline (FuturesOrdered or bounded FIFO)

3. Parallel key encoding        Encode EAV, AVE, AEV, AE, AV, and VAE keys across cores
   (tpx-rt-worker)              Assemble one SlateDB WriteBatch for non-empty batches
                                Forward (batch_seq, write_batch, last_tx_key, processed_tx_id,
                                durable_deliveries) in strict order to Stage 4
                                ↓ ordered channel (bounded)

4. Ordered memtable commit      Receive EncodedBatch in strict order
   (tpx-slate-writer, 1 thread) If write_batch is present:
                                  let handle = db.write_with_options(write_batch, &write_opts)?
                                  committed_seq.store(batch_seq, Release)
                                Publish updated PublishedBasis (latest_tx_key, processed_tx_id, schema)
                                For TxDelivery::Durable: spawn handle.await_durable()
                                on tpx-rt-worker and reply TxCommitted after S3 flush
```

---

## Type Pipeline

Each stage narrows the types and removes one class of unresolved references:

```text
TxOp (EntityRef + DataType)
    ↓ expand_tx_ops_unresolved (Stage 1, schema snapshot, tpx-rt-worker)
Vec<DatomExpanded> + Vec<RetractEntityTarget>    idents resolved; lookup refs and tempids remain
    ↓ resolve lookup refs + RetractEntity (Stage 2a, InFlightOverlay + PrefetchCache + AVE/EAV)
Vec<DatomWithTempids>                            only concrete IDs and tempids remain
    ↓ validate_allocated_entity_ids (Stage 2b, sync, tx_pm)
Vec<DatomWithTempids>                            explicit entity IDs and ref values resolved
    ↓ tempids::resolve_tempids (Stage 2c, InFlightOverlay + PrefetchCache + AVE + tx_pm)
Vec<Datom>                                       fully concrete user and tx entity datoms
    ↓ finalize_datoms_for_commit (Stage 2e, InFlightOverlay + PrefetchCache + EAV)
Vec<Datom>                                       no-op card-one asserts dropped; auto-retracts added
    ↓ parallel index encoding (Stage 3, tpx-rt-worker)
WriteBatch containing EAV, AVE, AEV, AE, AV, and VAE keys
    ↓ ordered memtable commit (Stage 4, tpx-slate-writer)
SlateDB memtable + async S3 WAL flush
```

---

## `InFlightOverlay` and Strict Sequentiality

`InFlightOverlay` lives in RAM on `tpx-indexer` and tracks batches that finished Stage 2 while older Stage 1 prefetches remain active.

### Data Structures

`InFlightOverlay` holds three indexed hash maps plus one FIFO eviction log:

- `cur_ea: HashMap<(Entid, AttrId), (u64, OverlayValue)>` maps a cardinality-one `(E, A)` pair to `(last_batch_seq, Present(V) | Deleted)`.
- `cur_unique: HashMap<(AttrId, Vec<u8>), (u64, OverlayEntid)>` maps a unique `(A, encoded_V)` pair to `(last_batch_seq, Present(E) | Deleted)`.
- `eav: HashMap<Entid, Vec<(u64, Datom)>>` stores recent asserts and retracts per entity for `RetractEntity`.
- `batches: VecDeque<BatchDeltaKeys>` records the keys touched by each `batch_seq` in ascending order so eviction is `O(keys_in_batch)`.

### Maintenance Rules

Every committed transaction updates the overlay maps from its finalized datoms during Stage 2h:

- Cardinality-one assertion `(E, A, V)`: Set `cur_ea[(E, A)] = (batch_seq, Present(V))`.
- Cardinality-one retraction `(E, A, V)` with no replacement assertion in the same transaction: Set `cur_ea[(E, A)] = (batch_seq, Deleted)`.
- Cardinality-many datom `(E, A, V)`: Do not update `cur_ea`.
- Unique assertion `(E, A, V)` for `:db.unique/value` or `:db.unique/identity`: Set `cur_unique[(A, V)] = (batch_seq, Present(E))`.
- Unique retraction `(E, A, V)` where no assertion in the same transaction reclaims `(A, V)`: Set `cur_unique[(A, V)] = (batch_seq, Deleted)`.
- Every finalized datom `(E, A, V, op)`: Append `(batch_seq, datom)` to `eav[E]` for `RetractEntity` consistency.

### Watermark Eviction Rule

The pipeline guarantees strict sequential visibility across overlapped batches with two sequence numbers:

1. Before Stage 1 starts any SlateDB scan for a batch, it reads `prefetch_base_seq = committed_seq.load(Acquire)` and registers that value in an active-prefetch tracker.
2. When Stage 4 finishes `db.write_with_options` for `batch_seq`, it stores `committed_seq.store(batch_seq, Release)`.
3. Before Stage 2 resolves a batch, it computes `evict_seq = min(committed_seq, min_active_prefetch_seq)`.
4. Stage 2 pops each entry from `batches` with `entry.batch_seq <= evict_seq`.
5. For each key in a popped entry, Stage 2 removes the key from `cur_ea`, `cur_unique`, or `eav` only if its stored `last_batch_seq <= evict_seq`.

This watermark rule makes sure that a Stage 1 prefetch can never hide a newer change.
Suppose Stage 1 reads SlateDB at `prefetch_base_seq = 10`.
Every batch with `batch_seq > 10` stays in `InFlightOverlay` until that Stage 1 batch finishes Stage 2.
Stage 2 always reads `InFlightOverlay` before `PrefetchCache`.
It sees the exact state after batch `K - 1` even while batches `K - 1` and `K - 2` stay in Stage 3 or Stage 4.
A lookup ref or upsert can reveal an entity ID that Stage 1 did not prefetch.
In that case, Stage 2 scans `EAV` or `AVE` at `DurabilityLevel::Memory` and applies `InFlightOverlay` on top.

### Schema Change Barrier

Schema changes are rare, so Stage 1 always expands syntax against the latest published schema snapshot.
Each `PreparedBatch` carries the `schema_version` that Stage 1 used.
If an earlier in-flight batch increments `schema_version` in Stage 2, Stage 2 detects the mismatch on the next batch.
Stage 2 then re-runs syntax expansion and sorted `ScanIterator` prefetching against the updated `pending_metadata.schema`.
This keeps the common non-schema path completely overlapped while keeping schema updates exact.

### Batch Window and Client Pipelining

Some workloads have one client that sends large batches synchronously, such as the JOB loader with 1,000 rows per transaction.
In that case, a fixed multi-millisecond coalescing sleep adds pure idle latency.
The collector must drain ready items from the channel without sleeping when the queue is non-empty or when `batch_window` is `0`, bounded by both `max_batch_size` and `max_batch_ops`.
`POST /tx/submit` (`TxDelivery::Async`) assigns a monotonic `TxKey` at bounded-channel admission and returns right after enqueuing, so even a single-threaded loader keeps Stage 1 through Stage 4 full while applying bounded backpressure.
Callers that require durable persistence use `execute_tx` (`TxDelivery::Durable`), and callers that want to read after an asynchronous `submit_tx` call `db_as_of(tx_key)`.

### `RetractEntity` in the Overlapped Pipeline

`RetractEntity` finds every active single-value and multi-value attribute of an entity with one forward prefix scan on `EAV`.
Stage 2a merges the scanned live triples for the target entity with any in-flight `eav` deltas in `InFlightOverlay`.
Retracting those triples also writes `Deleted` entries for the matching `cur_ea` and `cur_unique` keys in `InFlightOverlay`.

---

## Unique Attributes and Upsert Resolution

Triplox supports two unique modes:

| Mode | Meaning | Lookup refs | Tempid upsert |
| --- | --- | --- | --- |
| `:db.unique/value` | At most one entity can hold a given `[attribute value]`. | No | No |
| `:db.unique/identity` | Same uniqueness rule, and tempids can adopt existing entities by identity. | Yes | Yes |

`DatomWithTempids` and the Mentat-style `Generation` structures stay the same as in V1:

```rust
struct UpsertE(String, Entid, DataType);   // [:db/add TEMPID unique-id-attr CONCRETE_V]
struct UpsertEV(String, Entid, String);    // [:db/add TEMPID unique-id-attr TEMPID2]

struct Generation {
    upserts_e: Vec<UpsertE>,
    upserts_ev: Vec<UpsertEV>,
    allocations: Vec<DatomWithTempids>,
    upserted: Vec<Datom>,
    resolved: Vec<Datom>,
}

struct FinalPopulations {
    upserted: Vec<Datom>,
    resolved: Vec<Datom>,
    allocated: Vec<Datom>,
}
```

Concrete datoms without tempids are inert terms.
They bypass evolution and merge back after tempid resolution.

### Initial Classification

Each staged datom goes into one bucket:

| Shape | Attribute is `:db.unique/identity`? | Op | Bucket |
| --- | --- | --- | --- |
| `(TempId e, a, Data v)` | yes | Assert | `upserts_e` |
| `(TempId e, a, Data v)` | no | any | `allocations` |
| `(TempId e, a, TempRef v)` | yes | Assert | `upserts_ev` |
| `(TempId e, a, TempRef v)` | no | any | `allocations` |
| `(Id e, a, TempRef v)` | any | any | `allocations` |
| `(Id e, a, Data v)` | any | any | inert |

Retractions are never upserts.
If a retraction still mentions an unresolved tempid after evolution, the transaction aborts.
The system cannot retract an entity that no assertion resolved or allocated.

### Evolution Loop

Each generation runs while `upserts_e` is non-empty:

1. Collect candidate identity pairs `(tempid, (attr, value))` from `upserts_e`.
2. Resolve each `(attr, value)` pair from `InFlightOverlay` first, then `PrefetchCache`, and fall back to a sorted `AVE` `ScanIterator` only for newly promoted pairs.
3. Record resolutions in `resolved_tempids` and abort the transaction on any conflicting entity ID.
4. Rewrite all populations into the next `Generation`:
   - Move each `UpsertE` hit to `upserted` as a concrete datom.
   - Demote each `UpsertE` miss to `allocations`.
   - Promote each `UpsertEV` whose value tempid resolved to `UpsertE` for the next generation. This still applies when its entity tempid also resolved, so the next lookup detects conflicts.
   - Demote each `UpsertEV` whose entity tempid resolved without a resolved value tempid to `allocations`.
   - Keep each `UpsertEV` with neither side resolved in `upserts_ev`.
   - Substitute newly resolved tempids inside `allocations` and move fully concrete terms to `resolved`.

Lookup refs (Stage 2a), upserts (Stage 2c), cardinality-one rewrites (Stage 2e), and unique rules (Stage 2f) share `InFlightOverlay` and `PrefetchCache`.
Hot keys never trigger duplicate storage reads.

### Allocation After Evolution

When `upserts_e` is empty, drain any remaining `upserts_ev` into `allocations` and finish allocation:

1. Collect unresolved tempids in deterministic `BTreeSet` order.
2. Build a multimap `(identity_attr, value_or_tempid) -> Vec<tempid>` for unresolved identity assertions.
3. Coalesce tempids that assert the same new identity with union-find.
4. Allocate one entity ID per union group from `tx_pm`.
5. Use `DB_PARTITION` if any tempid in the group asserts `:db/ident`, and use `USER_PARTITION` otherwise.
6. Substitute all remaining tempids and return `FinalPopulations`.

### Worked Cross-Batch Example

Assume `:person/email` is `:db.unique/identity`, `:person/name` is `:db.cardinality/one`, and `"a@x"` is not yet in storage:

```clojure
;; Batch 1: creates Alice with a unique email
[{:db/id "alice" :person/email "a@x" :person/name "Alice"}]

;; Batch 2 (prefetched while Batch 1 is still encoding in Stage 3): updates Alice by lookup ref
[{:db/id [:person/email "a@x"] :person/name "Alicia"}]
```

Stage 1 prefetches `AVE(:person/email, "a@x")` for Batch 1 and caches a miss.
Stage 2 assigns `batch_seq = 1` and allocates entity `E`.
It records `cur_unique[(:person/email, "a@x")] = (1, Present(E))` and `cur_ea[(E, :person/name)] = (1, Present("Alice"))` in `InFlightOverlay`, then sends Batch 1 to Stage 3.
Batch 1 is still encoding in Stage 3 with `committed_seq = 0`.
At the same time, Stage 1 prefetches Batch 2 with `prefetch_base_seq = 0` and caches a miss from SlateDB.
When Batch 2 enters Stage 2, `InFlightOverlay` still retains `batch_seq = 1`, so Batch 2 resolves `[:person/email "a@x"]` to `E` and reads `"Alice"` from `InFlightOverlay`.
Batch 2 emits the auto-retraction for `"Alice"` plus the assertion for `"Alicia"`, updates `cur_ea[(E, :person/name)]` to `(2, Present("Alicia"))`, and sends Batch 2 to Stage 3.

Stage 3 encodes only `EAV`, `AVE`, `AEV`, `AE`, `AV`, and `VAE` for each batch in parallel.
Stage 4 commits Batch 1 and then Batch 2 in exact `batch_seq` order on `tpx-slate-writer`.
Once `committed_seq >= 2` and no active Stage 1 prefetch has `prefetch_base_seq < 2`, Stage 2 evicts both overlay entries.

---

## Schema Loading and Startup

Every schema entity lives contiguously under `[EAV][partition_entity_prefix(DB_PARTITION)]` (partition `0`, as enforced in `src/tempids.rs`).
On writer startup or failover, restore metadata from `EAV`:

1. Load `Schema` with one forward prefix scan over `[EAV][partition_entity_prefix(DB_PARTITION)]`.
2. Restore `PartitionMap` counters with `scan_partition_counters` on `EAV`.
3. Restore `latest_tx_key` with `latest_tx_key_from_sdb` on `EAV`.

Scanning `[EAV][partition_entity_prefix(DB_PARTITION)]` preserves full schema transaction history.
The same prefix scan also supports historical `as_of` schema reconstruction if Triplox adds schema edits or attribute renames later.

---

## Queries, CDC, and Incremental Queries

Because one `WriteBatch` commits `EAV`, `AVE`, `AEV`, `AE`, `AV`, and `VAE` together into the same SlateDB database, queries and CDC see one consistent transaction horizon:

- Stateless query nodes wrap one `DbReader` in `DB<DbReader>` with zero indexer lag and no split reader router.
- `Node::db_as_of(tx_key)` waits only for the local `Db` or remote `DbReader` to reach `tx_key`.
- CDC in `src/slate/cdc.rs` continues to read WAL files through `WalReader` and decode `EAV` keys.
- Priming (initial snapshot loading) in `src/incremental/cdc.rs` scans `AEV` and `AVE` at the same basis covered by the WAL, with no priming gap.
- Because one micro-batch writes multiple transactions into one `WriteBatch`, `batch_from_datoms` in `src/incremental/cdc.rs` must take the maximum `tx_eid` across the batch instead of `datoms.last()`.
- When `buddy-wal` SSE (one-way HTTP push) notifications are added later, both query replicas and CDC readers call `replay_wal_through` right after each durable S3 WAL flush.

---

## Aborted Transactions and Failure Semantics

Without an external `TxLog`, the writer assigns a monotonic `TxKey` at bounded-channel admission so `submit_tx` can return on enqueue in strict FIFO order.
If a transaction fails schema or unique rules (for example a type error or upsert conflict), Stage 2 discards its entity allocations and tx-local overlay slice.
It replies `TxAborted` to `execute_tx` callers without writing to SlateDB, and Stage 4 still advances `processed_tx_id` (without advancing `latest_tx_key`) so `db_as_of(tx_key)` unblocks.
Other transactions in the same micro-batch continue unaffected.

Stage 4 can fail to commit a `WriteBatch`, or the writer can crash before `handle.await_durable()` finishes.
In both cases, clients waiting for `TxDelivery::Durable` do not receive `TxCommitted`, and uncommitted memtable batches never reach S3.
A Stage 4 commit error must stop the pipeline and fail all later in-flight batches so Stage 2 never diverges from SlateDB.
During failover, a standby node acquires the S3 writer lease, opens the SlateDB database, and increments `writer_epoch` to fence any stale writer.
It replays durable WAL files from S3 and reloads `Schema`, `PartitionMap`, and `latest_tx_key` from `EAV`.

---

## User-Facing Types

The client-facing types stay the same as in V1.
Entity position uses the typed `EntityRef` enum (entity ID, tempid, ident, or lookup ref).
Value position stays untyped `DataType` because a two-element vector such as `[:attr value]` can be a lookup ref or a plain vector.
Triplox keeps `Schema` resolution on the server.
