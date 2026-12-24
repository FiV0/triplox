# Triplox New Ingest Architecture

Version 0.2

## Overview

The current ingest pipeline couples transaction resolution, double durability, and serial storage scans on one path.
`Node::execute_tx` in `src/node.rs` appends serialized `TxOp` batches to an external `TxLog` and waits for `Indexer` in `src/indexer.rs`.
`Indexer` processes one transaction at a time under a single `RwLock`.
Each transaction runs serial SlateDB range scans for lookup refs, upserts, old single-value attributes, and unique rules.

This design removes the external `TxLog` and makes one SlateDB database on S3 the sole durable store.
It combines a single-writer S3 architecture modeled on HydraDB with micro-batching and parallel bloom-filtered point prefetches.
It also uses in-RAM ordered resolution, parallel index encoding, and pipelined S3 durability waits.
All six query indices (`EAV`, `AVE`, `AEV`, `AE`, `AV`, and `VAE`) stay inside the same SlateDB database and commit atomically with each micro-batch.
Keeping one SlateDB database eliminates a second writer, a separate changelog, indexer lag, and CDC priming gaps while still capturing the major write speedups.

```text
Clients (execute_tx)
        |
        v
+-------------------------------------------------------------+
| Single Writer Node (S3 lease + SlateDB writer_epoch)        |
|                                                             |
|  1. Micro-batch channel (collects incoming Vec<TxOp>)       |
|  2. Parallel syntax expansion (outside serial lock)         |
|  3. Parallel point prefetch (CUR_EA, CUR_UNIQUE, EAV)       |
|  4. Serial RAM resolver (BatchOverlay + Metadata)           |
|  5. Parallel key encoding (EAV, AVE, AEV, AE, AV, VAE)      |
|  6. Local db.write_with_options(batch, opts) -> WriteHandle |
|  7. Release serial lock                                     |
|  8. Async WriteHandle::await_durable() -> reply clients     |
+-------------------------------------------------------------+
        |
        v
+---------------------------------------+
| Single SlateDB Database on S3         |
|  EAV, AVE, AEV, AE, AV, VAE,          |
|  CUR_EA, CUR_UNIQUE, META_INDEX       |
+---------------------------------------+
   |                     |                     |
   | (standalone         | (DbReader /         | (WalReader /
   |  compactor)         |  buddy-wal)         |  buddy-wal)
   v                     v                     v
+-----------------+  +--------------------+  +-----------------------+
| SlateDB         |  | Stateless Query    |  | Incremental Query /   |
| Compactor Node  |  | Nodes              |  | CDC Readers           |
| (offloads LSM   |  | WCOJ via           |  | EAV WAL stream +      |
|  compaction)    |  | DB<DbReader>       |  | AEV/AVE priming       |
+-----------------+  +--------------------+  +-----------------------+
```

---

## What SlateDB Provides vs What Triplox Builds on Top

SlateDB handles durable storage, fencing (a guard that stops an old writer from committing), block caching, compaction offload, and low-level sequence numbers.
Cluster coordination, write pipelining, consistency rules, and live lookup maps sit in Triplox code on top of SlateDB.

| Capability | Layer | Notes for Triplox |
| --- | --- | --- |
| Single-writer fencing (`writer_epoch` and create-only WAL) | Built into SlateDB | Present in the pinned Triplox SlateDB revision `32a3468` |
| Non-blocking memtable commit and WAL group flush | Built into SlateDB | `Db::write_with_options` returns a `WriteHandle` before S3 upload |
| Decoupled S3 durability wait | Built into SlateDB | `WriteHandle::await_durable` and `Db::subscribe` (`durable_seq`) |
| Caller-pinned sequence numbers | Built into SlateDB | `WriteOptions::seqnum` is present in `32a3468` |
| Snapshots and durability-filtered reads | Built into SlateDB | `Db::snapshot`, `DurabilityLevel::Memory`, and `DurabilityLevel::Remote` |
| Read-only replicas and WAL streaming | Built into SlateDB | `DbReader` and `WalReader` (used in `src/slate/cdc.rs`) |
| Block cache, metadata cache, and SST bloom filters | Built into SlateDB | Uses Foyer caches in `src/slate/mod.rs` |
| Standalone remote compactor | Built into SlateDB | Moves LSM compaction CPU and S3 I/O off the writer node |
| Direct peer WAL replay (`last_flushed_wal_id`, `replay_wal_through`) | Follow-up SlateDB extension | Small additions from `hydra-db/slatedb` for peer push feeds |
| S3 writer lease (a timed lock object in S3 that names one writer) | Built on top | Prevents nodes from fencing each other during normal operation |
| Write pipeline, micro-batcher, and parallel key encoder | Built on top | Overlaps prefetch, encoding, and S3 durability waits around serial commit order |
| `CUR_EA`, `CUR_UNIQUE`, and `BatchOverlay` | Built on top | Point-get current state and ordered resolution in RAM |

When you remove `TxLog`, one durability detail changes immediately.
Today, `src/indexer.rs` calls `slatedb.write_with_options` and drops the returned `WriteHandle` because `TxLog` already made the write durable.
Without `TxLog`, the SlateDB WAL (write-ahead log) in S3 is the sole durability layer.
Each write must await `WriteHandle::await_durable` before returning `TxCommitted` to the client.
To keep throughput high, the write pipeline releases the serial execution lock right after `write_with_options` and calls `await_durable` outside that lock.

---

## Storage Layout

All data lives in one SlateDB database under one S3 bucket prefix.
The single writer node owns writes after it acquires the S3 writer lease.
Any number of stateless `DbReader` nodes read the same database with zero write locks.

The database stores the following key prefixes in `src/codec.rs`:

| Prefix | Name | Key layout | Value | Purpose |
| --- | --- | --- | --- | --- |
| `0` | `EAV` | `[0][E][A][V][T][op]` | Empty | Canonical temporal entity history, `RetractEntity`, startup counters, and schema history |
| `1` | `AVE` | `[1][A][V][E][T][op]` | Empty | Attribute-value-entity temporal query index |
| `2` | `AEV` | `[2][A][E][V][T][op]` | Empty | Attribute-entity-value temporal query index |
| `3` | `AE` | `[3][A][E]` | Empty | Atemporal additive attribute-entity candidate index |
| `4` | `AV` | `[4][A][V]` | Empty | Atemporal additive attribute-value candidate index |
| `5` | `VAE` | `[5][V][A][E][T][op]` | Empty | Unique-only temporal index kept for future graph traversals |
| `6` | `CUR_EA` | `[6][E][A]` | Encoded `V` | Live single-value attribute lookup for cardinality-one auto-retractions |
| `7` | `CUR_UNIQUE` | `[7][A][V]` | Encoded `E` | Live unique owner lookup for lookup refs, upserts, and unique rules |
| `129` | `META_INDEX` | `[129][key_name]` | Encoded struct | Database version and metadata markers |

`CUR_EA` and `CUR_UNIQUE` exist only for the transactor (the write-side transaction resolver).
Datalog queries never read them.
Because `CUR_EA` and `CUR_UNIQUE` use exact keys without timestamps, every lookup is a point get.
Each point get uses SlateDB bloom filters (small filters that skip SSTs missing a key).
Today, `src/indexer.rs` and `src/tx.rs` scan temporal `EAV` and `VAE` ranges to skip old retractions, which cannot use bloom filters.

`VAE` (`5`) remains populated for unique attributes so it stays available for future graph traversals.
The write path no longer scans `VAE` because `CUR_UNIQUE` answers lookup refs, identity upserts, and unique rules with point gets.

---

## Why One SlateDB Database Instead of Split Writers

HydraDB separates its background indexers because its graph traversal indexes are non-SlateDB immutable files (such as GraphBLAS matrices).
Those files need heavy batch builds on a different data structure.
In Triplox, every query index is a SlateDB LSM key prefix.
Datalevin also keeps one writer and updates all Datalog indices inline inside batched transactions.

Keeping all indices inside one SlateDB database has four major benefits:

- One writer and one S3 lease: There is no second SlateDB database, no second `writer_epoch`, and no cross-database coordination.
- Zero indexer lag: Every committed micro-batch updates `EAV`, `AVE`, `AEV`, `AE`, `AV`, and `VAE` atomically in one `WriteBatch`.
- No `TX_LOG` or live tail overlay: Queries need no split reader router and no `(N, M]` tail merge in `TemporalFilterIterator`.
- Clean CDC and priming: Incremental queries prime `AEV` and `AVE` at the same transaction horizon that the WAL covers, with no `(N, D]` priming gap.

The main trade-off is larger S3 WAL uploads per datom because one `WriteBatch` carries all six indices plus `CUR_EA` and `CUR_UNIQUE`.
You can still offload heavy LSM compaction CPU and S3 I/O onto a standalone SlateDB compactor process without adding a second writer.
If future benchmarks show that WAL upload bytes become the bottleneck, you can add `TX_LOG` later.
You can then move secondary indices into a separate `qidx/` database.

---

## Schema Metadata and Partition Counters

Today, `init_db` in `src/bootstrap.rs` reconstructs `Metadata` (`Schema` and `PartitionMap`) on startup in two ways:

- `load_schema_from_indices` in `src/schema.rs` runs three Datalog queries that read `AE` and `AEV`.
- `scan_partition_counters` in `src/bootstrap.rs` scans the first descending key of each partition in `EAV`, and `latest_tx_key_from_sdb` in `src/indexer.rs` scans `TX_PARTITION` in `EAV`.

Every schema entity lives in `DB_PARTITION` (partition `0`), as enforced in `src/tempids.rs`.
Because `EAV` orders keys by entity ID, all schema entities sit contiguously under one tiny prefix: `[EAV][partition_entity_prefix(DB_PARTITION)]`.
Replace `load_schema_from_indices` with one forward prefix scan over that `DB_PARTITION` prefix in `EAV`.
This follows the same pattern that `latest_tx_key_from_sdb` uses for `TX_PARTITION`, and it avoids running three Datalog queries during startup.
`scan_partition_counters` and `latest_tx_key_from_sdb` continue to read `EAV` with no changes.

Scanning `[CUR_EA][partition_entity_prefix(DB_PARTITION)]` returns only current schema values because `CUR_EA` stores only live `(E, A)` pairs.
Scanning `[EAV][partition_entity_prefix(DB_PARTITION)]` keeps full schema history, so the same scan also supports historical `as_of` schema reconstruction if Triplox adds schema edits or attribute renames later.

### Schema for Stateless Query Nodes

Stateless query nodes hold read-only `DbReader` handles and do not share an `RwLock<Indexer>` with the writer.
Each query node scans `[EAV][partition_entity_prefix(DB_PARTITION)]` through its `DbReader` to build an `IdentMap` without blocking writes.
Each query node caches the `IdentMap` and refreshes it when new schema transactions appear.

---

## Write Path: Micro-Batching and Pipelined Durability

Transaction `T` depends on the committed state after `T - 1`.
Resolution stays strictly ordered in RAM while syntax expansion, parallel key prefetches, index encoding, and S3 flushes move off the serial bottleneck.

### Worked Example

Consider two transactions that arrive in the same micro-batch:

```clojure
;; Tx 1: creates Alice with a unique email
[{:db/id "alice" :email "a@x" :name "Alice"}]

;; Tx 2: looks up Alice by email and updates her name
[{:db/id [:email "a@x"] :name "Alicia"}]
```

### Pipeline Stages

Process each micro-batch through eight stages:

1. Collect pending `(Vec<TxOp>, oneshot::Sender)` requests from a bounded channel over a short window (for example 1 to 5 ms) or up to a batch cap.
2. Run pure in-memory syntax expansion (`expand_tx_ops_unresolved` in `src/tx.rs`) on every transaction outside the serial lock.
3. Collect all explicit `CUR_UNIQUE(A, V)` keys, explicit `CUR_EA(E, A)` keys, and `RetractEntity` entity IDs across the batch, then fetch them in parallel at `DurabilityLevel::Memory`.
4. Acquire the serial transactor lock, create an empty `BatchOverlay` (a temporary in-memory map for `CUR_EA`, `CUR_UNIQUE`, and `EAV` deltas), and clone `Metadata`.
5. Step through transactions 1 to N strictly in order in RAM. Read `BatchOverlay` first, then fall back to the prefetched base map.
6. Encode `EAV`, `AVE`, `AEV`, `AE`, `AV`, and `VAE` keys in parallel, and add coalesced `CUR_EA` and `CUR_UNIQUE` updates into one `WriteBatch`.
7. Call `db.write_with_options`, update `Metadata`, and release the serial lock.
8. Await `handle.await_durable()` outside the serial lock and reply `TxCommitted` to each committed client.

In the worked example, Tx 1 misses `(:email, "a@x")`, allocates entity `E`, and writes both live keys into `BatchOverlay`.
Tx 2 resolves `[:email "a@x"]` to `E` and reads `"Alice"` from `BatchOverlay`.
Tx 2 then emits the auto-retraction for `"Alice"` plus the assertion for `"Alicia"`, and updates `BatchOverlay` to `"Alicia"`.
The final `WriteBatch` puts only `"Alicia"` into `CUR_EA(E, :name)` while recording both transactions across all six query indices.

If a lookup ref or upsert reveals an unfetched entity ID, pause that transaction and fetch its `CUR_EA` keys in parallel.
Newly allocated entities have no prior state in storage and need no follow-up fetch.
If a transaction fails schema or unique rules, discard only its staged changes from `BatchOverlay` and reply `TxAborted` without writing to SlateDB.

### Freshness and Why `BatchOverlay` Is Short-Lived

`BatchOverlay` exists only for transactions inside the current micro-batch before `write_with_options`.
Once the batch calls `write_with_options`, its `CUR_EA`, `CUR_UNIQUE`, and index updates live inside the SlateDB memtable, and the writer drops `BatchOverlay`.
To avoid stale reads, micro-batch `K + 1` starts Stage 3 right after micro-batch `K` finishes Stage 7 (during Stage 8 `await_durable()`).
Alternatively, micro-batch `K + 1` refreshes any key that micro-batch `K` modified.
Stage 3 reads at `DurabilityLevel::Memory`, which hits the SlateDB memtable in RAM.
That read sees every locally committed micro-batch while earlier batches wait on S3 WAL flushes.

---

## Query Execution and CDC

`DB<D, M>` in `src/db_value.rs` is already generic over `DbReadOps` and `DbMetadataOps`, so stateless query nodes wrap a single read-only `DbReader` directly.

### Queries With One Horizon

Because every micro-batch writes all six query indices atomically into the same SlateDB database, there is only one transaction horizon:

- `Node::db()` opens a snapshot on the latest visible transaction and runs WCOJ queries with zero indexer lag.
- `Node::db_as_of(tx_key)` waits until the local `Db` or remote `DbReader` sees `tx_key`, then runs WCOJ at `as_of = tx_key.tx_id`.
- On the writer node, committed writes are visible right away with no background indexing delay.

### CDC and Incremental Queries

Because `EAV`, `AVE`, and `AEV` commit together in one SlateDB database, CDC (change data capture) in `src/slate/cdc.rs` keeps reading WAL files.
It decodes `EAV` keys directly from those WAL files.
`datoms_from_cdc_batch` already ignores tombstones and non-`EAV` keys (`AVE`, `AEV`, `AE`, `AV`, `VAE`, `CUR_EA`, `CUR_UNIQUE`, and `META_INDEX`).
Priming (initial snapshot loading) in `src/incremental/cdc.rs` scans `AEV` and `AVE` at the same basis covered by the WAL, so there is no priming gap.

Two small updates support the new write pipeline:

- When a micro-batch commits several transactions in one `WriteBatch`, `batch_from_datoms` in `src/incremental/cdc.rs` must pick the maximum `tx_eid` across the batch instead of `datoms.last()`.
- When incremental query services run on separate reader nodes, they load `Schema` from the `DB_PARTITION` scan via `DbReader` instead of taking `RwLock<Indexer>`.

---

## Follow-Up Optimizations

### Follow-Up 1: Standalone SlateDB Compactor

SlateDB supports running compaction outside the writer process.
Moving compaction onto a dedicated compactor node keeps heavy SST merges and S3 reads off the writer CPU.
The cluster still keeps one SlateDB database and one writer.

### Follow-Up 2: Peer Frontier Push (`buddy-wal`)

In version 1, stateless `DbReader` query nodes and CDC consumers discover new durable writes by polling S3 on a timer.
As a follow-up, add a lightweight SSE (one-way HTTP push) stream modeled on HydraDB `buddy-wal`:

- The writer node publishes each durable frontier (`durable_seq` and `last_flushed_wal_id`) right after an S3 WAL flush finishes.
- Query replicas and CDC consumers call `replay_wal_through(last_flushed_wal_id)` (a small SlateDB extension) to fetch exact WAL objects with direct S3 `GET` calls. This skips S3 `LIST` and manifest polling.
- Because the stream announces only durable S3 state, any reader that loses the stream falls back to `DbReader::refresh()`.

### Optional Escape Hatch: Deferred `qidx/` Split

If production benchmarks show that hot-path S3 WAL upload bytes become a bottleneck, add a `TX_LOG` prefix.
Then move `AVE`, `AEV`, `AE`, `AV`, and `VAE` to a separate `qidx/` SlateDB database (or one store per index).
Do not take on two writers, two horizons, `TX_LOG` cleanup, and live tail overlays until measurements require them.

---

## Where Every Ingest Speedup Comes From

| Bottleneck today | Change in new design | Source of speedup |
| --- | --- | --- |
| Double durability through `TxLog` and SlateDB in `src/node.rs` | Remove `TxLog` and write once to the SlateDB WAL | Removes one full network or disk durability round trip and extra serialization |
| Serialized S3 durability waits after removing `TxLog` | Release serial lock after `write_with_options` and call `await_durable` outside the lock | Amortizes one S3 WAL flush across many batches instead of capping at one flush per transaction |
| Serial `SlateKeyIterator` scans with `max_fetch_tasks: 1` | Parallel prefetch on exact `CUR_EA` and `CUR_UNIQUE` keys | Replaces serial range scans and retraction skipping with concurrent bloom-filtered point gets |
| Repeated lookups across stages 2, 4, 6, and 7 in `src/indexer.rs` | Single `BatchOverlay` in RAM across each micro-batch | Resolves hot keys and intra-batch dependencies in nanoseconds without reading storage twice |
| Single-threaded index encoding in `write_index_entries` | Parallel CPU key encoding across each micro-batch | Splits key encoding for all six indices across CPU cores |
| Shared `RwLock<Indexer>` between writes and queries | Separate stateless `DbReader` query nodes | Stops analytical queries from competing for writer locks, CPU, and block cache |
| Compaction load on the writer process | Standalone SlateDB compactor process | Offloads LSM SST merges and S3 compaction I/O without adding a second writer |

---

## Failure and Recovery Semantics

- Writer crash before `await_durable`: Clients never receive `TxCommitted`, and S3 never receives the WAL file. Uncommitted memtable batches disappear on restart.
- Writer failover: A standby node acquires the S3 writer lease and opens the SlateDB database as writer. SlateDB increments `writer_epoch`, replays durable WAL files, and fences any stale writer. The new writer reloads `Schema`, `PartitionMap`, and `latest_tx_key` from `EAV`.
- Query node or compactor crash: Both tiers are stateless and hold only disposable local caches. Restarting them restores normal operation from S3 with no data movement.

---

## Suggested Implementation Order

Each step delivers a standalone throughput gain and keeps the system testable at every milestone:

1. Add `CUR_EA` and `CUR_UNIQUE` keys plus micro-batch parallel prefetch, `BatchOverlay`, and parallel key encoding inside the current writer to remove serial range scans.
2. Replace `load_schema_from_indices` with a `DB_PARTITION` prefix scan on `EAV`.
3. Remove `TxLog`, wire `WriteHandle::await_durable` outside the serial lock, and add S3 writer leases with SlateDB fencing.
4. Add stateless `DbReader` query nodes, standalone SlateDB compaction, and peer frontier push (`buddy-wal`) for low-latency replica and CDC updates.
5. Revisit splitting secondary indices into a separate `qidx/` database only if measured hot-path WAL upload volume becomes a bottleneck.
