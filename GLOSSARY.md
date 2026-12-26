# Triplox Glossary

This glossary explains the high-level concepts in Triplox to help you understand the system architecture.

---

## Datalog Query Concepts

Triplox uses a Datalog-inspired query language to retrieve data from the database. Queries are declarative, meaning you describe what data you want rather than how to fetch it.

The query language uses **variables** (prefixed with `?`) to represent unknown values you want to find, and **patterns** that match against entity-attribute-value triples in the database. Queries consist of a **find specification** (which variables to return) and **where clauses** that constrain the data.

Where clauses can express complex logic through triple patterns, negation (Not), conjunction (And), disjunction (Or), and specialized joins (NotJoin, OrJoin). The query compiler analyzes these patterns to determine the most efficient execution plan, selecting appropriate indices and join strategies to retrieve the requested data.

---

## Incremental Queries and CDC

Incremental queries keep live query results up to date as transactions commit. Change data capture (CDC) reads new writes from the SlateDB write-ahead log (WAL), which is the append-only journal of flushed database writes.

When a client registers an incremental query, the service records the latest durable basis (the newest transaction saved to storage). A worker primes a DBSP circuit (an engine that computes incremental view updates) from a durable snapshot at that basis.

As SlateDB flushes WAL files, the CDC loop extracts the new datoms (individual entity-attribute-value facts) from each file. Before the CDC loop decodes or routes a WAL batch, it waits until the write pipeline publishes the newest transaction ID of that batch. Each registered query applies only the transactions after its starting basis and streams the resulting deltas (added and removed rows) to the subscriber.

---

## Index Types

To enable efficient queries from different perspectives, Triplox maintains five different index views of the same data: **EAV** (Entity-Attribute-Value), **AVE** (Attribute-Value-Entity), **AEV** (Attribute-Entity-Value), **AE** (Attribute-Entity), and **AV** (Attribute-Value).

Each index orders the data differently, optimizing for specific query patterns. For example, EAV is ideal when you know the entity and want to look up its attributes, while AVE is perfect when searching for entities by a specific attribute-value combination.

This multi-index strategy represents a classic database trade-off: write amplification (storing data in five different ways) in exchange for read performance (always having an optimized index for your query pattern). The query compiler automatically selects the best index based on which parts of your query pattern are known versus unknown.

---

## Indexer

The indexer is the write-side component that transforms transaction operations into queryable index entries. The serial write pipeline calls the indexer directly for each transaction in transaction ID order.

For each transaction, the indexer resolves lookup references and temporary IDs and applies schema and uniqueness rules. It also generates automatic retractions for cardinality-one attributes and writes all resulting index entries to SlateDB in one atomic write batch. If a transaction fails a rule, the indexer writes an aborted transaction entity that records the error instead of user data.

Because the indexer is the only writer, it reads the SlateDB memtable (the in-memory buffer of recent writes) to see the latest indexed state. This lets the indexer process the next transaction before the previous write flushes to durable storage.

---

## Node

The node is the central component that applications interact with. It acts as the database instance and provides one interface for transactions, queries, and incremental queries.

When you send a transaction to a node, the write pipeline assigns a unique transaction ID and timestamp. The pipeline then runs the indexer and writes the index entries directly to SlateDB. After SlateDB flushes the write to durable storage, the pipeline publishes the new basis (transaction key, schema, and partition counters) so readers can query it.

When you query a node, the node opens a database view at a published durable basis. The query compiler then executes your Datalog query against durable SlateDB reads.

---

## Query Compiler

The query compiler is the read-side component that transforms declarative Datalog queries into efficient execution plans. It analyzes query patterns to understand which parts are known (constants) and which parts are unknown (variables), then selects the optimal index view to use.

Beyond index selection, the query compiler establishes a variable order for patterns and executes the resulting extenders with a multi-way Generic Join over the indexed data.

The query compiler's job is to make queries fast without requiring users to understand the underlying index structure. You write declarative queries expressing what you want, and the compiler figures out the best way to get it.

---

## Storage Layer

The storage layer stores all indexed data and serves as the single source of truth for durability. Triplox uses SlateDB, an embedded key-value database built on object storage with a write-ahead log (WAL).

Triplox supports three storage backends: in-memory for testing, local filesystem for single-machine persistence, and remote S3-compatible object storage with a local disk cache. SlateDB fences (blocks) an older writer when a new writer opens the same storage path.

The indexer writes index entries directly to SlateDB. Client queries and incremental query snapshots use durable SlateDB reads, so readers never see unflushed memtable writes.

---

## Transaction

A transaction is a unit of change submitted to the database. It contains a batch of operations that add facts, update attributes, or retract facts. Each transaction is atomic, so all operations inside it succeed or abort together.

When you send a transaction to a node, the write pipeline assigns a strictly increasing transaction ID and timestamp. The indexer processes the transaction and writes one atomic batch to SlateDB. If a semantic rule fails, the indexer writes an aborted transaction entity that records the error.

After SlateDB flushes the batch to durable storage, the write pipeline publishes the new basis and the transaction becomes visible to queries. The transaction ID creates a total order over all changes, which allows time-travel queries at any historical basis.

---

## Write Pipeline

The write pipeline is the single-writer component that serializes transactions and publishes durable database state. It writes directly to SlateDB without an external transaction log.

Incoming transactions reserve a slot in a bounded queue and receive a transaction key (a transaction ID and timestamp) in FIFO (first-in, first-out) order. A serial writer task runs each transaction through the indexer and writes the resulting batch to SlateDB without waiting for a flush.

A durable publisher task drains the pending writes in FIFO order and waits for SlateDB to flush each write to durable storage. After a write is durable, the publisher updates the published basis (the latest transaction key, schema, and partition counters) on a watch channel. Callers of synchronous transactions wait for this durable outcome. Callers of asynchronous submissions receive their transaction key as soon as the pipeline queues the request.
