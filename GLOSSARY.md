# Triplox Glossary

This glossary explains the high-level concepts in Triplox to help you understand the system architecture.

---

## Datalog Query Concepts

Triplox uses a Datalog-inspired query language to retrieve data from the database. Queries are declarative, meaning you describe what data you want rather than how to fetch it.

The query language uses **variables** (prefixed with `?`) to represent unknown values you want to find, and **patterns** that match against entity-attribute-value triples in the database. Queries consist of a **find specification** (which variables to return) and **where clauses** that constrain the data.

Where clauses can express complex logic through triple patterns, negation (Not), conjunction (And), disjunction (Or), and specialized joins (NotJoin, OrJoin). The query compiler analyzes these patterns to determine the most efficient execution plan, selecting appropriate indices and join strategies to retrieve the requested data.

---

## Index Types

To enable efficient queries from different perspectives, Triplox maintains five different index views of the same data: **EAV** (Entity-Attribute-Value), **AVE** (Attribute-Value-Entity), **AEV** (Attribute-Entity-Value), **AE** (Attribute-Entity), and **AV** (Attribute-Value).

Each index orders the data differently, optimizing for specific query patterns. For example, EAV is ideal when you know the entity and want to look up its attributes, while AVE is perfect when searching for entities by a specific attribute-value combination.

This multi-index strategy represents a classic database trade-off: write amplification (storing data in five different ways) in exchange for read performance (always having an optimized index for your query pattern). The query compiler automatically selects the best index based on which parts of your query pattern are known versus unknown.

---

## Indexer

The indexer is the write-side component responsible for transforming transaction data into queryable structures. It receives transactions in order from a queue on the server and materializes them across all five index views simultaneously.

The indexer takes incoming transaction operations, determines how they affect each index view, and writes the appropriate key-value pairs to storage. This process ensures that no matter what kind of query you run later, there's always an optimized index available to serve it efficiently.

The indexer enables the system's query performance—without it, querying would require scanning through all the data to find what is relevant.

---

## Node

The node is the central component that applications interact with, acting as the "database instance" that provides a unified interface for both submitting transactions and running queries.

When you submit a transaction to a node, it assigns the transaction a unique ID and timestamp and places it in a queue. The indexer then takes the transaction from the queue and updates the indices. When you query a node, it uses the query compiler to analyze your Datalog query and execute it against the indexed data.

The node encapsulates the complexity of the underlying components and presents a clean database-like API.

---

## Query Compiler

The query compiler is the read-side component that transforms declarative Datalog queries into efficient execution plans. It analyzes query patterns to understand which parts are known (constants) and which parts are unknown (variables), then selects the optimal index view to use.

Beyond index selection, the query compiler establishes a variable order for patterns and executes the resulting extenders with a multi-way Generic Join over the indexed data.

The query compiler's job is to make queries fast without requiring users to understand the underlying index structure. You write declarative queries expressing what you want, and the compiler figures out the best way to get it.

---

## Storage Layer

The storage layer provides persistent key-value storage for the indexed data. Triplox uses SlateDB, an embedded database that handles the low-level details of writing data to disk and reading it back efficiently.

The storage layer supports both in-memory and persistent backends, allowing you to choose between performance and durability based on your needs. In-memory storage is useful for testing or scenarios where data can be regenerated, while persistent storage ensures data survives across restarts.

All indexed data created by the indexer is ultimately stored in this layer. When the query compiler executes a query, it reads from the storage layer using the chosen index view. The storage layer serves as the foundation that makes the entire query system possible.

---

## Transaction

A transaction is a unit of change submitted to the database. It represents a batch of operations that modify data—adding new facts, updating existing information, or removing data. Each transaction is atomic, meaning all operations within it succeed or fail together.

When you submit a transaction to a node, it begins a journey through the system: first, it's placed in a queue and receives a unique transaction ID and timestamp. Next, the indexer takes the transaction from the queue and updates all relevant index views. Finally, the changes are persisted to the storage layer and made queryable.

Transactions enable ordered, consistent changes to the database state. The transaction ID creates a total ordering of all modifications, allowing the system to reconstruct any historical state and reason about the sequence of changes over time.
