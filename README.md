<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="img/logo_wordmark_dark.svg">
    <source media="(prefers-color-scheme: light)" srcset="img/logo_wordmark_light.svg">
    <img src="img/logo_wordmark_light.svg" alt="Triplox logo" width="600">
  </picture>
  <br>
  <br>
  <a href="https://triplox.xyz">
    <img alt="Website" src="https://img.shields.io/badge/website-triplox.xyz-blue.svg?style=flat-square">
  </a>
  <a href="https://www.apache.org/licenses/LICENSE-2.0">
    <img alt="License" src="https://img.shields.io/github/license/FiV0/triplox?style=flat-square">
  </a>
  <a href="https://discord.gg/JSaGCaVre">
    <img alt="Discord" src="https://img.shields.io/badge/discord-join-7289DA.svg?style=flat-square&logo=discord&logoColor=white">
  </a>
  <!-- <a href="https://crates.io/crates/triplox-client"> -->
  <!--   <img alt="crates.io" src="https://img.shields.io/crates/v/triplox-client.svg?style=flat-square"> -->
  <!-- </a> -->
</p>

> 🚧 **WARNING: Alpha Software** 🚧
> Triplox is alpha software. The index encoding has not yet stabilized. There will be ingestion and congestion issues. Incremental queries will likely be slow.

# Triplox

Triplox is a [Datomic](https://www.datomic.com/)-inspired general-purpose database on top of object storage. The storage layer of the engine is [SlateDB](https://github.com/slatedb/slatedb/), a key-value store on top of object-storage. It offers ACID transactions and [Datalog](https://en.wikipedia.org/wiki/Datalog), a logical query language. Incremental Datalog queries stream changes to query results as new data arrives.

The ideas of Triplox are roughly the following (in no particular order):
- Object storage centric. In it's final version Triplox should simply need a single (or likely two) S3 buckets for deployment. This is currently not the case. See [Architecture](###Architecture) below.
- The Datomic data model and API as main inspiration.
- A Client/Server architecture. I hope that this will open the door to ecosystems outside of the JVM.
- Incremental Datalog queries. You are able to dynamically subscribe and detach from incremental Datalog queries. See [this page](https://triplox.xyz/incremental-queries/overview/) for an introduction. Views can be built on top of
them. We use [Feldera](https://github.com/feldera/feldera)'s [DBSP](https://crates.io/crates/dbsp) crate under the hood.

### Getting started

The easiest way to test Triplox is to just pull the [docker image](https://github.com/FiV0/triplox/pkgs/container/triplox) and start an in-memory or local node.
```bash
docker pull ghcr.io/fiv0/triplox:0.1.0-alpha.9
docker run -p 5490:5490 ghcr.io/fiv0/triplox:0.1.0-alpha.9
```
This will start a Triplox server with an in-memory DB to which you can connect at 5490. If you want an persistent local node, you start the image with
```bash
docker run -p 5490:5490 -e TRIPLOX_STORAGE=local -v triplox-data:/var/lib/triplox  ghcr.io/fiv0/triplox:0.1.0-alpha.9
```
There is also the option to run Triplox in `dev` mode which creates a new in-memory DB on every connection and is particular useful for testing.
```bash
docker run -p 5490:5490 -e TRIPLOX_STORAGE=dev ghcr.io/fiv0/triplox:0.1.0-alpha.9
```
Afterwards you connect with your [favorite client](https://triplox.xyz/clients/overview/).

Please see [Operations](https://triplox.xyz/operations/overview/) to configure Triplox in a distributed setting.

### When should you use Triplox?

?

### Incremental Queries

Triplox supports [incremental queries](https://triplox.xyz/incremental-queries/overview/). A standard query delivers a result set at a given point in the transaction history. An incremental query first delivers this same result when it is registered and then subsequently delivers changes to the query result while new data is ingested.

Consider the query that finds all stock below its reorder threshold at different warehouse locations.
In the example the locations are Berlin and Hamburg and the low stock thresholds are 10 units for coffee and 8 units for tea.

```clojure
{:find [?warehouse ?product ?available]
 :where [[?s :stock/product ?p]
         [?s :stock/warehouse ?w]
         [?s :stock/available ?available]
         [?p :product/name ?product]
         [?p :product/reorder-at ?threshold]
         [?w :warehouse/name ?warehouse]
         [(< ?available ?threshold)]]}
```

Each transaction below changes the stock, and the query receives only the tuples that enter (`+`) or leave (`-`) the result set.

<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="img/incremental_stock_dark.svg">
    <source media="(prefers-color-scheme: light)" srcset="img/incremental_stock_light.svg">
    <img src="img/incremental_stock_light.svg" alt="Incremental low-stock query example">
  </picture>
</p>

Incremental queries use the same syntax as standard queries, meaning `or`, `or-join`, `not`, `not-join`, predicates, functions and aggregates are supported. (Recursive) rules are still on the TODO list as they require fix-point calculations via DBSP which I haven't touched yet. Also see
[this post](https://triplox.xyz/blog/triplox-log-2-incremental-queries-in-triplox/) for an overview of how incremental queries work
in Triplox.

If you want to understand or get a feeling for how Triplox deals with incremental queries you can have a look at
the [incremental tutorial](https://github.com/FiV0/triplox-incremental-tutorial). There is also a [Clerk notebook](https://github.com/FiV0/triplox/tree/34bdd7ee46be6b2e8c9ed4857996e53871087815/examples/clojure#live-stock-notebook) which shows an updating frontend via a local node.

### Clients

- [Rust](https://triplox.xyz/clients/rust/)
- [Clojure](https://triplox.xyz/clients/clojure/)
- [Java](https://triplox.xyz/clients/java/)

If you would like to create another client there is a [PROTOCOL](design/PROTOCOL.md) design doc that should help. Currently the
HTTP/2 server only supports a custom MessagePack encoding scheme. We plan to add support for `transit+json` and `transit+msgpack`
in the future.

### Architecture

By making object storage the single source of truth, you get separation of storage and compute. SlateDB has a single writer and many readers architecture and that directly translates to Triplox. Triplox sits in the traditional client/server camp. Queries run on the server. For example limiting your query results would be done with `:limit` in a EDN Datalog query instead of doing it application code side.

The layout of the indices and also SlateDB's focus are [OLTP](https://en.wikipedia.org/wiki/Online_transaction_processing) queries. If you expect columnar layout performance for [OLAP](https://en.wikipedia.org/wiki/Online_analytical_processing) style queries, Triplox is not the right fit. This doesn't mean Triplox doesn't support aggregates, it will just not beat something like [DuckDB](https://github.com/duckdb/duckdb) on these types of queries. Also keep in mind that the architecture favors read heavy workloads. Triplox is currently single writer.

A typical setup for Triplox with 3 nodes (1 primary writer node + 2 readers nodes) would then roughly look like the diagram below.
Transactions get send to the log to get a [total-order](https://en.wikipedia.org/wiki/Total_order) and then indexed through
the primary indexing node into SlateDB. Reads can then be served from the primary node immediately and form any reader node
as soon as the reader nodes receive new WALs (Write-Ahead Logs) from Object Storage.

There are some design decisions that still are up for grabs. In particular the external log has been a thorn in my side and I would like to get rid of it. See [Open Questions > Log](https://triplox.xyz/roadmap/open-questions/#log) on the website.

```mermaid
%%{init: {"layout": "dagre", "flowchart": {"nodeSpacing": 60, "rankSpacing": 80}}}%%
flowchart TB
    subgraph S3["Object Storage (S3)"]
        SW["<span style='display:inline-block;min-width:220px'>SlateDB<br/>(Writer)</span>"]
        SR1["<span style='display:inline-block;min-width:220px'>SlateDB<br/>(Reader 1)</span>"]
        SR2["<span style='display:inline-block;min-width:220px'>SlateDB<br/>(Reader 2)</span>"]
    end

    subgraph WN["Writer Node"]
        IDX["<span style='display:inline-block;min-width:220px'>Indexer</span>"]
    end
    subgraph RN1[" "]
        R1["<span style='display:inline-block;min-width:220px'>Reader Node 1</span>"]
    end
    subgraph RN2[" "]
        R2["<span style='display:inline-block;min-width:220px'>Reader Node 2</span>"]
    end

    subgraph LOG["Log (Kafka, S2, WAL3, etc.)"]
        TX["<span style='display:inline-block;min-width:220px'>tx0&nbsp;│&nbsp;tx1&nbsp;│&nbsp;tx2&nbsp;│&nbsp;tx3&nbsp;│&nbsp;tx4&nbsp;│&nbsp;...</span>"]
    end

    P1["<span style='display:inline-block;min-width:220px'>&nbsp;</span>"]
    P2["<span style='display:inline-block;min-width:220px'>&nbsp;</span>"]

    SW <-->|read/write| WN
    SR1 -->|read| RN1
    SR2 -->|read| RN2
    WN -->|write| LOG
    TX -->|"read<br/>Transactions"| IDX
    R1 ~~~ P1
    R2 ~~~ P2

    %% Borderless reader labels match the Writer Node size; P1/P2 are invisible spacers that keep the column order
    classDef label fill:none,stroke:none
    classDef ghost fill:none,stroke:none,color:transparent
    class R1,R2 label
    class P1,P2 ghost
```

### Getting involved

This project is very much WIP. Discussions and feedback happen on [Discord](https://discord.gg/JSaGCaVre).

There is lots of things to work on. Feel free to open tickets for features, bugs or general ideas.
If you are building something more involved it's likely better to discuss it first
(either on Discord or in a ticket) and see if it fits the projects scope.

There are some more open questions that I tried to write down on the [website](https://triplox.xyz/roadmap/open-questions/)

### Acknowledgements

The primary inspiration is Datomic and you will see it's impact throughout the project. [Mentat](https://github.com/mozilla/mentat) (from which the edn crate is copied) has been a great inspiration and help in designing the transaction pipeline of Triplox.
The folks at [Feldera](https://github.com/feldera/feldera) have created the very clean and elegant DBSP theory without the incremental queries would not be possible.

### Compatibility

The goal is not to have a 1-to-1 correspondence of features with Datomic. Datomic is the main inspiration and we'll strive to stay
close to the Datomic APIs, but don't plan for feature parity nor identical behavior in all cases. The main differences will currently show up in the transaction pipeline. I am currently not dealing with schema updates. There might also be edge cases where the
transaction pipeline semantics slightly differ. There are currently two separate query
engines at play, one for standard queries and one for incremental queries (at some point in the future these [might converge](https://triplox.xyz/roadmap/roadmap/#collapsing-the-dbsp-gap-and-removing-the-standard-query-engine)).
It should generally be the case that the standard query engine supports a superset of queries the incremental engine supports.

### About

Some of the ideas of this repository have been explored in [hooray2](https://github.com/fiV0/hooray2), a simpler in-memory Datalog
engine. Especially WCOJ (Worst-case optimal joins) and Datalog to DBSP compilation have been explored there. It often
serves as a testbed of ideas for Triplox.

### Licence

Triplox is licensed under the Apache License, Version 2.0.

The [edn](edn/) crate was orginally copied from [mentat](https://github.com/mozilla/mentat) and is also licenced under Apache Licence, Version 2.0.
