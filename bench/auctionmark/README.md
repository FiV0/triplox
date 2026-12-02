# AuctionMark

This directory holds a Triplox port of the [BenchBase](https://github.com/cmu-db/benchbase) AuctionMark benchmark. AuctionMark is an OLTP workload that models an online auction site. The benchmark runs on [benchy](https://github.com/FiV0/benchy).

A run has two stages:

1. The load stage installs the schema and generates users, items, bids and watches. Each load step is a timed setup stage.
2. The OLTP stage runs a weighted mix of procedures on a pool of worker threads. A background job runs `check-winning-bid` and `post-auction` every 10 seconds.

All workers share one connection, because `TriploxNode` is thread-safe.

## Procedures

| Procedure | Weight |
|---|---|
| `get-item` | 40 |
| `new-bid` | 18 |
| `new-item` | 10 |
| `get-user-info` | 10 |
| `new-user` | 5 |
| `get-watched-items` | 5 |
| `new-feedback` | 3 |
| `new-purchase` | 2 |
| `new-comment` | 2 |
| `update-item` | 2 |
| `get-comment` | 2 |
| `new-comment-response` | 1 |

## Run with Docker Compose

Docker Compose starts RustFS, a Triplox server with remote storage, and the benchmark:

```bash
cd bench/auctionmark
docker compose up --build
```

The `benchmark` service reads `SCALE_FACTOR`, `THREADS` and `DURATION` from its environment.

## Run against an existing server

```bash
cd bench/auctionmark
clojure -M:run --host localhost --port 5490 --scale-factor 0.01 --threads 8 --duration 60
```

The scale factor sets the data size. A scale factor of 1 loads 1,000,000 users and 10,000,000 items. `--seed` sets the random seed. `--report PATH` appends the benchy events and the summary to PATH as JSON Lines. `--help` shows all options.

At the end of a run, the benchmark prints the status, the throughput and a table with latency percentiles for each procedure.

## Tests

The tests run against a Triplox dev node. A dev node gives each connection its own in-memory database.

```bash
docker run -p 5490:5490 -e TRIPLOX_STORAGE=dev ghcr.io/fiv0/triplox:0.1.0-alpha.8
cd bench/auctionmark
clojure -X:test
```

To use a different server, set `-Dtriplox.host` and `-Dtriplox.port`.

## Live-query workload

This experiment measures how many independent incremental queries Triplox can keep
fresh while AuctionMark transactions change their results.

`clojure -M:sync` runs the live-query workload. Use the disposable launcher below for a reproducible local run.

### Build and run

From the repository root:

```bash
cargo build --release --bin triplox
(cd triplox-jvm && ./gradlew publishMavenPublicationToMavenLocal \
  -PtriploxVersion=0.1.0-incremental-auctionmark-SNAPSHOT -PsignAllPublications=false)
python3 bench/auctionmark/run-sync.py
```

The launcher starts RustFS and a Triplox server with [`server.toml`](server.toml),
runs the driver and writes results to `target/auctionmark-sync/<timestamp>/`.
Arguments after `--` go to the Clojure driver.

### Workload

The driver loads a fixture (default 200 users, 1,000 items, seed 42) into a fresh
database and opens five live queries per user.It then writes AuctionMark transactions
at `--rate` (default 5/s) for `--warmup` + `--duration` seconds. The run fails if
results diverge from ordinary queries, a subscription fails, the achieved rate is
below 90% or no probe was taken.

### Scaling

Small table if changed subscriptions per tx should be kept constant.

| Queries | Users  | Items   | Changed per tx, A | Changed per tx, B | Watchers per hot item |
|---------|--------|---------|-------------------|-------------------|-----------------------|
| 1,000   | 200    | 1,000   | ~2 (0.2%)         | ~25               | 50                    |
| 10,000  | 2,000  | 10,000  | ~2 (0.02%)        | ~250              | 500                   |
| 100,000 | 20,000 | 100,000 | ~2 (0.002%)       | ~2,500            | 5,000                 |

### What the measurements mean

Each subscription has a reader thread from the JVM library and a virtual consumer thread
that applies its deltas. Readers are virtual threads on Java 24+. The launcher also counts
OS threads, because a blocked virtual thread can still hold its OS thread.

The server sends one delta per SlateDB WAL batch, with the tx-key of the last transaction in
the batch. A batch that does not change a result sends an empty delta. Correctness is checked
outside the timed window, twice. Each primed result must equal the query at its registration
tx-key. At the end, every client result must equal the query at the tx-key that it reached.

Freshness is measured with probes. A probe is the first transaction that commits at least
`--probe-ms` (500 ms) after the previous probe. Its catch-up time runs from just before the
transaction call until every subscription reached it. `final-catch-up-ms` measures the last
transaction the same way. A 300 second run has about 500 probes, so look at the count before
you read tail percentiles. Procedure reads and client work use the same CPU, so a low write
rate can mean a client bottleneck.

Every 500 ms the launcher reads RSS, CPU time, OS threads and open files for the server and
client process trees from `/proc`. It also reads `docker stats` for RustFS. Samples go to
`processes.jsonl` and `containers.jsonl`, and peaks go to `resources.json` and to
`report.json` as `resources`. These numbers do not fail the run. Only the hard limits on the
client (2 GiB) and RustFS (768 MiB) can stop a process.

### WAL flush versus CDC polling

Flush interval - the schedule of often SlateDB writes WAL files to object storage.
Poll interval - how often Triplox's incremental CDC reader checks for newly visible WAL files.

This RustFS demo sets a 500 ms flush interval. Actual writes take additional time.
`src/incremental/cdc.rs` keeps its 200 ms polling interval, so polling phase and object-store
latency are material parts of the measured catch-up time.

### Incremental AuctionMark tests

```bash
# In a separate terminal, add the [incremental] section of server.toml to a dev config:
cargo run -- config/triplox-dev.toml
# Then:
(cd bench/auctionmark && clojure -X:test)
```

### Flush interval pressure

A short flush interval makes results fresher. SlateDB writes buffered WAL data to
RustFS sooner, so the server sees each transaction sooner. The cost is more and
smaller WAL objects, and that puts pressure on two places.

RustFS receives a lot of WAL files and listening becomes expensive as SlateDB only deletes WAL files only after a flush
to L0.

A shorter interval creates more batches per second for the incremental query inboxes, so the inbox fills sooner.

For AuctionMark experiments try to use at least 2 cores for RustFS and at least 2 (better 6 or so) merger threads.
Do not make the flush interval small without checking RustFS first. Do make sure the RustFS CPU quota can deal with
the load.
