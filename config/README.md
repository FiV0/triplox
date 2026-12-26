# Triplox Configs

TOML configuration files let you run triplox directly with `cargo run`.
Pick a file that matches your storage backend and pass its path as the first argument:

```bash
cargo run -- config/triplox.toml
```

If you pass no argument, triplox loads `config/triplox.toml` by default (see `src/main.rs`).

Each mode uses one SlateDB database as the sole durable store through the `[storage]` section:

| Mode | `[storage].type` | File | Notes |
| --- | --- | --- | --- |
| dev | `dev` | `triplox-dev.toml` | Runs a fresh in-memory node per connection |
| memory | `memory` | `triplox.toml` | In-process, no persistence, default |
| local | `local` | `triplox-local.toml` | Persistent local filesystem at `./data/` |
| remote | `remote` | `triplox-remote.toml` | S3-compatible storage (RustFS) at `http://localhost:9000` |

## Run locally against RustFS in Docker

You can test the remote-storage code path locally while RustFS runs in Docker.

1. Start RustFS and create the bucket:

```bash
docker compose -f docker/docker-compose.yml up rustfs createbucket
```

`createbucket` exits after it creates the `triplox` bucket.
`rustfs` stays running on `localhost:9000` (S3 API) and `localhost:9001` (console).

2. Start triplox locally:

```bash
cargo run -- config/triplox-remote.toml
cargo run --release -- config/triplox-remote.toml
```

The SlateDB disk cache lives at `/tmp/triplox-disk/cache/`, and DBSP incremental query storage lives at `/tmp/triplox-disk/dbsp/`.
Both directories derive from `[storage].cache_path`.

3. Wipe RustFS contents and local disk caches before a clean run:

```bash
./config/scripts/reset-local-remote.sh
```
