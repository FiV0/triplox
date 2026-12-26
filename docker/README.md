# Triplox Docker

Docker support for running Triplox with in-memory, local persisted, or remote S3-compatible storage.

## Building

For local development:

```bash
./docker/scripts/build-image.sh
```

This builds and tags the image as `triplox:latest` and `triplox:<short-sha>`.

## Published images

Release images are published to GitHub Container Registry:

```bash
docker pull ghcr.io/fiv0/triplox:0.1.0-alpha.2
```

Images are published only from release tags matching `vX.Y.Z`,
`vX.Y.Z-alpha.N`, or `vX.Y.Z-beta.N`. The tag version must match the Cargo
workspace version in the tagged commit.

Published tags:

- `X.Y.Z-alpha.N` or `X.Y.Z-beta.N` for prereleases.
- `X.Y.Z` and `X.Y` for stable releases.
- `X.Y.Z-snapshot` and `snapshot` for manual SNAPSHOT builds.
- `sha-<short-sha>` for traceability.

Docker publishing runs as part of the release workflow. To publish only the
Docker image for an existing release tag, run the `Docker Publish` workflow
manually in GitHub Actions, select the release tag as the workflow ref, and set
`mode` to `release`. To publish a SNAPSHOT image from a branch, select the
branch ref and set `mode` to `snapshot`.

## Running

### In-memory mode (default)

```bash
docker run -p 5490:5490 triplox:latest
```

### Local persisted mode

```bash
docker run -p 5490:5490 \
  -e TRIPLOX_STORAGE=local \
  -v triplox-data:/var/lib/triplox \
  triplox:latest
```

### Remote mode (S3-compatible with RustFS)

RustFS 1.0.0 stores objects in the Compose-managed `rustfs-data` volume.
No host disk setup is needed. Existing host-directory object-store data is
not migrated into this volume automatically.

#### Starting the stack

Using docker-compose:

```bash
docker compose -f docker/docker-compose.yml up --build
```

This starts:
- **RustFS** on port 9000 (S3 API) and 9001 (console)
- **Triplox** on port 5490 with SlateDB backed by RustFS

#### Inspecting object storage

Use the bundled RustFS CLI to list buckets and inspect the server:

```bash
docker compose -f docker/docker-compose.yml exec rc rc ls triplox/
docker compose -f docker/docker-compose.yml exec rc rc admin info cluster triplox
docker compose -f docker/docker-compose.yml logs -f rustfs
```

The `rc` service recreates its development alias on startup. Server logs are
not a per-request S3 trace.

#### Resetting the stack

Wipe all RustFS data and the local Triplox caches, and bring everything back to a
clean slate:

```bash
./docker/scripts/reset-remote-stack.sh
```

This runs `docker compose down -v`, removing the `rustfs-data` and
`triplox-log` volumes. After it finishes, re-run
`docker compose -f docker/docker-compose.yml up --build`.
Use `docker compose down` without `-v` to preserve data across restarts.

### Custom config

Mount your own config file and pass its path as an argument:

```bash
docker run -p 5490:5490 \
  -v ./my-config.toml:/etc/triplox/custom.toml \
  triplox:latest /etc/triplox/custom.toml
```

## Environment Variables

| Variable | Default | Description |
|---|---|---|
| `TRIPLOX_STORAGE` | `memory` | Storage mode: `dev`, `memory`, `local`, or `remote` |

## Ports

| Port | Protocol | Description |
|---|---|---|
| 5490 | HTTP/2 | Triplox Http endpoint |

## Volumes

| Path | Description |
|---|---|
| `/var/lib/triplox` | Persistent data directory (used in `local` mode) |
