# Continuum

Agent Continuity Infrastructure (ACI): an independent infrastructure layer that gives AI agents durable memory, verifiable knowledge, persistent operational state, and cross-session continuity.

## Status

- **Stage:** alpha / active development
- **Owner:** [bigwalkdoe](https://github.com/bigwalkdoe)

## Features

- **Memory plane**: captures, stores, indexes, relates, and maintains facts, events, decisions, and procedures with a versioned lifecycle (`candidate`, `accepted`, `verified`, `active`), evidence, and graph relations.
- **Continuity plane**: reconstructs operational state through sessions, checkpoints, and task-aware context compilation.
- **Control plane**: handles synchronization, audit logs, and workspace-scope enforcement.
- **Verification and graph checks**: evidence evaluation, contradiction detection, and cycle detection across memory relations.
- **MCP server**: stdio JSON-RPC MCP server (`continuum-mcp`) with `initialize`, `tools/list`, and `tools/call`.
- **Admin API**: Axum HTTP API (`continuum-admin-api`) for organizations, workspaces, projects, agents, devices, and memory lifecycle operations.
- **PostgreSQL schema**: 17-table schema in `db/schema.sql` with composite workspace-scoped foreign keys, row-level security policies, and an immutability trigger on memory events.
- **Docker dev tooling**: `Dockerfile`, `Dockerfile.postgres`, and `docker-compose.yml` for a local PostgreSQL 18 + admin API stack, plus `scripts/dev.sh`.

## Getting Started

### Prerequisites

- Rust 1.100 or newer
- PostgreSQL 18 or newer (optional for the admin API, which currently uses in-memory state; required when applying `db/schema.sql`)
- Docker and Docker Compose (optional, for the containerized stack)

### Install

```bash
git clone https://github.com/bigwalkdoe/continuum.git
cd continuum
cargo build --workspace
```

Or build and start the containerized stack:

```bash
docker compose up -d --wait
```

### Run

Start the admin API locally:

```bash
cargo run --bin continuum -- --host 127.0.0.1 --port 8080
```

Or run it with Docker Compose:

```bash
docker compose up -d --wait
```

The compose stack exposes the admin API at `http://localhost:18081` and PostgreSQL at `localhost:15532` (database `continuum`, user `continuum`, password `continuum`). The postgres image is built from `Dockerfile.postgres`, which loads `db/schema.sql` on first init.

`scripts/dev.sh` wraps common commands:

```bash
./scripts/dev.sh build
./scripts/dev.sh test
./scripts/dev.sh run
./scripts/dev.sh up
./scripts/dev.sh down
./scripts/dev.sh check
```

## Usage

Health check:

```bash
curl http://127.0.0.1:8080/health
```

Create a workspace and a memory, then run it through the memory lifecycle:

```bash
WORKSPACE=$(curl -s -X POST http://127.0.0.1:8080/workspaces \
  -H 'content-type: application/json' \
  -d '{"name":"ws1"}' | jq -r .id)

MEMORY=$(curl -s -X POST http://127.0.0.1:8080/memories \
  -H 'content-type: application/json' \
  -d "{\"workspace_id\":\"$WORKSPACE\",\"memory_type\":\"fact\",\"title\":\"title\",\"content\":\"content\"}" | jq -r .id)

curl -X POST http://127.0.0.1:8080/memories/$MEMORY/accept
curl -X POST http://127.0.0.1:8080/memories/$MEMORY/verify
curl -X POST http://127.0.0.1:8080/memories/$MEMORY/activate
```

Admin API routes: `/health`, `/organizations`, `/workspaces`, `/projects`, `/agents`, `/devices`, `/memories`, and the memory lifecycle endpoints `/memories/:id/accept`, `/memories/:id/verify`, and `/memories/:id/activate`.

Load the database schema directly:

```bash
createdb continuum
psql -d continuum -f db/schema.sql
```

## Development

```bash
cargo fmt --all --check
cargo clippy --workspace -- -D warnings
cargo test --workspace
```

Or run all checks through the helper script:

```bash
./scripts/dev.sh check
```

See [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) for the full architecture specification.

## Project Structure

```text
.
├── continuum/              # The continuum binary (CLI + Axum server)
├── crates/
│   ├── core/               # Shared IDs, lifecycle states, workspace scope checks
│   ├── memory/             # Memory lifecycle, evidence, verification, relations
│   ├── continuity/         # Sessions, checkpoints, context compilation
│   ├── retrieval/          # Ranked memory retrieval
│   ├── graph/              # Contradiction and cycle detection
│   ├── verification/       # Evidence evaluation and verification runs
│   ├── control/            # Sync outbox, audit log, scope enforcement
│   ├── ingest/             # Input normalization and extraction traits
│   ├── mcp/                # MCP stdio JSON-RPC server
│   ├── admin/              # Admin domain types
│   └── admin-api/          # Axum admin API
├── db/schema.sql           # PostgreSQL 18 schema
├── docs/ARCHITECTURE.md    # Architecture specification
├── scripts/dev.sh          # Development helper
├── Dockerfile              # Application image
├── Dockerfile.postgres     # PostgreSQL image with schema preloaded
└── docker-compose.yml      # Local PostgreSQL + admin API stack
```

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md).

## Security

See [SECURITY.md](SECURITY.md).

## License

Apache-2.0 - see [LICENSE](LICENSE).
