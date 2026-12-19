<div align="center">

# `continuum`

**Agent Continuity Infrastructure: durable memory, verifiable knowledge, and persistent operational state for AI agents.**

[![CI](https://img.shields.io/github/actions/workflow/status/bigwalkdoe/continuum/ci.yml?branch=main&label=CI)](https://github.com/bigwalkdoe/continuum/actions/workflows/ci.yml)
[![License: Apache-2.0](https://img.shields.io/badge/license-Apache--2.0-blue.svg)](#license)
[![Built With Rust](https://img.shields.io/badge/built_with-Rust-CE422B.svg)](https://rust-lang.org)
[![MCP Compatible](https://img.shields.io/badge/MCP-compatible-8A2BE2.svg)](https://modelcontextprotocol.io)

[Why](#why) • [Status](#status) • [Features](#features) • [Getting Started](#getting-started) • [Usage](#usage) • [Development](#development) • [Project Structure](#project-structure) • [Contributing](#contributing) • [Security](#security) • [License](#license)

</div>

---

## Why Continuum?

AI agents lose context when a session ends: memory, decisions, and verification state scatter across chats and tools. Continuum is an open-core durability plane that gives agents a persistent, queryable memory with lifecycle tracking (candidate → accepted → verified → active → contested → superseded → archived), evidence evaluation, graph relationships, contradiction and cycle detection, ranked retrieval, and an MCP server so agents can read and write their own operational state across sessions.

## Status

- **Stage:** alpha
- **Owner:** [bigwalkdoe](https://github.com/bigwalkdoe)

## Features

- Memory plane for candidate, accepted, verified, active, contested, superseded, and archived memories
- Evidence evaluation and verification runs
- Graph relationships, contradiction detection, and dependency cycle detection
- Ranked memory retrieval and task-aware context compilation
- Sessions and recoverable checkpoints for cross-agent continuity
- Workspace-scoped synchronization, audit logging, and scope checks
- Input normalization and memory candidate extraction
- MCP stdio JSON-RPC server for tool discovery and invocation
- Axum admin API for organizations, workspaces, projects, agents, devices, and memories
- Open-core premium extension for weighted verification, relevance compilation, and feature gating
- PostgreSQL schema with workspace-scoped foreign keys and row-level security policies
- Docker Compose tooling for PostgreSQL and the admin API

## Getting Started

### Prerequisites

- Rust 1.100 or newer
- PostgreSQL 18 or newer for the database schema
- Docker and Docker Compose for the containerized stack

### Install

```bash
git clone https://github.com/bigwalkdoe/continuum.git
cd continuum
cargo build --workspace
```

### Run

Start the admin API locally:

```bash
cargo run --bin continuum -- --host 127.0.0.1 --port 8080
```

Start PostgreSQL and the admin API with Docker Compose:

```bash
docker compose up -d --wait
```

The compose stack exposes the admin API at `http://localhost:18081` and PostgreSQL at `localhost:15532`.

## Usage

Check API health:

```bash
curl http://127.0.0.1:8080/health
```

Create a workspace:

```bash
curl -X POST http://127.0.0.1:8080/workspaces \
  -H 'content-type: application/json' \
  -d '{"name":"ws1"}'
```

Create a memory and advance it through the lifecycle:

```bash
WORKSPACE="00000000-0000-0000-0000-000000000001"

MEMORY=$(curl -s -X POST http://127.0.0.1:8080/memories \
  -H 'content-type: application/json' \
  -d "{\"workspace_id\":\"$WORKSPACE\",\"memory_type\":\"fact\",\"title\":\"title\",\"content\":\"content\"}" | jq -r .id)

curl -X POST "http://127.0.0.1:8080/memories/$MEMORY/accept"
curl -X POST "http://127.0.0.1:8080/memories/$MEMORY/verify"
curl -X POST "http://127.0.0.1:8080/memories/$MEMORY/activate"
```

Load the database schema directly:

```bash
psql -d continuum -f db/schema.sql
```

## Development

Run formatting, linting, and tests:

```bash
cargo fmt --all --check
cargo clippy --workspace -- -D warnings
cargo test --workspace
```

Or use the workspace helper:

```bash
./scripts/dev.sh check
```

See [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) for the architecture specification.

## Project Structure

```text
.
├── continuum/              # Continuum binary and Axum server
├── crates/
│   ├── core/               # IDs, lifecycle states, scope checks
│   ├── memory/             # Memory types, evidence, and relations
│   ├── continuity/         # Sessions, checkpoints, and context packages
│   ├── retrieval/          # Ranked memory retrieval
│   ├── graph/              # Contradiction and cycle detection
│   ├── verification/       # Evidence evaluation and verification runs
│   ├── control/            # Synchronization and audit controls
│   ├── ingest/             # Input normalization and extraction
│   ├── mcp/                # MCP stdio JSON-RPC server
│   ├── admin/              # Admin domain types
│   ├── admin-api/          # Axum admin HTTP API
│   └── premium/            # Open-core premium extension
├── db/schema.sql           # PostgreSQL schema
├── docs/                   # Architecture documentation
├── scripts/dev.sh          # Development helper
├── Dockerfile              # Application image
├── Dockerfile.postgres     # PostgreSQL image with the schema
└── docker-compose.yml      # Local PostgreSQL and admin API stack
```

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md).

## Security

See [SECURITY.md](SECURITY.md).

## License

Apache-2.0 — see [LICENSE](LICENSE).
