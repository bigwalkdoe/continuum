# Continuum

Agent Continuity Infrastructure (ACI) - an independent infrastructure layer that gives AI agents durable memory, verifiable knowledge, persistent operational state, and cross-session continuity.

## Architecture

Three planes deployed as a modular monolith:
- **Memory Plane** - captures, stores, indexes, relates, and maintains information
- **Continuity Plane** - reconstructs operational state and supplies correct context to agents
- **Control Plane** - controls access, policies, synchronization, governance, and execution requirements

## Project Layout

```
continuum/
├── Cargo.toml              # Workspace root
├── db/
│   └── schema.sql          # PostgreSQL starting migration spec
├── docs/
│   └── ARCHITECTURE.md     # Full architecture proposal v1.0
└── crates/
    ├── core/               # Shared types, IDs, state machines, traceability
    ├── memory/             # Memory lifecycle, evidence, verification, relations
    ├── continuity/         # Sessions, checkpoints, context compilation
    ├── control/            # Sync, audit, scope enforcement
    ├── ingest/             # Normalizer, Extractor traits
    ├── mcp/                # MCP tool registry
    └── admin/              # Admin API for org/workspace/project/agent/device creation
```

## Build and Test

```bash
# Build all crates
cargo build --workspace

# Run all tests
cargo test --workspace

# Check formatting
cargo fmt --all --check

# Lint
cargo clippy --workspace -- -D warnings
```

## Database

The PostgreSQL schema is in `db/schema.sql`. It requires:
- PostgreSQL 18+
- pgvector extension (for semantic embeddings)
- hnsw extension (for vector indexing)

```bash
# Load schema into a database
createdb continuum
psql -d continuum -f db/schema.sql
```
