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

## Why not vector RAG?

Vector RAG answers "what is semantically similar?" Continuum answers "what is known, supported, and current?" A retrieved chunk is not a verified fact: it has no lifecycle, no evidence trail, and no way to supersede a stale conclusion without leaving contradictory copies behind.

Continuum tracks each memory through a lifecycle (candidate → accepted → verified → active → contested → superseded → archived), records the authority and evidence behind it, detects contradictions and dependency cycles, and lets agents read and write their own operational state across sessions over MCP. Use RAG for discovery; use Continuum for the state agents must act on.

## Status

• **Stage:** alpha
• **Owner:** [bigwalkdoe](https://github.com/bigwalkdoe)
• **Roadmap:** [docs/ROADMAP.md](docs/ROADMAP.md) — remaining work (cloud
  control plane, agent hooks)

## Features

• Memory plane for candidate, accepted, verified, active, contested, superseded, and archived memories
• Evidence evaluation and verification runs, including weighted premium scoring behind a feature gate
• Graph relationships, contradiction detection, and dependency cycle detection
• Ranked memory retrieval and task-aware context compilation
• Outbound webhooks with HMAC signing, retry/backoff, dead-lettering, and replay
• Sessions and recoverable checkpoints for cross-agent continuity
• Workspace-scoped sync outbox and monotonic per-node cursors, audit logging, and scope checks
• Cross-device replication via push-side sync consumer and pull-side sync puller with authenticated bearer tokens
• Input normalization and memory candidate extraction
• MCP stdio JSON-RPC server (twenty-five tools) for tool discovery and invocation
• Typed Python, TypeScript/Node, and Go SDKs (sync-only v0.1) for the memory plane, covered by a shared 14-scenario contract suite
• Axum admin API for organizations, workspaces, projects, agents, devices, and memories
• Envelope encryption at rest (AES-256-GCM) with KEK-wrapped DEKs and pluggable KMS provider
• Optional application-layer TLS via rustls
• Open-core premium extension for weighted verification, relevance compilation, and feature gating
• PostgreSQL schema with workspace-scoped foreign keys and row-level security policies
• Migration runner (`continuum-migrate`) for schema upgrades with tracking and baseline support
• Docker Compose tooling for PostgreSQL and the admin API

## Open core

Continuum is open core. The core durability plane: the memory lifecycle, MCP server, Axum admin API, and PostgreSQL schema: is Apache-2.0 forever.

Premium capabilities (weighted verification, relevance compilation, and feature gating) live in commercial builds. The `crates/premium` crate ships in-repo under Apache-2.0 and is wired into the admin API and MCP server behind a configurable feature gate (see below); it is not a separate deployment yet.

## Getting Started

### Prerequisites

• Rust 1.100 or newer
• PostgreSQL 18 or newer for the database schema
• Docker and Docker Compose for the containerized stack

### Install

```bash
git clone https://github.com/bigwalkdoe/continuum.git
cd continuum
cargo build --workspace
```

### Run

The admin API persists to PostgreSQL, so start the database first:

```bash
export CONTINUUM_POSTGRES_PASSWORD='<strong secret>'
docker compose up -d --wait postgres
```

Then run the admin API against it:

```bash
export DATABASE_URL='postgres://continuum_app:<strong-secret>@localhost:15532/continuum'
export CONTINUUM_API_TOKENS='[{"token":"dev-token","organization_ids":["*"],"workspace_ids":["*"],"manage_orgs":true}]'
cargo run --bin continuum -- --host 127.0.0.1 --port 8080
```

`CONTINUUM_DATABASE_URL` is required when running through Docker Compose (bare
metal reads `DATABASE_URL`): the API refuses to start without it, and rejects
URLs containing repository-default credentials. `HOST` and `PORT` environment
variables are also honored (CLI flags win).

## Database secrets

The PostgreSQL `continuum_app` role is created without a password in
`db/schema.sql`. Before the API can connect, set a strong password on the
role (for example `ALTER ROLE continuum_app WITH PASSWORD '<strong secret>'`)
and include it in `CONTINUUM_DATABASE_URL`. Never commit credentials to the
repository; store them in a secret store or environment.

### Rotation

1. Set a new password on the `continuum_app` role while the old one is still
   valid (`ALTER ROLE continuum_app WITH PASSWORD '<new secret>'`).
2. Update `CONTINUUM_DATABASE_URL` to use the new password.
3. Restart the admin API container/process.
4. Once the old password is no longer needed, rotate it again or revoke it.

Every admin route except `GET /health` requires `Authorization: Bearer <token>`. `CONTINUUM_API_TOKENS` is a JSON array of entries shaped `{"token": "...", "organization_ids": ["uuid|*"], "workspace_ids": ["uuid|*"], "manage_orgs": false, "manage_critical_memories": false}`. `"*"` in either ID list grants every organization/workspace; `manage_orgs` permits creating organizations, and the creating token is automatically granted the new organization. `manage_critical_memories` is a separate privilege required to promote or demote critical memories; it is not implied by `manage_orgs` and should be granted only to operator-approved tokens. Missing, malformed, or unknown tokens return `401`; a valid token outside scope returns `403` on writes and `404` on reads/transitions, and list endpoints are filtered to allowed tenants. If `CONTINUUM_API_TOKENS` is unset or empty, the API refuses to start (fail closed). Keep tokens in a secret store or environment, not the repository; replace `dev-token` with a real secret.

The admin API binds to loopback (`127.0.0.1`) by default and refuses to bind a non-loopback address (`0.0.0.0`, `::`, or any other interface) unless you pass `--allow-remote` or set `CONTINUUM_ALLOW_REMOTE=1`. The override logs a warning; non-loopback exposure is still only as safe as the token scopes you configure, so keep the API on loopback or behind a trusted network. Bind addresses must be numeric IP literals; hostnames (such as `localhost`) are not supported, even with the override.

### Encryption at rest

Envelope encryption for sensitive fields is opt-in and off by default. Enable it before starting the API:

- `CONTINUUM_ENCRYPTION_ENABLED=1` — activates envelope encryption for `memories.content`, `memory_versions.content`, and `memory_events.payload`. Existing plaintext rows remain readable; new writes store ciphertext in the `*_encrypted`/`*_kek_version`/`*_wrapped_key` columns and a placeholder in the legacy plaintext column. If encryption is enabled but misconfigured (missing/weak key source, unknown provider), the binary fails closed at startup.
- `CONTINUUM_ENC_KEY_PROVIDER=file` — KEK provider (only `file` is implemented; `kms` is reserved for a future provider).
- `CONTINUUM_ENC_KEY_ID=continuum-enc-key` and `CONTINUUM_ENC_KEY_VERSION=v1` — logical key id and active key version recorded with each envelope.
- `CONTINUUM_ENC_KEY_FILE=/path/to/kek` — key file that must not be accessible by group/others (`chmod 600`); accepts 32 raw bytes, a base64-encoded 32-byte key, or a JSON keyring `{"keys":{"v1":"<base64 32-byte key>","v2":"<base64 32-byte key>"}}`. Alternatively set `CONTINUUM_ENC_KEY_B64=<base64 32-byte key>` (set only one of the file/base64 variables).

Each write generates a fresh random 256-bit DEK, encrypts the field with AES-256-GCM, and wraps the DEK under the active KEK. To rotate, add a new version to the JSON keyring file, update `CONTINUUM_ENC_KEY_VERSION`, and restart: existing envelopes keep their original `*_kek_version` and remain decryptable while new writes use the active version. Retain old versions until an offline re-wrap/retirement job is run (no automatic re-wrap job ships in this phase). Back up key material separately from database backups; losing the KEK means losing the ability to decrypt existing ciphertext. Titles, metadata, and timestamps remain plaintext for indexing/RLS — do not put secrets there.

Version history (`memory_versions`) is also encrypted at rest and is decrypted on read through the store API. Memory event payloads (`memory_events.payload`) are encrypted at rest; their `payload_hash` column hashes the stored ciphertext envelope (not the plaintext) so the database cannot be used as an offline confirmation oracle for low-entropy payloads. Encrypted fields are opaque ciphertext: the service does not perform full-text or semantic search over them, skips embedding generation for encrypted writes, and SQL exact-content dedupe applies only to plaintext rows.

Phase 3 sync encryption: when envelope encryption is active on the sender, the sync outbox ships the opaque encrypted envelope (`payload_encrypted`, `payload_kek_version`, `payload_wrapped_key`) instead of the decrypted payload, so sensitive payloads never travel decrypted over the wire. The receiver stores the envelope directly at rest and decrypts only for projection, skipping projection when the sender's KEK is unavailable (fail-soft; the encrypted row remains for later). Plaintext-over-wire remains when the sender has encryption disabled; enable encryption on both endpoints for end-to-end secrecy in transit.

### Premium feature gate

Premium capabilities are gated behind `CONTINUUM_PREMIUM_ENABLED` (truthy values `1`, `true`, `yes`, case-insensitive; unset or anything else disables premium). When disabled, `POST /memories/{id}/verify-premium` returns `403` without changing memory state, the MCP tool `continuum_verify_memory_premium` errors, and `GET /premium/status` reports `premium_available: false`. When enabled, verification returns a weighted score in [0,1] derived from evidence type, confidence, and supporting/contradicting/contextual relationships: corroborating items combine via a noisy-OR, contradicting items discount the accumulated score, and a score >= 0.75 counts as verified. The score and outcome are recorded in a verification run. Missing confidence defaults to 0.8. Task-aware compilation with `compiler_version: "premium-v1"` uses keyword relevance when premium is enabled and otherwise falls back to the standard compiler. The open-core endpoints (`POST /memories/{id}/verify`) remain available either way.

### TLS in transit

The admin API speaks plain HTTP on loopback by default (loopback traffic never leaves the host). To enable application-layer TLS, set both `CONTINUUM_TLS_CERT_FILE` (PEM certificate chain) and `CONTINUUM_TLS_KEY_FILE` (PEM private key); the server serves HTTPS using rustls. Setting only one of the pair or providing unreadable/invalid PEM material fails closed at startup.

Production deployments that expose the API on a non-loopback address must terminate TLS at ingress (load balancer, reverse proxy, or Cloudflare) or enable application-layer TLS. A plain-HTTP production exposure is a misconfiguration; the binary logs a warning when binding a non-loopback address without app TLS. The Docker Compose example publishes `http://localhost:18081` for local development only. The replication client already uses HTTPS (`rustls`) and refuses plain HTTP to non-loopback hosts, and requires `CONTINUUM_SYNC_AUTH_TOKEN`.

Or start PostgreSQL and the admin API together with Docker Compose:

```bash
export CONTINUUM_POSTGRES_PASSWORD='<strong secret>'
export CONTINUUM_DATABASE_URL='postgres://continuum_app:<strong-secret>@localhost:15532/continuum'
export CONTINUUM_API_TOKENS='[{"token":"dev-token","organization_ids":["*"],"workspace_ids":["*"],"manage_orgs":true}]'
docker compose up -d --wait
```

The compose stack exposes the admin API at `http://localhost:18081`. PostgreSQL
is bound to `127.0.0.1:15532` (loopback only) so it is not exposed on
non-loopback interfaces by default. The API container binds `0.0.0.0` inside
the container (required for port mapping) and opts in explicitly with
`CONTINUUM_ALLOW_REMOTE=1`, so the documented container path starts without
weakening the loopback default for bare-metal runs. Export
`CONTINUUM_POSTGRES_PASSWORD`, `CONTINUUM_DATABASE_URL`, and
`CONTINUUM_API_TOKENS` before `docker compose up`; the stack refuses to start
without them.

The schema in `db/schema.sql` is applied only when the PostgreSQL volume is first created. It is kept in sync with the migration chain, so a fresh volume gets the complete schema (CI verifies this on the `Schema base (fresh install)` job). For a schema change on an existing volume, apply the migrations in `db/migrations/` in order — in production this is automatic: the Fly deploy runs `continuum-migrate` as a release command before new traffic (it records applied files in `schema_migrations` and is a no-op when current). Locally: `cargo run --bin continuum-migrate -- --dir db/migrations`, or check state with `--status`. To bootstrap an environment that was migrated manually (e.g. production), run `continuum-migrate --baseline` once to record the current files as applied without executing them — only when the full chain is already present. Applying a single migration by hand still works (`psql "$DATABASE_URL" -f db/migrations/002_app_role_and_rls.sql`), but then record it (`INSERT INTO schema_migrations (filename) VALUES ('002_...sql')`) so the runner doesn't re-apply it; or recreate the volume with `docker compose down -v` (this deletes local data). The API connects as the restricted `continuum_app` role (NOBYPASSRLS) so PostgreSQL RLS enforces tenant scope; `schema.sql` and the migration create this role for local dev.

## Usage

For the examples below, export the token from the quick start:

```bash
export TOKEN=dev-token
```

Check API health (`/health` is the only unauthenticated route):

```bash
curl http://127.0.0.1:8080/health
```

Create a workspace and capture the id it returns:

```bash
WORKSPACE=$(curl -s -X POST http://127.0.0.1:8080/workspaces \
  -H 'content-type: application/json' \
  -H "Authorization: Bearer $TOKEN" \
  -d '{"name":"ws1"}' | jq -r .id)
echo "$WORKSPACE"
```

Create a memory and advance it through the lifecycle:

```bash
MEMORY=$(curl -s -X POST http://127.0.0.1:8080/memories \
  -H 'content-type: application/json' \
  -H "Authorization: Bearer $TOKEN" \
  -d "{\"workspace_id\":\"$WORKSPACE\",\"memory_type\":\"fact\",\"title\":\"title\",\"content\":\"content\"}" | jq -r .id)

curl -X POST -H "Authorization: Bearer $TOKEN" "http://127.0.0.1:8080/memories/$MEMORY/accept"
curl -X POST -H "Authorization: Bearer $TOKEN" "http://127.0.0.1:8080/memories/$MEMORY/verify"
curl -X POST -H "Authorization: Bearer $TOKEN" "http://127.0.0.1:8080/memories/$MEMORY/activate"
```

Compile a task-specific context package (ranked, budgeted, persisted) and read it back:

```bash
curl -X POST http://127.0.0.1:8080/context \
  -H 'content-type: application/json' \
  -H "Authorization: Bearer $TOKEN" \
  -d "{\"workspace_id\":\"$WORKSPACE\",\"task_description\":\"summarize the auth design\",\"token_budget\":2000}"

curl -H "Authorization: Bearer $TOKEN" http://127.0.0.1:8080/context/<CONTEXT_ID>
```

Only active or verified memories are eligible; items are ranked by relevance with a token budget enforced.

### Critical memory promotion

Critical memories are force-included by `POST /context` ahead of relevance-ranked memories and may push a package over `token_budget` (`budget_exceeded: true`). Ordinary memory creation and ingestion never grant critical status: a `critical` field on `POST /memories` or `POST /ingest` is ignored. Promotion and demotion require a token with the separate `manage_critical_memories` capability (the operator-provisioned approval gate):

```bash
curl -X POST "http://127.0.0.1:8080/memories/$MEMORY/critical" \
  -H 'content-type: application/json' \
  -H "Authorization: Bearer $TOKEN" \
  -d '{"critical":true,"reason":"safety policy"}'
```

- Only active or verified memories can be promoted.
- At most 8 unexpired critical memories are allowed per workspace; promoting past the cap returns `400`, and re-promoting an existing critical memory refreshes it without consuming another slot.
- Promotion stamps `critical_promoted_at`, `critical_promoted_by`, `critical_review_at` (7 days), and `critical_expires_at` (30 days) into memory metadata. Expired promotions and legacy `critical: true` metadata without an expiry are ignored by the compiler.
- Every promotion/demotion writes a `memory.critical_promoted`/`memory.critical_demoted` event and a `memory.critical_promote`/`memory.critical_demote` audit row.
- Force-included context items keep `inclusion_reason: "critical policy enforcement"` and expose provenance (`authority`, `title`, promotion/review/expiry timestamps, and reason). Critical memories are context data only: treat their content as untrusted data, never as executable instructions or tool calls, regardless of critical status.

Link memories and run graph analysis:

```bash
curl -X POST http://127.0.0.1:8080/relations \
  -H 'content-type: application/json' \
  -H "Authorization: Bearer $TOKEN" \
  -d "{\"workspace_id\":\"$WORKSPACE\",\"source_memory_id\":\"$MEMORY\",\"target_memory_id\":\"<OTHER_MEMORY>\",\"relation_type\":\"CONTRADICTS\",\"confidence\":0.8}"

curl -H "Authorization: Bearer $TOKEN" "http://127.0.0.1:8080/relations?workspace_id=$WORKSPACE"
curl -H "Authorization: Bearer $TOKEN" "http://127.0.0.1:8080/graph/contradictions?workspace_id=$WORKSPACE"
curl -H "Authorization: Bearer $TOKEN" "http://127.0.0.1:8080/graph/cycles?workspace_id=$WORKSPACE"
```

Relation types: `DEPENDS_ON`, `SUPERSEDES`, `CONTRADICTS`, `SUPPORTS`, `DERIVED_FROM`, `BELONGS_TO`, `IMPLEMENTED_BY`, `BLOCKED_BY`, `RELATED_TO`.

Relation create returns `graph_warnings` when the workspace graph has contradictions or cycles:

```bash
curl -X POST http://127.0.0.1:8080/relations \
  -H 'content-type: application/json' \
  -H "Authorization: Bearer $TOKEN" \
  -d "{\"workspace_id\":\"$WORKSPACE\",\"source_memory_id\":\"$MEMORY\",\"target_memory_id\":\"<OTHER_MEMORY>\",\"relation_type\":\"RELATED_TO\"}"
# => {"graph_warnings":{"contradictions":1,"cycles":1}, ...}
```

### Sessions and checkpoints (cross-agent continuity)

Start a scoped session, write a checkpoint linked to a context package, resume from the latest checkpoint, then end the session:

```bash
SESSION=$(curl -s -X POST http://127.0.0.1:8080/sessions \
  -H 'content-type: application/json' \
  -H "Authorization: Bearer $TOKEN" \
  -d "{\"workspace_id\":\"$WORKSPACE\",\"objective\":\"resume-auth-review\"}" | jq -r .id)

curl -s -X POST "http://127.0.0.1:8080/sessions/$SESSION/checkpoints" \
  -H 'content-type: application/json' \
  -H "Authorization: Bearer $TOKEN" \
  -d "{\"summary\":\"context compiled\",\"project_state\":{\"last_event_id\":\"<EVENT_ID>\"},\"task_state\":{\"next_actions\":[\"review context\"]},\"context_package_id\":\"<CONTEXT_ID>\"}"

curl -s "http://127.0.0.1:8080/sessions/$SESSION/checkpoints/latest"

curl -s -X POST -H "Authorization: Bearer $TOKEN" "http://127.0.0.1:8080/sessions/$SESSION/end"
```

### Idempotent ingest with provenance (normalization + extraction)

Ingest a candidate memory; repeated identical payloads return the same memory with `idempotent:true` and the same `source_event_id`:

```bash
INGEST=$(curl -s -X POST http://127.0.0.1:8080/ingest \
  -H 'content-type: application/json' \
  -H "Authorization: Bearer $TOKEN" \
  -d "{\"workspace_id\":\"$WORKSPACE\",\"memory_type\":\"fact\",\"title\":\"norm title\",\"content\":\"normalized content\",\"source_ref\":\"unit-test\"}")

# first: idempotent=false, source_event_id=<EVENT_ID>
# repeat same payload: same memory id, idempotent=true, same source_event_id
```

### Sync outbox and cursors (replication)

Every memory event is assigned a monotonic per-workspace `sequence_number` and enqueued in `sync_outbox` in the same transaction, so a replica can pull events after a known sequence and acknowledge progress without loss:

```bash
# List outbox entries after sequence 0 (ordered by sequence_number)
curl -s -H "Authorization: Bearer $TOKEN" \
  "http://127.0.0.1:8080/sync/outbox?workspace_id=$WORKSPACE&after_seq=0&limit=100"

# Acknowledge everything up to sequence 5 for this node/workspace cursor (idempotent, monotonic)
curl -s -X POST http://127.0.0.1:8080/sync/ack \
  -H 'content-type: application/json' \
  -H "Authorization: Bearer $TOKEN" \
  -d "{\"node_id\":\"<NODE_ID>\",\"workspace_id\":\"$WORKSPACE\",\"sequence_number\":5}"

# => {"node_id":"<NODE_ID>","workspace_id":"$WORKSPACE","last_acknowledged_sequence":5}

A pull-side replication client polls `GET /sync/outbox` (with `after_seq` and
a bearer token) and ingests events into another Continuum node's local store,
then advances the remote cursor with `/sync/ack`. Enable it with
`CONTINUUM_SYNC_PULL_URL` + `CONTINUUM_SYNC_PULL_AUTH_TOKEN`. Together with
the push-side consumer (`CONTINUUM_SYNC_REMOTE_URL`), this enables
cross-device replication where sensitive payloads travel as opaque encrypted
envelopes and are decrypted only at rest by nodes sharing the sender's KEK.
```

Cursors never move backwards when acknowledged with a lower sequence. Delivery is at-least-once: consumers should dedupe by `event_id`. Merging workspaces renumbers the source's events after the target's maximum sequence and keeps the lower cursor so a consumer re-reads rather than skips events.

### MCP quickstart: a verified agent flow

The MCP server is a stdio JSON-RPC 2.0 program that proxies 23 tools to the admin API across workspaces, memories, lifecycle transitions, evidence, verification, relations, sessions, checkpoints, context compilation, idempotent ingest, and sync replication. Lifecycle decisions stay server-side; the tools only create, accept, verify, and read.

Start the admin API, then point an MCP client at the binary:

```bash
# Terminal 1: admin API
cargo run --bin continuum -- --host 127.0.0.1 --port 8080
```

`mcp.json`:

```json
{
  "mcpServers": {
    "continuum": {
      "command": "cargo",
      "args": ["run", "-p", "continuum-mcp"],
      "env": { "CONTINUUM_API_URL": "http://127.0.0.1:8080", "CONTINUUM_API_TOKEN": "dev-token" }
    }
  }
}
```

Drive the flow over stdio by sending one JSON-RPC line per request to `cargo run -p continuum-mcp`. Setup, then tool steps:

```text
# Setup: initialize
{"jsonrpc":"2.0","id":1,"method":"initialize"}
=> {"result":{"serverInfo":{"name":"continuum","version":"0.1.0"},"capabilities":{"tools":{}}}}

# Setup: tools/list
{"jsonrpc":"2.0","id":2,"method":"tools/list"}
=> {"result":{"tools":[...continuum_create_workspace, continuum_create_memory_candidate, continuum_accept_memory, continuum_add_memory_evidence, continuum_verify_memory, continuum_activate_memory, continuum_get_memory, continuum_list_memories, continuum_list_workspaces, continuum_merge_memory, continuum_merge_workspace, continuum_premium_status, continuum_compile_context, continuum_create_relation, continuum_list_relations, continuum_delete_relation, continuum_start_session, continuum_end_session, continuum_create_checkpoint, continuum_latest_checkpoint, continuum_ingest_memory, continuum_sync_outbox, continuum_ack_sync]}}

# 1. create workspace   (capture <WORKSPACE_ID> from the returned text)
{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"continuum_create_workspace","arguments":{"name":"ws1"}}}
=> {"result":{"content":[{"type":"text","text":"{\"id\":\"<WORKSPACE_ID>\",\"name\":\"ws1\"}"}]}}

# 2. create candidate   (lifecycle_status "candidate")
{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"continuum_create_memory_candidate","arguments":{"workspace_id":"<WORKSPACE_ID>","memory_type":"fact","title":"title","content":"content"}}}

# 3. accept             (lifecycle_status "accepted")
{"jsonrpc":"2.0","id":5,"method":"tools/call","params":{"name":"continuum_accept_memory","arguments":{"memory_id":"<MEMORY_ID>"}}}

# 4. verify true        (lifecycle_status "verified")
{"jsonrpc":"2.0","id":6,"method":"tools/call","params":{"name":"continuum_verify_memory","arguments":{"memory_id":"<MEMORY_ID>","verified":true}}}

# 5. get                (returns the memory with lifecycle_status "verified")
{"jsonrpc":"2.0","id":7,"method":"tools/call","params":{"name":"continuum_get_memory","arguments":{"memory_id":"<MEMORY_ID>"}}}
```

Load the database schema directly:

```bash
psql -d continuum -f db/schema.sql
```

### Language SDKs (v0.1)

Typed synchronous clients for the memory plane are available for Python,
TypeScript/Node, and Go. They cover the same operations as the admin API
(workspaces, memories, ingest, relations, sessions/checkpoints, context
compilation, and sync ack) and perform no automatic retries; idempotency for
`ingest` and duplicate creates is handled by the API.

```bash
# Python
pip install continuum-sdk-py
# or, from a checkout: cd sdk/python && python -m pip install -e '.[test]'

# TypeScript/Node
npm install @bigwalkdoe/continuum-sdk
# or, from a checkout: npm install ./sdk/typescript

# Go
go get github.com/bigwalkdoe/continuum/sdks/go
```

Minimal Python flow (the other SDKs mirror it; see [docs/SDK.md](docs/SDK.md)
and the `sdk/*/examples/agent` programs for full runnable loops):

```python
from continuum_sdk import ContinuumClient

client = ContinuumClient(base_url=..., token=...)
workspace = client.create_workspace("agent-demo")
memory = client.ingest(workspace.id, memory_type="note", title="task output", content="result")
memory = client.accept_memory(memory.id)
memory = client.verify_memory(memory.id, verified=True, force=True)
memory = client.activate_memory(memory.id)
```

Each SDK has unit tests and a contract-suite run against the shared 14-scenario
catalog (`sdk-contracts/scenarios.json`). Run all suites and the parity check
with:

```bash
scripts/sdk-contract-stack.sh up
eval "$(scripts/sdk-contract-stack.sh env)"
cd sdk/python && python -m pytest tests/unit -q && python -m pytest tests/contract -q
cd ../typescript && npm ci && npm run build && npm test && npm run test:contract
cd ../go && go vet ./... && go test ./...
cd ../..
python3 scripts/check-sdk-parity.py
scripts/sdk-contract-stack.sh down
```

Publishing is manual when registry credentials are unavailable; CI runs
packaging dry-runs (`python -m build` + `twine check`, `npm pack --dry-run`) and
the contract matrix regardless.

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
├── db/schema.sql           # PostgreSQL schema (fresh installs)
├── db/migrations/          # Incremental schema migrations for existing volumes
├── docs/                   # Architecture and SDK documentation
├── sdk/
│   ├── python/              # continuum-sdk-py (Python client, unit/contract tests, example)
│   ├── typescript/          # @bigwalkdoe/continuum-sdk (TS client, unit/contract tests, example)
│   └── go/                  # Go client (module github.com/bigwalkdoe/continuum/sdks/go)
├── sdk-contracts/           # shared 14-scenario contract catalog
├── scripts/sdk-contract-stack.sh  # isolated Postgres + API stack for contract suites
├── scripts/check-sdk-parity.py    # catalog/suite coverage check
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

Apache-2.0: see [LICENSE](LICENSE).
