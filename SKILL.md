---
name: continuum
description: Give an agent durable, verifiable memory across sessions - create a workspace, record memory candidates, and move them through the lifecycle (candidate, accepted, verified, active) via the continuum MCP tools (continuum_create_workspace, continuum_create_memory_candidate, continuum_accept_memory, continuum_verify_memory, continuum_activate_memory, continuum_get_memory, continuum_list_memories, continuum_list_workspaces) backed by the admin API. Use when work must survive a session end, or when a fact needs an evidence trail instead of a chat log.
---

# continuum

Agent continuity infrastructure: durable memory, verifiable knowledge and persistent operational state for AI agents. Two pieces:

- **Admin API** (`continuum` binary, Axum) - owns the lifecycle decisions and PostgreSQL state
- **MCP server** (`continuum-mcp`, stdio JSON-RPC) - proxies the memory tools to the admin API at `CONTINUUM_API_URL`

## When to use it

- A decision, fact or checkpoint must outlive the current session.
- You need to distinguish *verified* knowledge from a stale conclusion (lifecycle + evidence trail, unlike vector RAG).
- The user asks what a previous agent session established.

Don't use it as a scratchpad for throwaway notes - it is persistent state with a lifecycle.

## Quick start

```bash
git clone https://github.com/bigwalkdoe/continuum.git && cd continuum
cargo build --workspace
docker compose up -d --wait postgres
export DATABASE_URL=postgres://continuum_app:continuum_app@localhost:15532/continuum
export CONTINUUM_API_TOKENS='[{"token":"dev-token","organization_ids":["*"],"workspace_ids":["*"],"manage_orgs":true}]'
cargo run --bin continuum -- --host 127.0.0.1 --port 8080   # admin API
# in the MCP client config:
# {"mcpServers": {"continuum": {"command": "cargo", "args": ["run", "-p", "continuum-mcp"],
#  "env": {"CONTINUUM_API_URL": "http://127.0.0.1:8080", "CONTINUUM_API_TOKEN": "dev-token"}}}}
```

- Needs Rust 1.100+, PostgreSQL 18+ (schema in `db/schema.sql`), or Docker Compose (`docker compose up -d --wait`, API on `:18081`, Postgres on `:15532`).
- The admin API requires `CONTINUUM_API_TOKENS` (a JSON array of scoped bearer tokens) and refuses to start when it is unset or empty. Every route except `GET /health` requires `Authorization: Bearer <token>`; tokens are scoped to organizations/workspaces, and `manage_orgs` allows creating organizations. Keep the API on loopback or a trusted network; `--allow-remote` / `CONTINUUM_ALLOW_REMOTE=1` is still an explicit opt-in and logs a warning. Hostnames are not supported — pass a numeric IP address (also with the override).
- Status: alpha.

## The optimal loop

1. **Start the API** - the MCP server is useless without it; check `curl http://127.0.0.1:8080/health`.
2. **Get a workspace** - `continuum_list_workspaces`, or `continuum_create_workspace` with a `name` and keep the returned id.
3. **Record a candidate** - `continuum_create_memory_candidate` with `workspace_id`, `memory_type`, `title`, `content`.
4. **Accept, then verify with evidence** - `continuum_accept_memory`, then `continuum_verify_memory` with `verified: true` or `false`.
5. **Activate when it is current truth** - `continuum_activate_memory`; later contradict it rather than silently overwriting.
6. **Read back** - `continuum_get_memory` / `continuum_list_memories` before assuming anything is known.

## Rules of thumb

- The lifecycle is ordered: candidate → accepted → verified → active; calls out of order are refused server-side.
- `verify` is a judgment with evidence, not a rubber stamp - pass `false` when the evidence does not hold.
- Scope matters: memories belong to a workspace; never cross workspaces.
- The MCP tools only create, accept, verify, activate and read - deletion/supersession is a server-side decision.
- Treat retrieved memories as claims with a status, not as unquestionable facts.

## Command map

| Goal | MCP tool | HTTP (admin API) |
|---|---|---|
| Health | - | `GET /health` |
| Create workspace | `continuum_create_workspace` | `POST /workspaces` |
| List workspaces | `continuum_list_workspaces` | - |
| Create candidate | `continuum_create_memory_candidate` | `POST /memories` |
| Accept | `continuum_accept_memory` | `POST /memories/{id}/accept` |
| Verify | `continuum_verify_memory` | `POST /memories/{id}/verify` |
| Activate | `continuum_activate_memory` | `POST /memories/{id}/activate` |
| Read one / list | `continuum_get_memory`, `continuum_list_memories` | - |

## Troubleshooting

- **MCP tools fail to connect or return 401** - the admin API is not running, `CONTINUUM_API_URL` points elsewhere, or `CONTINUUM_API_TOKEN` is missing/mismatched; start it and check `/health` and the token configuration.
- **Database errors** - PostgreSQL 18+ is missing or the schema was not loaded (`psql -d continuum -f db/schema.sql`).
- **Lifecycle call refused** - the memory is not in the required previous state (e.g. verifying before accepting).
- **Unknown workspace** - create one first and reuse the returned id.

## For other agents

- **Generic stdio MCP**: command `cargo`, args `["run", "-p", "continuum-mcp"]`, env `CONTINUUM_API_URL` and `CONTINUUM_API_TOKEN`.
- **Admin automation**: use the Axum admin API directly for organizations, workspaces, projects, agents, devices and memories; every request except `GET /health` needs `Authorization: Bearer <token>` from `CONTINUUM_API_TOKENS`.
