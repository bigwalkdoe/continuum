# SDK contract scenarios

This directory holds the canonical contract catalog shared by the Python,
TypeScript, and Go SDKs. The same scenario IDs and expectations run against a
real admin API (Postgres + the Continuum server) in every language, so a
behavior change either updates the catalog or fails every SDK's contract suite.

The catalog is data, not a runner. Each SDK implements a small runner that:

1. creates a fresh organization/workspace before each scenario (isolation),
2. resolves `{{vars}}` from earlier step responses,
3. executes each step with the selected token (SDK method or raw HTTP),
4. asserts the expected status and the jq `expect.json` expressions,
5. fails loudly on the first mismatch, printing the method, path, status, and
   response body.

The CI parity check (`scripts/check-sdk-parity.py`) verifies that every scenario
ID in this catalog appears in each SDK's contract test module, so a scenario
cannot be silently dropped by one language.

## Requirements

- Docker Engine with Compose v2 (the harness builds the server image and uses
  the Postgres image already declared in `docker-compose.yml`).
- `curl` and `jq` for the harness smoke check.
- For contract runs, the toolchain of each SDK under test (Python 3.9+,
  Node 18+, or the current stable Go).

## Stack harness

`scripts/sdk-contract-stack.sh` runs an isolated stack:

- its own Compose project, volume, container names, and host ports
  (API `18181`, Postgres `15533` by default), so a developer's own stack is
  untouched;
- migrations applied by the Postgres superuser, then the API started as the
  restricted `continuum_app` role so RLS is enforced;
- three bearer tokens written to a mode-600 env file outside the repository:
  - `SDK_API_TOKEN` — wildcard, full capabilities, `manage_orgs` (merge needs
    admin);
  - `SDK_API_READ_TOKEN` — wildcard, read-only (403 checks);
  - `SDK_API_SCOPED_TOKEN` — well-formed but nonexistent org/workspace IDs
    (non-enumerating 400/404 checks).

Commands:

```bash
scripts/sdk-contract-stack.sh up       # build, reset, migrate, wait for /health
scripts/sdk-contract-stack.sh smoke    # compact curl smoke (idempotency, lifecycle, authz)
scripts/sdk-contract-stack.sh status   # print base URL and health
scripts/sdk-contract-stack.sh env      # print the exports (contains secrets; mode 600)
scripts/sdk-contract-stack.sh down      # tear down and remove the stack volume
```

`up` resets the volume unless `SDKC_KEEP_DATA=1`, which keeps contract runs
deterministic and avoids cross-scenario state. Override the ports with
`SDKC_API_PORT` / `SDKC_POSTGRES_PORT` and the scratch directory with
`SDKC_WORK_DIR`.

For CI or a local SDK run:

```bash
scripts/sdk-contract-stack.sh up
eval "$(scripts/sdk-contract-stack.sh env)"
# run each SDK's contract suite; they read SDK_API_BASE / SDK_API_TOKEN
scripts/sdk-contract-stack.sh down
```

Do not commit the env file; it contains live bearer tokens.

## Catalog format

```json
{
  "version": 1,
  "tokens": {
    "full":   {"env": "SDK_API_TOKEN", "capabilities": ["read", "write", "verify", "promote", "sync_admin"], "manage_orgs": true},
    "read":   {"env": "SDK_API_READ_TOKEN", "capabilities": ["read"], "manage_orgs": false},
    "scoped": {"env": "SDK_API_SCOPED_TOKEN", "capabilities": ["read", "write", "verify", "promote", "sync_admin"], "manage_orgs": false}
  },
  "scenarios": [
    {
      "id": "ingest-idempotent",
      "description": "Ingesting the same natural key twice returns the same memory and flips idempotent to true.",
      "steps": [
        {
          "id": "ingest-first",
          "as": "first",
          "call": {
            "method": "ingest",
            "args": {
              "workspace_id": "{{workspace.id}}",
              "memory_type": "note",
              "title": "ingest idempotency",
              "content": "same content, same natural key"
            }
          },
          "expect": {
            "status": 200,
            "json": [".idempotent == false", ".memory.lifecycle_status == \"candidate\""]
          }
        },
        {
          "id": "ingest-duplicate",
          "call": {
            "method": "ingest",
            "args": {
              "workspace_id": "{{workspace.id}}",
              "memory_type": "note",
              "title": "ingest idempotency",
              "content": "same content, same natural key"
            }
          },
          "expect": {
            "status": 200,
            "json": [".idempotent == true", ".memory.id == {{first.memory.id}}"]
          }
        }
      ]
    }
  ]
}
```

Fields:

- `tokens` maps a logical token name to the env var holding its value. Steps
  default to `full`; set `"token": "read"` or `"token": "scoped"` to select
  another. `"__NONE__"` sends no `Authorization` header.
- `id` is the stable scenario ID used by the parity check and CI.
- `steps[].id` is a local reference name; `steps[].as` optionally stores the
  whole response under that variable name. Without `as`, the response is
  available as `{{steps.<step-id>}}`.
- `steps[].call` names an SDK method (`create_memory`, `ingest`, `accept_memory`,
  `verify_memory`, `activate_memory`, `supersede_memory`, `contest_memory`,
  `archive_memory`, `merge_memory`, `create_relation`, `list_relations`,
  `delete_relation`, `start_session`, `get_session`, `end_session`,
  `create_checkpoint`, `latest_checkpoint`, `compile_context`,
  `list_context_packages`, `get_context`, `list_sync_outbox`, `ack_sync`,
  `get_memory`, `list_memories`) and its keyword arguments. Unknown methods or
  arguments are runner errors. `steps[].raw` sends a literal HTTP request
  (method/path/body or raw_body) and is used for 401/403/404/400 probes and
  raw-body cases. Step-level `token` selects a catalog token (`full`, `read`,
  `scoped`) for SDK steps; raw steps may also set `token`.
- `path` and `body` support `{{dotted.path}}` resolution from step responses
  and the per-scenario bootstrap (`{{org.id}}`, `{{workspace.id}}`).
- `raw_body` sends a literal string (for syntactically invalid JSON). When
  present, it overrides `body`.
- `expect.status` is the expected HTTP status; `expect.status_any` accepts a
  list (used where the JSON extractor's 422 for missing fields is distinct
  from 400 for malformed syntax/IDs). `expect.json` is a list of jq
  expressions evaluated against the parsed response body (SDK call results are
  normalized to their API JSON shape before evaluation); all must pass.
  `expect.error_contains` is an optional substring check on `.error`.

Per-scenario bootstrap: the runner creates an organization and a workspace in
it with the `full` token before executing steps. Scenarios therefore do not
share data, and a fresh stack volume is still recommended for clean sync/outbox
state.

## Scenarios

| ID | Pins |
| --- | --- |
| `ingest-idempotent` | Duplicate ingest returns the same memory with `idempotent: true` and no duplicate row. |
| `duplicate-create` | Duplicate create is idempotent and returns the existing memory. |
| `lifecycle-happy` | Candidate → accepted → verified → active via the documented endpoints. |
| `advanced-lifecycle` | Supersede (with the resulting `SUPERSEDES` relation) and contest/uncontest. |
| `merge` | Admin merge removes the source, returns the target, and the source then 404s. |
| `invalid-transition` | Re-accept returns 400 with the API message and leaves state unchanged; no retry. |
| `relations` | Relation create is idempotent, list is workspace-scoped, delete returns 204. |
| `session-checkpoint` | Session start/checkpoint sequence/latest/end and the persisted `source_event_cursor`. |
| `context` | Compile includes the active memory, list/get return the package and items. |
| `sync` | Outbox entries exist; ack advances the cursor and is monotonic. |
| `not-found` | Unknown memory/context/session return 404; unknown/out-of-scope workspace returns 400; scoped access does not leak existence. |
| `auth-missing-token` | Missing/unknown token returns 401 `unauthorized`. |
| `insufficient-scope` | Read-only token gets 403 on write/verify but 200 on read. |
| `malformed-request` | Invalid JSON/ID returns 400; a valid body missing a required field returns 400/422 from the JSON extractor. |

Notes:

- `GET /memories` returns every memory in the caller's accessible workspaces
  with no workspace filter or pagination; scenarios filter client-side when
  they need one workspace.
- Verify without evidence and without `force: true` returns 409, not 400; the
  happy path uses `force: true` to keep the lifecycle scenario about transitions.
- The admin API is unversioned. The catalog targets the current contract; a
  breaking change requires a new major SDK version and a catalog update.
- The catalog has no automatic retries: each step is one request, matching the
  SDKs' no-retry behavior.