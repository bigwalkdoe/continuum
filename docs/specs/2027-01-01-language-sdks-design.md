# Language SDKs for the memory plane

Status: approved design (2027-01-01)
Topic: typed SDKs for agent frameworks (Python, TypeScript/Node, Go)

## Intent and why

Continuum's memory plane is reachable today through the MCP server and the
admin REST API, but an agent framework that wants typed operations instead of
hand-rolled JSON-RPC/REST has to assemble its own client, error handling, and
retry/idempotency conventions. Typed SDKs lower that onboarding cost and give
framework authors one stable shape per language.

The SDKs are a product surface, not a second implementation of the memory
lifecycle: every decision about acceptance, verification, activation, and
context compilation stays in the admin API. The SDK's job is to call the API
correctly, expose typed results/errors, and make the common agent loop
readable.

Exit criteria: a new agent framework can onboard and use the memory plane
end-to-end using an SDK, covered by integration tests. Three SDKs ship:
Python, TypeScript/Node, and Go.

## Goals

- Provide typed clients for the memory plane: memories (create/ingest/get/list,
  lifecycle transitions), relations, sessions/checkpoints, context compilation,
  and sync outbox/ack.
- Use the existing admin API contract; do not add server behavior for the SDKs
  to work.
- Ship one worked example agent per SDK and a shared set of integration
  scenarios that prove the three SDKs behave equivalently.
- Make configuration obvious (base URL + bearer token, via arguments or
  environment) and errors actionable (HTTP status, API message, cause).
- Keep the open-core Apache-2.0 boundary intact: SDKs are clients, not a
  gated feature, and local-first operation is unchanged.

## Non-goals and anti-goals

- Not a server, not a database client, and not an MCP transport. The SDKs call
  the HTTP admin API.
- Not a policy engine: the SDK does not decide whether a memory may be accepted,
  verified, activated, or included in context.
- Not a cloud control-plane client: cloud accounts/device registries are a
  separate, later surface and must not gate local writes.
- Not a general-purpose REST client: only documented memory-plane operations
  are exposed; unlisted endpoints are out of scope for v0.1.
- Not automatic retry logic for non-idempotent writes. Create/ingest are
  idempotent by natural key; the SDK documents safe retry behavior rather than
  hiding retry policy.
- Not a replacement for the MCP server in agent frameworks that already speak
  MCP; SDKs target frameworks that call Continuum directly.

## Constraints

- Open core stays Apache-2.0; SDKs are distributed under the same license.
- RLS and scope enforcement remain at the API and database layers. SDKs pass
  the caller's token and tenant IDs; they never widen scope or bypass RLS.
- A failed or slow delivery/webhook must never block a write (existing
  invariant); SDKs do not introduce synchronous side effects.
- No cloud dependency: SDKs must work against a self-hosted node with no
  cloud account.
- The admin API is currently unversioned. SDKs target the current contract and
  carry a documented compatibility commitment; breaking changes require a new
  major SDK version and a contract-test update.
- Keep changes minimal, reviewable, and covered by tests; update docs/landing
  page for every shipped item.

## Approaches considered

1. **Three hand-maintained clients plus a shared scenario suite (chosen).**
   Explicit, fast to build, easy to map to each language's idioms. Cost: the
   operation list must be kept in sync across three codebases, mitigated by a
   canonical scenario file and a CI matrix.

2. **Generate clients from an OpenAPI spec.** Single source of truth and less
   drift, but there is no spec today; adding one and codegen for three stacks
   is more setup, and generated code can be awkward for typed domain objects
   and examples. Defer until a spec is maintained as a first-class artifact.

3. **One SDK plus generators for the others.** Least code now, but the other
   languages lack a first-class client and examples, weakening the exit
   criterion ("a new agent framework" in any target language).

Chosen: option 1, with the existing Rust `HttpMemoryApi` in `crates/mcp` as
the behavioral reference and a canonical scenario list shared by the three
SDKs' contract tests. Go is the third language because it adds a new toolchain
for agent/CLI integrations; the Rust client already exists internally.

## Scope (v0.1)

All operations are scoped to a workspace the caller's token can access.

| Area | Operations | Endpoints (current) |
| --- | --- | --- |
| Workspaces | create, list | `POST /workspaces`, `GET /workspaces` |
| Memories | create candidate, ingest (idempotent), get, list | `POST /memories`, `POST /ingest`, `GET /memories/{id}`, `GET /memories` |
| Lifecycle | accept, verify (bool), activate, supersede, contest, archive, merge | `POST /memories/{id}/accept`, `/verify`, `/activate`, `/supersede`, `/contest`, `/archive`, `/merge` |
| Relations | create, list, delete | `POST /relations`, `GET /relations`, `DELETE /relations/{id}` |
| Sessions | start, get, end, create checkpoint, latest checkpoint | `POST /sessions`, `GET /sessions/{id}`, `POST /sessions/{id}/end`, `POST /sessions/{id}/checkpoints`, `GET /sessions/{id}/checkpoints/latest` |
| Context | compile, list/get packages | `POST /context`, `GET /context`, `GET /context/{id}` |
| Sync | list outbox, ack | `GET /sync/outbox`, `POST /sync/ack` |

`GET /memories` returns every memory in workspaces the caller's token can
access; it has no workspace filter or pagination in v0.1. The SDK documents
that server behavior and examples filter client-side when they need one
workspace. Excluded from v0.1: organization/agent/credential/device
administration, workspace merge, premium verification (available in the Rust
reference but not required for the exit criteria), webhook subscription
management, graph contradiction/cycle queries, and sync ingest (pull-side/node
operations). These can be added without changing the client architecture.
Exact request/response field names and optional parameters come from the admin
API handlers and the Rust reference client; the scenario file records the
actual payloads. One known reference discrepancy: the Rust/MCP checkpoint
helper takes a string `last_event_id` and writes it into `project_state`,
while the API's field is an integer `source_event_cursor`. The SDK uses the
API field; aligning the MCP tool is a separate issue and out of scope here.

## Client behavior

- **Configuration**: base URL and bearer token via explicit constructor
  arguments or environment variables (`CONTINUUM_API_URL`,
  `CONTINUUM_API_TOKEN`), matching the existing Rust client. Tokens are never
  logged; the client does not create or rotate credentials.
- **Transport**: each language's standard/http library (Python `httpx`,
  TypeScript native `fetch` on Node 18+, Go `net/http`). Configurable
  connect/read timeouts (default 10s). No automatic retries; callers can retry
  idempotent create/ingest safely.
- **Types**: typed domain objects for memory, relation, workspace, session,
  context package, and sync entries; nullable/optional fields represented per
  language idiom. Errors are a typed `ApiError` carrying status, API message,
  and optional raw body; transport failures are distinct.
- **Idempotency**: ingest returns whether the memory was newly created or an
  existing duplicate; create is also idempotent by natural key. The SDK exposes
  that flag rather than suppressing it.
- **Versioning**: a documented `API_VERSION` constant per SDK and integration
  tests against the deployed API. No new server version header in v0.1.

## Examples and tests

- One example agent per SDK that ingests a memory, accepts/verifies/activates
  it, creates a relation, starts a session, checkpoints it, compiles context,
  and acknowledges a sync entry, against a local instance and a test token.
- Shared canonical scenarios (`sdk-contracts/scenarios.json`) covering:
  create/ingest and duplicate idempotency; get/missing 404; each lifecycle
  transition and invalid transition; relation create/list/delete; session
  start/end/checkpoint; context compile; sync outbox/ack; missing token 401;
  insufficient scope 403; malformed request 400.
- Per-SDK unit tests with a mock HTTP server for error mapping and request
  shaping; integration tests run the scenarios against the real API (Docker
  Compose or an equivalent ephemeral Postgres + binary) in CI for all three
  languages.
- CI runs lint/format/test per SDK plus the contract matrix; the Rust reference
  client's existing tests remain the regression baseline.

## Docs and packaging

- Per-SDK README with install, configuration, a minimal agent example, and the
  error/scope model.
- Top-level `docs/SDK.md` summarizing the surface, the contract-test approach,
  and support status per language.
- Landing page/roadmap updates when the SDKs ship (move from "next" to live,
  list examples).
- Packaging: Python `continuum-sdk-py` on PyPI, npm
  `@bigwalkdoe/continuum-sdk`, and the Go module
  `github.com/bigwalkdoe/continuum/sdks/go`, with the SDKs living under
  `sdk/{python,typescript,go}` in this repo so the shared scenarios and CI
  matrix stay together. Publishing requires registry credentials; plan
  includes dry-runs and a documented manual publish step if credentials are
  unavailable. Semver and changelogs.

## Risks and mitigations

- **API drift**: canonical scenario file + CI matrix + Rust reference tests.
- **Error-shape inconsistency**: normalize to `ApiError` while retaining the
  raw body; integration tests assert status and message presence.
- **Token scope mistakes**: examples use a dedicated test token; docs state that
  scope enforcement is server-side.
- **Language support floor**: Node 18+ for native fetch; Python 3.9+; Go
  current stable. State minimums in each README.
- **Scope creep**: v0.1 excludes administration/premium/webhooks; additions are
  additive and scenario-driven.

## Calls made (builder decisions)

- Go over Rust for the third SDK (existing Rust client is the reference).
- Hand-maintained clients, not generated, because no OpenAPI spec exists.
- Sync-only clients in v0.1; async support is a later additive change.
- No automatic retries and no server versioning in v0.1.
- Package names/layout: `continuum-sdk-py` (PyPI),
  `@bigwalkdoe/continuum-sdk` (npm), and
  `github.com/bigwalkdoe/continuum/sdks/go` (Go), with sources under
  `sdk/{python,typescript,go}` in this repo.
- Integration tests use Docker Compose (the repo already has one) with an
  ephemeral Postgres + binary; unit tests use mock servers.
- `listMemories` documents the server's all-accessible-workspaces behavior
  rather than adding a client-side filter to the API surface.
- Publishing is planned but may be manual if registry credentials are absent.

## Left to the builder

Nothing material remains. Registry publish credentials may be unavailable, in
which case publishing falls back to a documented manual step; the SDKs and
their tests are complete without publishing. Python async support is a later
additive change, not part of v0.1. Final API payloads are recorded in the
contract scenarios at implementation time.