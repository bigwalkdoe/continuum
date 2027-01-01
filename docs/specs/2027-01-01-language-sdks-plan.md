# Language SDKs for the Memory Plane — Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Ship Python, TypeScript/Node, and Go SDKs for Continuum's memory plane, each with unit and contract tests against the real API, a worked example, docs, and CI coverage.

**Architecture:** Three independent clients under `sdk/{python,typescript,go}`, sharing `sdk-contracts/scenarios.json`. Each client is transport-only: base URL/token config, typed DTOs, typed errors, and the memory-plane operations. Unit tests use mock servers; contract tests run the shared scenario catalog against a Docker Compose stack (Postgres + API). The Rust `HttpMemoryApi` is the behavioral reference; its checkpoint helper has a known legacy-field discrepancy noted in the spec and is not copied. No server-side changes.

**Tech Stack:** Python 3.9+ (`httpx`, `pytest`), TypeScript/Node 18+ (native `fetch`, TypeScript, `node:test` via `tsx`), Go (stdlib `net/http`, `go test`), Docker Compose.

**Spec:** docs/specs/2027-01-01-language-sdks-design.md

## Global Constraints

- Open core stays Apache-2.0; SDKs are clients, not gated features, and add no cloud dependency or local-first behavior change.
- RLS and scope enforcement stay at the API/DB layers; SDKs never widen scope or bypass RLS.
- No automatic retries for non-idempotent writes; create/ingest are idempotent by natural key; async delivery never blocks a write.
- v0.1 is sync-only: Python 3.9+, Node 18+, Go current stable. Async is a later additive change.
- The admin API is unversioned; SDKs pin a compatibility commitment, and breaking changes require a new major SDK version plus scenario updates.
- All three SDK suites run against the same real API; docs/landing page/roadmap update when the SDKs ship.

## Review Focus

1. Duplicate `ingest`/`create` returns the existing memory with the correct idempotency signal and no duplicate row — pinned by contract scenarios `ingest-idempotent` and `duplicate-create`.
2. Out-of-scope/nonexistent workspace returns 400 `workspace not found` and a foreign memory returns 404 `memory not found`, with no existence leak — pinned by contract scenario `not-found` and unit tests for the exact bodies.
3. Missing capability returns 403 (not 400/404) and the SDK surfaces `ApiError(403)` — pinned by unit tests with a mock 403 body and the Rust admin-api's forbidden mapping.
4. Invalid lifecycle transition returns 400 with the API message and the client does not retry or mutate local state — pinned by contract scenario `invalid-transition`.
5. HTTP 500, timeouts, and malformed JSON map to distinct errors, never empty success — pinned by unit tests with a mock server (500, malformed JSON, aborted/timeout) and, where practical, a contract 500 scenario.

## File Structure

- `sdk-contracts/scenarios.json`, `sdk-contracts/README.md` — shared scenario catalog and its schema.
- `scripts/sdk-contract-stack.sh` — start/stop the Compose stack and export `SDK_API_BASE`/`SDK_API_TOKEN`.
- `sdk/python/` — package `continuum-sdk-py`: `pyproject.toml`, `continuum_sdk/{__init__,client,models,errors}.py`, `tests/unit/`, `tests/contract/`, `examples/agent.py`.
- `sdk/typescript/` — package `@bigwalkdoe/continuum-sdk`: `package.json`, `tsconfig.json`, `src/{index,client,types,errors}.ts`, `tests/unit/`, `tests/contract/`, `examples/agent.ts`.
- `sdk/go/` — module `github.com/bigwalkdoe/continuum/sdks/go`: `client.go`, `types.go`, `errors.go`, `examples/agent/main.go`, `tests/unit/`, `tests/contract/`.
- `docs/SDK.md` — cross-SDK surface, contract approach, support status.
- `.github/workflows/ci.yml` — jobs for each SDK's unit + contract suites and a parity check.
- `README.md`, `docs/ROADMAP.md`, `index.html` — status/landing updates when shipped.

## Tasks

### Task 1: Shared scenario catalog and Compose harness

**Files:**
- Create: `sdk-contracts/scenarios.json`, `sdk-contracts/README.md`, `scripts/sdk-contract-stack.sh`

**Interfaces:**
- Produces: scenario IDs (`ingest-idempotent`, `duplicate-create`, `lifecycle-happy`, `advanced-lifecycle`, `merge`, `invalid-transition`, `relations`, `session-checkpoint`, `context`, `sync`, `not-found`), a JSON schema with ordered steps and expected status/JSON subsets, and env `SDK_API_BASE`/`SDK_API_TOKEN` for contract tests.

- [ ] **Step 1: Write the catalog and harness**
  - `scenarios.json` covers: workspace/memory create + ingest idempotency; duplicate create; lifecycle accept→verify→activate; advanced lifecycle (supersede and contest); merge; invalid transition; relation create/list/delete; session start/checkpoint/latest/end; context compile/list/get; sync outbox/ack; 404/400 not-found. Each step names the SDK operation (or HTTP fallback) and asserts status plus key JSON fields.
  - The harness starts `docker compose` with a generated wildcard token (capabilities `read,write,verify,promote,sync_admin`), waits for `/health`, and exports the base URL/token. It must fail loudly if the stack isn't healthy.

- [ ] **Step 2: Run the harness smoke check**
  - Run: `bash scripts/sdk-contract-stack.sh up`, create a workspace/memory with `curl` using the exported token, assert one scenario's happy path with `curl`, then `down`.
  - Expected: stack healthy, smoke assertions pass, teardown clean.

- [ ] **Step 3: Commit**
  - `git add sdk-contracts scripts/sdk-contract-stack.sh && git commit -m "test: add shared SDK contract catalog and stack harness"`

### Task 2: Python client core and unit tests

**Files:**
- Create: `sdk/python/pyproject.toml`, `sdk/python/continuum_sdk/__init__.py`, `client.py`, `models.py`, `errors.py`, `tests/unit/test_client.py`

**Interfaces:**
- Consumes: the API DTOs and the scenario IDs from Task 1.
- Produces: `ContinuumClient(base_url, token=None, timeout=10.0)` with the common method set (workspaces, memories/lifecycle, relations, sessions/checkpoints, context, sync), `IngestResult(memory, idempotent, source_event_id)`, typed models, and `ApiError(status, message, body)`.

- [ ] **Step 1: Write failing unit tests**
  - Tests: auth header and request paths/bodies for create/ingest/lifecycle/relation/session/context/sync; `idempotent` parsing; 404/400/403/500 and malformed-JSON mapping; timeout/config validation.
  - Run: `cd sdk/python && python -m pytest tests/unit -q`; expected FAIL with missing modules.

- [ ] **Step 2: Implement the client**
  - `client.py`: httpx sync client, JSON helper, `ApiError`, methods mapped to the actual routes/DTOs (checkpoint uses `source_event_cursor`, `project_state`, `task_state`, `context_package_id`; context compile includes optional `model`/`policy_version`/`session_id`). No retries; `list_memories` documents all accessible workspaces.
  - `models.py`/`errors.py`: typed dataclasses and error class.

- [ ] **Step 3: Run unit tests and commit**
  - Run: `python -m pytest tests/unit -q`; expected all pass.
  - Commit: `git add sdk/python && git commit -m "feat(python): add Continuum memory-plane client"`

### Task 3: Python contract tests and example

**Files:**
- Create: `sdk/python/tests/contract/test_contract.py`, `sdk/python/examples/agent.py`

**Interfaces:**
- Consumes: `ContinuumClient`, scenario IDs, `SDK_API_BASE`/`SDK_API_TOKEN`.

- [ ] **Step 1: Write contract tests**
  - Implement every catalog scenario with the Python SDK; assert statuses/bodies, idempotency, invalid-transition `ApiError`, checkpoint `source_event_cursor`, sync ack cursor, and list inclusion. Skip with a clear message when the stack env is absent.
  - Write `examples/agent.py` to ingest, accept/verify/activate, relate, session/checkpoint, compile context, and ack sync against a local stack.

- [ ] **Step 2: Run against the stack**
  - Run: `bash scripts/sdk-contract-stack.sh up`, then `SDK_API_BASE=... SDK_API_TOKEN=... python -m pytest tests/contract -q`; expected all pass. Stop the stack.
  - Expected: all scenarios pass; example exits 0.

- [ ] **Step 3: Commit**
  - `git add sdk/python && git commit -m "test(python): add contract suite and agent example"`

### Task 4: TypeScript client core and unit tests

**Files:**
- Create: `sdk/typescript/package.json`, `tsconfig.json`, `src/index.ts`, `src/client.ts`, `src/types.ts`, `src/errors.ts`, `tests/unit/client.test.ts`

**Interfaces:**
- Produces: `ContinuumClient` with the same method set and `IngestResult`/`ApiError` equivalents; Node 18+ native fetch; configurable timeout via `AbortSignal`.

- [ ] **Step 1: Write failing unit tests**
  - Tests: request shaping/auth, idempotency parsing, 404/400/403/500/malformed-JSON mapping, abort/timeout.
  - Run: `npm test` (or `node --test` via `tsx`); expected FAIL with missing modules.

- [ ] **Step 2: Implement the client**
  - `client.ts`: fetch-based JSON helper, `ApiError`, methods mapped to the same routes/DTOs; no retries; list semantics documented.
  - `types.ts`/`errors.ts`: exported types and error class.

- [ ] **Step 3: Run unit tests and commit**
  - Run: `npm test`; expected all pass.
  - Commit: `git add sdk/typescript && git commit -m "feat(typescript): add Continuum memory-plane client"`

### Task 5: TypeScript contract tests and example

**Files:**
- Create: `sdk/typescript/tests/contract/contract.test.ts`, `sdk/typescript/examples/agent.ts`

**Interfaces:**
- Consumes: the TypeScript `ContinuumClient`, scenario IDs, stack env.

- [ ] **Step 1: Write contract tests and example**
  - Implement the catalog with the TS SDK; assert the same outcomes; add the example agent.
  - Run against the stack; expected all pass.

- [ ] **Step 2: Commit**
  - `git add sdk/typescript && git commit -m "test(typescript): add contract suite and agent example"`

### Task 6: Go client core and unit tests

**Files:**
- Create: `sdk/go/go.mod`, `client.go`, `types.go`, `errors.go`, `tests/unit/client_test.go`

**Interfaces:**
- Produces: `Client` with the same method set (context-compatible), `IngestResult`, and `ApiError`; stdlib only.

- [ ] **Step 1: Write failing unit tests**
  - Tests: request shaping/auth, idempotency, error statuses/bodies, malformed JSON, context cancellation/timeout.
  - Run: `cd sdk/go && go test ./tests/unit`; expected FAIL with missing packages.

- [ ] **Step 2: Implement the client**
  - `client.go`: `net/http`, JSON helper, typed errors, methods mapped to the same routes/DTOs; no retries; list semantics documented.
  - `types.go`/`errors.go`: exported types/errors.

- [ ] **Step 3: Run unit tests and commit**
  - Run: `go test ./tests/unit`; expected all pass.
  - Commit: `git add sdk/go && git commit -m "feat(go): add Continuum memory-plane client"`

### Task 7: Go contract tests and example

**Files:**
- Create: `sdk/go/tests/contract/contract_test.go`, `sdk/go/examples/agent/main.go`

**Interfaces:**
- Consumes: the Go `Client`, scenario IDs, stack env.

- [ ] **Step 1: Write contract tests and example**
  - Implement the catalog with the Go SDK; assert the same outcomes; add the example command.
  - Run against the stack; expected all pass.

- [ ] **Step 2: Commit**
  - `git add sdk/go && git commit -m "test(go): add contract suite and agent example"`

### Task 8: Docs, CI, parity, and publishing dry-run

**Files:**
- Create/Modify: `docs/SDK.md`, `.github/workflows/ci.yml`, `README.md`, `docs/ROADMAP.md`, `index.html`, `scripts/check-sdk-parity.py`
- Dry-run only: Python build/`twine check`, `npm pack --dry-run`, `go vet ./...`.

**Interfaces:**
- Consumes: all three SDKs and the scenario catalog.
- Produces: CI jobs that run each SDK's unit + contract suites against the Compose stack, a parity check that every scenario ID appears in each contract suite, and packaging dry-runs. Publishing remains manual if registry credentials are unavailable.

- [ ] **Step 1: Add docs and CI**
  - `docs/SDK.md` summarizes the surface, per-language install, examples, error/scope model, and contract approach. CI runs format/lint/unit/contract per SDK against the shared stack and runs the parity check.
  - Update README/ROADMAP/landing page to list the SDKs as live (or "in build" until CI is green) with examples.

- [ ] **Step 2: Verify everything**
  - Run: all unit/contract suites, parity check, `go vet ./...`, `npm pack --dry-run`, Python build/`twine check` if available.
  - Expected: all green; any packaging credential gap is reported as a manual follow-up, not a test failure.

- [ ] **Step 3: Commit**
  - `git add docs/SDK.md .github/workflows/ci.yml README.md docs/ROADMAP.md index.html scripts/check-sdk-parity.py && git commit -m "docs(ci): document, test, and CI the language SDKs"`

## Self-Review Notes

- Spec coverage: every scope row has a contract scenario; non-goals (administration, premium, webhooks, sync ingest) are explicitly excluded; constraints appear in Global Constraints and per-task interfaces.
- Proportion: the plan describes files, interfaces, and test names, not full implementations.
- Type consistency: the common method set and error/result types are defined once in Tasks 2/4/6 and reused in 3/5/7/8.
- Review Focus: each of the five failure modes has an owning scenario or unit test as noted.