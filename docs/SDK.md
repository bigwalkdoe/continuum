# Continuum SDKs (v0.1)

Typed, synchronous clients for the Continuum memory plane. The SDKs are thin
clients for the existing admin API: they do not implement lifecycle policy,
verification, context compilation, or sync enforcement. Those remain in
Continuum and in the database/RLS layers.

- License: Apache-2.0 (same as Continuum).
- Status: public v0.1 surface; no automatic retries; no new server versioning.
- Scope: workspaces, memories, ingest, relations, sessions/checkpoints,
  context compilation, and the sync outbox/ack.
- Distribution: PyPI, npm, and the Go module proxy (manual when registry
  credentials are unavailable); the binary crate `continuum` is intentionally
  not published.

## At a glance

| Language | Package / module | Import | Runtime | Source |
| --- | --- | --- | --- | --- |
| Python | `continuum-sdk-py` (PyPI), package `continuum_sdk` | `from continuum_sdk import ContinuumClient` | Python 3.9+, `httpx` | `sdk/python` |
| TypeScript / Node | `@bigwalkdoe/continuum-sdk` (npm), ESM | `import { ContinuumClient } from "@bigwalkdoe/continuum-sdk"` | Node 18+ (global `fetch`) | `sdk/typescript` |
| Go | `github.com/bigwalkdoe/continuum/sdks/go` | `continuum "github.com/bigwalkdoe/continuum/sdks/go"` | Go 1.22+, standard library only | `sdk/go` |

All three expose the same operations with the same wire contract. Method names
follow each language's conventions (Python/Go snake_case or exported PascalCase
with context; TypeScript camelCase). The shared catalog uses API snake_case.

## Install and configure

### Python

```bash
pip install continuum-sdk-py          # published
# or, from a checkout:
cd sdk/python && python -m pip install -e '.[test]'
```

```python
from continuum_sdk import ContinuumClient

client = ContinuumClient(
    base_url="https://continuum.example.com",
    token="...",  # or CONTINUUM_API_URL / CONTINUUM_API_TOKEN
)
```

The client is synchronous and context-manager friendly (`with
ContinuumClient(...) as client:`). It never logs the token and never creates or
rotates credentials. `GET /memories` returns every memory the token can access;
there is no workspace filter or pagination in v0.1, so filter client-side when
needed.

### TypeScript / Node

```bash
npm install @bigwalkdoe/continuum-sdk
# or from a checkout:
npm install ./sdk/typescript
```

```ts
import { ContinuumClient } from "@bigwalkdoe/continuum-sdk";

const client = new ContinuumClient({
  baseUrl: "https://continuum.example.com",
  token: process.env.CONTINUUM_API_TOKEN!,
});
```

The package is ESM (`"type": "module"`) with a `dist/` build; the constructor
also reads `CONTINUUM_API_URL` and `CONTINUUM_API_TOKEN` when arguments are
omitted. `listMemories()` takes no workspace filter, matching the API.

### Go

```bash
go get github.com/bigwalkdoe/continuum/sdks/go
# or, from a checkout:
go install ./sdk/go/examples/agent   # from the repo root
```

```go
import continuum "github.com/bigwalkdoe/continuum/sdks/go"

client, err := continuum.NewClient(os.Getenv("CONTINUUM_API_URL"), os.Getenv("CONTINUUM_API_TOKEN"))
if err != nil {
    // *continuum.ConfigurationError
}
```

Methods take a `context.Context` first and return typed values plus `error`.
Options include `continuum.WithHTTPClient(...)` and `continuum.WithTimeout(...)`.
The Go input structs use the API's snake_case JSON tags; single-ID methods take
the ID positionally.

## Shared behavior and status codes

| Operation | Success status | Notes |
| --- | --- | --- |
| `POST /memories`, `POST /ingest` | 200 | `ingest` is idempotent by natural key and returns `idempotent`/`source_event_id` |
| `POST /sessions`, `POST .../checkpoints` | 201 | Checkpoint sequence numbers are assigned by the store (first is 1) |
| `DELETE /relations/{id}` | 204 | The SDKs resolve success to `undefined`/`nil`/no value |
| Everything else | 200 | |

Error responses use the API's `{"error": "..."}` body. Missing/invalid token
is `401 unauthorized`; insufficient scope is `403`. Out-of-scope resources are
non-enumerating: creating into a workspace the token cannot see returns
`400 workspace not found`, and reading an out-of-scope memory returns
`404 memory not found` (the same body as a missing ID). `GET /workspaces/{id}`
is not routed in v0.1 (404).

Lifecycle transitions are server-side. `verify` without evidence returns `409`;
the contract examples pass `{"verified": true, "force": true}` for the
development/contract path. Supersede, contest, archive, and merge follow the
API's allowed transitions; invalid transitions return `409`/`422` with an
error string. Sync acks are monotonic (`GREATEST`), so acking an older
sequence is a no-op. Checkpoint `source_event_cursor` is recorded verbatim.

## Per-language quick starts

### Python

```python
from continuum_sdk import ContinuumClient

client = ContinuumClient(base_url=..., token=...)

workspace = client.create_workspace("agent-demo")
first = client.ingest(
    workspace.id,
    memory_type="note",
    title="task output",
    content="the agent produced this result",
)
first = client.accept_memory(first.id)
first = client.verify_memory(first.id, verified=True, force=True)
first = client.activate_memory(first.id)

second = client.create_memory(
    workspace.id, memory_type="note", title="supporting context",
    content="supporting evidence",
)
relation = client.create_relation(
    workspace.id, source_memory_id=second.id, target_memory_id=first.id,
    relation_type="SUPPORTS", confidence=0.8,
)

session = client.start_session(workspace.id, objective="complete the task")
checkpoint = client.create_checkpoint(
    session.id, summary="task complete",
    project_state={"step": "final"}, task_state={"phase": "done"},
    source_event_cursor=1,
)
latest = client.latest_checkpoint(session.id)
client.end_session(session.id)

compiled = client.compile_context(
    workspace.id, task_description="complete the task", token_budget=2000,
)

entries = client.list_sync_outbox(workspace.id, limit=100)
if entries:
    cursor = client.ack_sync(
        node_id="00000000-0000-4000-8000-0000000000aa",
        workspace_id=workspace.id,
        sequence_number=max(entry.sequence_number for entry in entries),
    )
print(compiled.package.id, len(compiled.items), cursor.last_acknowledged_sequence)
```

`examples/agent.py` is the full runnable loop. `sdk/python/tests/unit` uses a
mock transport; `sdk/python/tests/contract` runs the shared catalog.

### TypeScript / Node

```ts
const workspace = await client.createWorkspace({ name: "agent-demo" });

const first = await client.ingest({
  workspaceId: workspace.id,
  memoryType: "note",
  title: "task output",
  content: "the agent produced this result",
});
const accepted = await client.acceptMemory(first.memory.id);
const verified = await client.verifyMemory({
  memoryId: accepted.id,
  verified: true,
  force: true,
});
const active = await client.activateMemory(verified.id);

const second = await client.createMemory({
  workspaceId: workspace.id,
  memoryType: "note",
  title: "supporting context",
  content: "supporting evidence",
});
const relation = await client.createRelation({
  workspaceId: workspace.id,
  sourceMemoryId: second.id,
  targetMemoryId: first.memory.id,
  relationType: "SUPPORTS",
  confidence: 0.8,
});

const session = await client.startSession({
  workspaceId: workspace.id,
  objective: "complete the task",
});
await client.createCheckpoint({
  sessionId: session.id,
  summary: "task complete",
  projectState: { step: "final" },
  taskState: { phase: "done" },
  sourceEventCursor: 1,
});
const latest = await client.latestCheckpoint({ sessionId: session.id });
await client.endSession({ sessionId: session.id });

const compiled = await client.compileContext({
  workspaceId: workspace.id,
  taskDescription: "complete the task",
  tokenBudget: 2000,
});

const entries = await client.listSyncOutbox({ workspaceId: workspace.id, limit: 100 });
if (entries.length > 0) {
  const sequence = Math.max(...entries.map((entry) => entry.sequence_number));
  const cursor = await client.ackSync({
    nodeId: "00000000-0000-4000-8000-0000000000aa",
    workspaceId: workspace.id,
    sequenceNumber: sequence,
  });
  console.log(cursor.last_acknowledged_sequence);
}
```

`examples/agent.ts` is the full runnable loop. Unit tests mock `fetch`; the
contract suite runs the catalog against a real API.

### Go

```go
workspace, err := client.CreateWorkspace(ctx, continuum.CreateWorkspaceInput{
    Name: "agent-demo",
})
if err != nil {
    return err
}

first, err := client.Ingest(ctx, continuum.IngestInput{
    CreateMemoryInput: continuum.CreateMemoryInput{
        WorkspaceID: workspace.ID,
        MemoryType:  "note",
        Title:       "task output",
        Content:     "the agent produced this result",
    },
})
if err != nil {
    return err
}

accepted, err := client.AcceptMemory(ctx, first.Memory.ID)
if err != nil {
    return err
}
verified, err := client.VerifyMemory(ctx, continuum.VerifyMemoryInput{
    MemoryID: accepted.ID,
    Verified: true,
    Force:    true,
})
if err != nil {
    return err
}
active, err := client.ActivateMemory(ctx, verified.ID)
if err != nil {
    return err
}

second, err := client.CreateMemory(ctx, continuum.CreateMemoryInput{
    WorkspaceID: workspace.ID,
    MemoryType:  "note",
    Title:       "supporting context",
    Content:     "supporting evidence",
})
if err != nil {
    return err
}
relation, err := client.CreateRelation(ctx, continuum.CreateRelationInput{
    WorkspaceID:    workspace.ID,
    SourceMemoryID: second.ID,
    TargetMemoryID: first.Memory.ID,
    RelationType:   "SUPPORTS",
    Confidence:     float64Pointer(0.8),
})
if err != nil {
    return err
}

session, err := client.StartSession(ctx, continuum.StartSessionInput{
    WorkspaceID: workspace.ID,
    Objective:   strPointer("complete the task"),
})
if err != nil {
    return err
}
cursor := int64(1)
checkpoint, err := client.CreateCheckpoint(ctx, continuum.CreateCheckpointInput{
    SessionID:         session.ID,
    Summary:           strPointer("task complete"),
    ProjectState:      map[string]any{"step": "final"},
    TaskState:         map[string]any{"phase": "done"},
    SourceEventCursor: &cursor,
})
if err != nil {
    return err
}
latest, err := client.LatestCheckpoint(ctx, session.ID)
if err != nil {
    return err
}
if _, err := client.EndSession(ctx, session.ID); err != nil {
    return err
}

compiled, err := client.CompileContext(ctx, continuum.CompileContextInput{
    WorkspaceID:     workspace.ID,
    TaskDescription: "complete the task",
    TokenBudget:     2000,
})
if err != nil {
    return err
}

entries, err := client.ListSyncOutbox(ctx, workspace.ID, nil, 100)
if err != nil {
    return err
}
if len(entries) > 0 {
    sequence := entries[0].SequenceNumber
    for _, entry := range entries[1:] {
        if entry.SequenceNumber > sequence {
            sequence = entry.SequenceNumber
        }
    }
    acked, err := client.AckSync(ctx, continuum.AckSyncInput{
        NodeID:          "00000000-0000-4000-8000-0000000000aa",
        WorkspaceID:     workspace.ID,
        SequenceNumber:  sequence,
    })
    if err != nil {
        return err
    }
    _ = acked
}
_ = relation
_ = checkpoint
_ = latest
_ = compiled
```

`examples/agent/main.go` is the full runnable loop. Unit tests use `httptest`;
the contract suite runs the catalog against a real API.

## Errors

| Language | API error | Transport error | Configuration |
| --- | --- | --- | --- |
| Python | `ApiError(status, message, body)` | `TransportError(message, cause)` | `ConfigurationError` |
| TypeScript | `ApiError` (`status`, `message`, `body`) | `TransportError` | `ConfigurationError` |
| Go | `*APIError{StatusCode, Message, Body}` | `*TransportError{Message, Cause}` | `*ConfigurationError` |

All three have a base error type in Python and TypeScript (`ContinuumError`);
Go exposes `ContinuumError`, `ConfigurationError`, `APIError`, and
`TransportError` as distinct types. The SDK performs no automatic retries: retry
semantics belong to the caller, and idempotency is handled by the API for
`ingest` and duplicate `create` (relation creation is idempotent). Retain
returned IDs when retrying a mutating call; lifecycle writes should not be
blindly retried.

## Contract suite and parity

The source of truth is `sdk-contracts/scenarios.json` (14 scenarios covering
ingest idempotency, duplicate creates, lifecycle happy/advanced paths, merge,
invalid transitions, relations, sessions/checkpoints, context compilation, sync
ack, not-found/non-enumerating errors, missing/invalid tokens, insufficient
scope, and malformed requests). Each scenario bootstraps its own
organization/workspace and uses per-scenario tokens.

Start the isolated Compose stack (Postgres + admin API as the restricted app
role, migrations applied as superuser) and export its tokens:

```bash
scripts/sdk-contract-stack.sh up
eval "$(scripts/sdk-contract-stack.sh env)"
```

Then run each suite (they skip when the stack environment is absent):

```bash
# Python
cd sdk/python && python -m pytest tests/unit -q && python -m pytest tests/contract -q

# TypeScript (from sdk/typescript)
npm ci && npm run build && npm test && npm run test:contract

# Go
cd sdk/go && go vet ./... && go test ./...
```

The catalog-driven runners are Python (`pytest` parametrization), TypeScript
(`node:test` via `tsx`), and Go (`go test`). Raw steps send literal HTTP probes
for 401/403/404/400 cases; SDK steps normalize the client's typed response to
the API JSON shape before assertions.

`scripts/check-sdk-parity.py` verifies that every catalog scenario ID is covered:
the Python suite lists its IDs explicitly and must match the catalog exactly;
the TypeScript and Go suites iterate the catalog and build one test/subtest per
scenario (the script checks that wiring). CI runs the parity check before the
suites.

## Packaging and publishing

- Python: `python -m build` + `twine check` in CI; publish manually if PyPI
  credentials are unavailable (`pip install continuum-sdk-py`).
- TypeScript: `npm pack --dry-run` in CI; publish manually if npm credentials
  are unavailable (`npm install @bigwalkdoe/continuum-sdk`). The tarball
  includes `dist/` and `README.md` only.
- Go: no artifact to pack; `go build ./...`, `go vet ./...`, and `go test ./...`
  are the checks. The module is consumed from the repo or the Go module proxy
  after a tag.
- The binary crate `continuum` remains unpublished; SDK packages are separate.
  Version 0.1.0 is shared across the three SDKs. Publishing is manual when
  registry credentials are unavailable; dry-runs and the contract matrix run in
  CI regardless.

## Not covered

In-process agent hooks (pre/post-ingest and context-compilation extensions) are
not part of these SDKs; outbound webhooks are a server feature, not an SDK
client. Cloud control-plane features, administration endpoints, and premium
weighted verification are outside the v0.1 SDK surface. The SDKs do not create
credentials, enforce authorization (the API does), or implement retry/backoff.