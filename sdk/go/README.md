# Continuum SDK for Go

Sync-only Go client for the Continuum memory plane (v0.1). It is a thin client
for the existing admin API: lifecycle, verification, context compilation, and
sync policy stay in Continuum and in the database/RLS layers.

- License: Apache-2.0 (same as Continuum).
- Status: public v0.1 surface; no automatic retries; no new server versioning.
- Module: `github.com/bigwalkdoe/continuum/sdks/go` (source in this directory).
- Runtime: Go 1.22+; standard library only (`net/http`, `encoding/json`).

## Install

From a checkout (module publishing is tag-based; if registry credentials are
unavailable, use the local path):

```bash
go get github.com/bigwalkdoe/continuum/sdks/go
```

Or, without publishing:

```bash
go install ./sdk/go/examples/agent   # from the repo root
```

When published:

```go
import continuum "github.com/bigwalkdoe/continuum/sdks/go"
```

The Go client uses snake_case input field names through struct tags, matching
the API wire format. Single-ID methods take the ID positionally; bulk methods
take the workspace ID and options. Checkpoint sequence numbers are assigned by
the store (first checkpoint is 1); do not set them.

## Configuration

```go
client, err := continuum.NewClient(
    os.Getenv("CONTINUUM_API_URL"),
    os.Getenv("CONTINUUM_API_TOKEN"),
)
if err != nil {
    // *continuum.ConfigurationError: missing base URL or token
}
```

`NewClient` requires both a base URL and a token; the SDK never creates or
rotates credentials. Options: `continuum.WithHTTPClient(...)` and
`continuum.WithTimeout(...)`. The token is sent as `Authorization: Bearer
<token>` and is never logged.

`CreateWorkspace` accepts an optional `organization_id`/`scope`; other calls take
the workspace ID required by the API. `ListMemories` returns every memory the
token can access — the v0.1 API has no workspace filter or pagination, so
filter client-side when you need one workspace.

## Quick start

```go
ctx := context.Background()

workspace, err := client.CreateWorkspace(ctx, continuum.CreateWorkspaceInput{
    Name: "agent-demo",
})

first, err := client.Ingest(ctx, continuum.IngestInput{
    CreateMemoryInput: continuum.CreateMemoryInput{
        WorkspaceID: workspace.ID,
        MemoryType:  "note",
        Title:       "task output",
        Content:     "the agent produced this result",
    },
})
// first.Idempotent reports whether the natural key already existed.

accepted, err := client.AcceptMemory(ctx, first.Memory.ID)
verified, err := client.VerifyMemory(ctx, continuum.VerifyMemoryInput{
    MemoryID: accepted.ID,
    Verified: true,
    Force:    true, // no evidence required for the contract stack
})
active, err := client.ActivateMemory(ctx, verified.ID)

second, err := client.CreateMemory(ctx, continuum.CreateMemoryInput{
    WorkspaceID: workspace.ID,
    MemoryType:  "note",
    Title:       "supporting context",
    Content:     "supporting evidence",
})
relation, err := client.CreateRelation(ctx, continuum.CreateRelationInput{
    WorkspaceID:    workspace.ID,
    SourceMemoryID: second.ID,
    TargetMemoryID: first.Memory.ID,
    RelationType:   "SUPPORTS",
    Confidence:     float64Pointer(0.8),
})

session, err := client.StartSession(ctx, continuum.StartSessionInput{
    WorkspaceID: workspace.ID,
    Objective:   strPointer("complete the task"),
})
cursor := int64(1)
checkpoint, err := client.CreateCheckpoint(ctx, continuum.CreateCheckpointInput{
    SessionID:         session.ID,
    Summary:           strPointer("task complete"),
    ProjectState:      map[string]any{"step": "final"},
    TaskState:         map[string]any{"phase": "done"},
    SourceEventCursor: &cursor,
})
latest, err := client.LatestCheckpoint(ctx, session.ID)
_, err = client.EndSession(ctx, session.ID)

compiled, err := client.CompileContext(ctx, continuum.CompileContextInput{
    WorkspaceID:     workspace.ID,
    TaskDescription: "complete the task",
    TokenBudget:     2000,
})

entries, err := client.ListSyncOutbox(ctx, workspace.ID, nil, 100)
if len(entries) > 0 {
    sequence := entries[0].SequenceNumber
    for _, entry := range entries[1:] {
        if entry.SequenceNumber > sequence {
            sequence = entry.SequenceNumber
        }
    }
    cursor, err := client.AckSync(ctx, continuum.AckSyncInput{
        NodeID:          "00000000-0000-4000-8000-0000000000aa",
        WorkspaceID:     workspace.ID,
        SequenceNumber:  sequence,
    })
    _ = cursor
}

packages, err := client.ListContextPackages(ctx, workspace.ID, 20)
memories, err := client.ListMemories(ctx)
_ = relation
_ = checkpoint
_ = latest
_ = compiled
_ = packages
_ = memories
```

`examples/agent/main.go` is the full runnable version (prints each step and
exits non-zero on API/transport errors).

## Method surface

| API / catalog | Go |
| --- | --- |
| `create_memory`, `ingest`, `get_memory`, `list_memories` | `CreateMemory`, `Ingest`, `GetMemory`, `ListMemories` |
| `accept_memory`, `verify_memory`, `activate_memory`, `supersede_memory`, `contest_memory`, `archive_memory`, `merge_memory` | `AcceptMemory`, `VerifyMemory`, `ActivateMemory`, `SupersedeMemory`, `ContestMemory`, `ArchiveMemory`, `MergeMemory` |
| `create_relation`, `list_relations`, `delete_relation` | `CreateRelation`, `ListRelations`, `DeleteRelation` |
| `start_session`, `get_session`, `end_session`, `create_checkpoint`, `latest_checkpoint` | `StartSession`, `GetSession`, `EndSession`, `CreateCheckpoint`, `LatestCheckpoint` |
| `compile_context`, `list_context_packages`, `get_context` | `CompileContext`, `ListContextPackages`, `GetContext` |
| `list_sync_outbox`, `ack_sync` | `ListSyncOutbox`, `AckSync` |

`VerifyMemory` sends `verified` and `force` in the body. `SupersedeMemory` takes
`superseded_by`; `MergeMemory` takes `target_memory_id`. The Go input structs
carry those wire names directly.

Statuses: `POST /memories` and `POST /ingest` return 200; sessions and
checkpoints return 201; deleting a relation returns 204 (the method returns a
plain `error`); all other calls return 200. Error responses use the API's
`{"error": "..."}` body.

## Errors and retries

- `*APIError` — non-2xx response; `StatusCode`, `Message` (the API's error
  string), and `Body` (full raw response text).
- `*TransportError` — network failure, invalid JSON success body, or request
  construction failure; carries `Cause`.
- `*ConfigurationError` — missing base URL/token.

The client deliberately performs no automatic retries: retry semantics belong
to the caller, and idempotency is handled by the API (`ingest` and duplicate
`create` return the existing memory; relation creation is idempotent). Retain
the returned IDs when retrying a mutating call.

## Tests and contract suite

Unit tests use `httptest` servers for request shaping and error mapping:

```bash
cd sdk/go
go test ./...
go vet ./...
```

The shared contract catalog (`sdk-contracts/scenarios.json`, 14 scenarios) runs
against a real admin API with per-scenario organizations/workspaces. Start the
stack and export its tokens (jq is required for assertions):

```bash
scripts/sdk-contract-stack.sh up
eval "$(scripts/sdk-contract-stack.sh env)"
cd sdk/go
go test ./tests/contract
cd ../..
scripts/sdk-contract-stack.sh down
```

The suite skips when the stack environment is absent. The catalog is the source
of truth for all three SDKs; the Python and TypeScript runners use the same
file.

## Packaging

The module is consumed from the repository (or the Go module proxy after a
tag). There is no separate artifact to pack; `go build ./...`, `go vet ./...`,
and `go test ./...` are the checks. The binary crate `continuum` remains
unpublished; SDK packages are separate. Publishing is manual when registry
credentials are unavailable; dry-runs and the contract matrix run in CI
regardless.