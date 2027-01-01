# Continuum SDK for TypeScript/Node

Typed, sync-only client for the Continuum memory plane (v0.1). The SDK is a
thin client for the existing admin API: it does not implement lifecycle,
verification, context compilation, or sync policy. Those stay in Continuum and
in the database/RLS layers.

- License: Apache-2.0 (same as Continuum).
- Status: public v0.1 surface; no automatic retries; no new server versioning.
- Package: `@bigwalkdoe/continuum-sdk` (source in this directory).
- Runtime: Node >= 18 (global `fetch` and `AbortSignal.timeout`).

## Install

From a checkout (published packages may require manual registry credentials):

```bash
npm install ./sdk/typescript
# or, after `npm pack` in sdk/typescript:
npm install ./bigwalkdoe-continuum-sdk-0.1.0.tgz
```

When published:

```bash
npm install @bigwalkdoe/continuum-sdk
```

## Configuration

```ts
import { ContinuumClient } from "@bigwalkdoe/continuum-sdk";

const client = new ContinuumClient({
  baseUrl: "https://continuum.example.com",
  token: process.env.CONTINUUM_API_TOKEN!,
});
```

The constructor also reads `CONTINUUM_API_URL` and `CONTINUUM_API_TOKEN` when
arguments are omitted. The token is sent as `Authorization: Bearer <token>` and
is never logged. The SDK does not create or rotate credentials.

`createWorkspace` takes an optional `organizationId`/`scope`; other calls take
the workspace ID required by the API. `listMemories` returns every memory the
token can access — the v0.1 API has no workspace filter or pagination, so
filter client-side when you need one workspace.

## Quick start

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
  force: true, // no evidence required for the contract stack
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
  targetMemoryId: active.id,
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

const entries = await client.listSyncOutbox({
  workspaceId: workspace.id,
  limit: 100,
});
if (entries.length > 0) {
  const cursor = await client.ackSync({
    nodeId: "00000000-0000-4000-8000-0000000000aa",
    workspaceId: workspace.id,
    sequenceNumber: Math.max(...entries.map((entry) => entry.sequence_number)),
  });
  console.log(cursor.last_acknowledged_sequence);
}

const packages = await client.listContextPackages({ workspaceId: workspace.id });
const memories = await client.listMemories();
console.log(`active: ${active.lifecycle_status}`);
console.log(`relation: ${relation.id} (${relation.relation_type})`);
console.log(
  `latest checkpoint: ${latest.id} (sequence=${latest.sequence_number})`,
);
console.log(
  `context: ${compiled.package.id} (${compiled.items.length} items, ` +
    `budget_exceeded=${compiled.budget_exceeded})`,
);
console.log(`packages: ${packages.length}; memories: ${memories.length}`);
```

`examples/agent.ts` is the full runnable version (it prints each step and exits
non-zero on API errors).

## Method surface

The SDK uses TypeScript camelCase methods and input keys; the catalog and API
document snake_case fields. Mapping:

| API / catalog | SDK |
| --- | --- |
| `create_memory`, `ingest`, `get_memory`, `list_memories` | `createMemory`, `ingest`, `getMemory`, `listMemories` |
| `accept_memory`, `verify_memory`, `activate_memory`, `supersede_memory`, `contest_memory`, `archive_memory`, `merge_memory` | `acceptMemory`, `verifyMemory`, `activateMemory`, `supersedeMemory`, `contestMemory`, `archiveMemory`, `mergeMemory` |
| `create_relation`, `list_relations`, `delete_relation` | `createRelation`, `listRelations`, `deleteRelation` |
| `start_session`, `get_session`, `end_session`, `create_checkpoint`, `latest_checkpoint` | `startSession`, `getSession`, `endSession`, `createCheckpoint`, `latestCheckpoint` |
| `compile_context`, `list_context_packages`, `get_context` | `compileContext`, `listContextPackages`, `getContext` |
| `list_sync_outbox`, `ack_sync` | `listSyncOutbox`, `ackSync` |

`verifyMemory` sends `verified` and `force`; both default to `true`/`false` when
omitted. `supersedeMemory` takes `supersededById`; the wire field is
`superseded_by`. `mergeMemory` takes `targetMemoryId`; the wire field is
`target_memory_id`.

Statuses: `POST /memories` and `POST /ingest` return 200; sessions and
checkpoints return 201; deleting a relation returns 204 (the SDK resolves to
`undefined`); all other calls return 200. Error responses use the API's
`{"error": "..."}` body.

## Errors and retries

- `ApiError` — non-2xx response; `.status`, `.message` (the API's error
  string), and `.body` (raw response text).
- `TransportError` — network failure, timeout, or invalid JSON success body.
- `ConfigurationError` — missing base URL/token or invalid timeout.

The SDK deliberately performs no automatic retries: retry semantics belong to
the caller, and idempotency is handled by the API (`ingest` and duplicate
`create` return the existing memory; relation creation is idempotent). Retain
the returned IDs when retrying a mutating call.

## Tests and contract suite

Unit tests use a mock `fetch` for request shaping and error mapping:

```bash
npm install
npm run build
npm test
```

The shared contract catalog (`sdk-contracts/scenarios.json`, 14 scenarios) runs
against a real admin API with per-scenario organizations/workspaces. Start the
stack and export its tokens:

```bash
scripts/sdk-contract-stack.sh up
eval "$(scripts/sdk-contract-stack.sh env)"
npm run test:contract
scripts/sdk-contract-stack.sh down
```

The suite skips when the stack environment is absent. The catalog is the
source of truth for all three SDKs; the Python and Go runners use the same
file.

## Packaging

`package.json` publishes `dist/` and `README.md` only. Check the tarball before
publishing:

```bash
npm run pack:dry-run
```

Publishing is manual when registry credentials are unavailable; dry-runs and
the contract matrix run in CI regardless. The binary crate `continuum` remains
unpublished; SDK packages are separate.