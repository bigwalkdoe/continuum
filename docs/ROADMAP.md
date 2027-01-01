# Continuum roadmap — remaining work

Status: alpha. The core durability plane (memory lifecycle, MCP, admin API,
PostgreSQL schema, sync, encryption, premium) is built and verified. The
remaining work is product surface outside that plane.

## Already built (do not re-plan)

- Memory lifecycle (candidate → accepted → verified → active → contested →
  superseded → archived), evidence, verification runs.
- Graph relations, contradiction detection, dependency cycles, contradiction
  resolution (supersede/contest).
- Hybrid retrieval: lexical + semantic (pgvector `<=>`, in-process cosine
  fallback) + recency + confidence + lifecycle, with task-aware context
  compilation.
- Sessions and recoverable checkpoints for cross-agent continuity.
- Sync outbox with monotonic per-node cursors; push-side consumer and
  pull-side puller with bearer auth; idempotent ingest; client-side encrypted
  envelopes; retention jobs.
- Envelope encryption at rest (AES-256-GCM, KEK-wrapped DEKs, KMS provider,
  offline re-wrap/retirement).
- Optional rustls TLS; feature-gated premium (weighted verification, relevance
  compilation, premium verify endpoint/tool).
- `continuum-migrate` runner with `schema_migrations`, advisory lock,
  `--status`, `--baseline`; Fly release command.
- Outbound webhooks (#80): per-workspace subscriptions with optional event-type
  filters (empty = all), deliveries enqueued in the same transaction as the
  triggering event, HMAC-SHA256 signatures (`X-Continuum-Signature:
  sha256=<hex>` over `{timestamp}.{body}` plus timestamp/event/delivery
  headers), exponential backoff (2s–1h, 8 attempts then dead), manual replay,
  and delivery inspection. Secrets rotate and are never returned by list/get.
- Typed Python, TypeScript/Node, and Go SDKs (sync-only v0.1) for the memory
  plane, with a shared 14-scenario contract catalog, runnable agent examples,
  per-SDK unit/contract suites, and a catalog/parity check.

## Remaining work

### 1. Cloud control plane (commercial offering)
The open-core node is self-hosted and standalone. A hosted cloud is a
separate product surface:
- Account and device registry (sign-up, device identity, key custody).
- Workspace coordination and multi-device continuity across cloud nodes.
- Backup/recovery: scheduled snapshots, restore drills, cross-region replication.
- Policy distribution and enterprise governance for hosted deployments.
- Data residency and tenant isolation for the hosted tier.
Exit criteria: a hosted tenant can onboard a device, sync across devices,
restore a backup, and receive distributed policy, with the open-core node
unchanged.

### 2. Agent hooks (in-process extensions)
Outbound webhooks ship, but Continuum has no in-process hook surface yet:
pre/post-ingest and context-compilation extensions that can modify or reject
a write or a compiled package inside the process (useful for policy checks,
embedding hooks, and framework adapters without HTTP hop-count).
Exit criteria: an extension can observe an ingest, mutate/accept/reject the
memory, and alter a compiled context package, covered by tests.

## Sequencing

1. Agent hooks (small, in-process; builds on the store/event model).
2. Cloud control plane (largest; commercial, can start with device registry
   and backup/recovery before full multi-device coordination).

## Constraints

- Open core stays Apache-2.0: memory lifecycle, MCP, admin API, schema, sync.
- Webhook delivery is async and best-effort-with-retry: a failed or slow
  destination must never block or fail the memory write that enqueued it.
- Do not weaken local-first operation; cloud must never gate a local write.
- Keep RLS and scope enforcement at the API and database layers.
- Add/refresh docs and the landing page "In build / next" for every shipped item.