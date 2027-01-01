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

### 2. Language SDKs for agent frameworks
Only MCP stdio and the REST admin API ship today. Add typed SDKs so agent
frameworks can call Continuum without hand-rolling JSON-RPC/REST:
- Python, TypeScript/Node, and one more (Go or Rust) SDKs.
- Generated or hand-maintained clients for the memory, relation, session,
  context-compilation, and sync operations.
- Versioned API surface and example agents per SDK.
Exit criteria: a new agent framework can onboard and use the memory plane
end-to-end using an SDK, covered by integration tests.

### 3. Webhook / agent-hook integrations
Event-driven memory and lifecycle updates for external systems:
- Outbound webhooks for memory lifecycle transitions, verification outcomes,
  and sync events, with signing and retry/backoff.
- Agent hooks for pre/post-ingest and context-compilation extensions.
- Delivery guarantees, replay, and per-subscription filtering.
Exit criteria: a consumer can subscribe to lifecycle events and receive
signed, retried deliveries with replay, verified end-to-end.

## Sequencing

1. Webhooks/hooks (smallest, clear value, builds on the event/outbox model).
2. Language SDKs (depends on stable REST/MCP surface; share the same client
   logic with the webhooks work where possible).
3. Cloud control plane (largest; commercial, can start with device registry
   and backup/recovery before full multi-device coordination).

## Constraints

- Open core stays Apache-2.0: memory lifecycle, MCP, admin API, schema, sync.
- Do not weaken local-first operation; cloud must never gate a local write.
- Keep RLS and scope enforcement at the API and database layers.
- Add/refresh docs and the landing page "In build / next" for every shipped item.