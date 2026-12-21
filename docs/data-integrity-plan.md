# Continuum Data Integrity Plan (safe order)

Date: 2026-12-21  
Status: implemented (audit/dry-run/backup scripts kept for rollout; NULL-org `ws1` duplicates and placeholder memories cleaned; migration `003` applied locally)

## Evidence (observed)

### Live MCP health/read-write check
- MCP `initialize` works (fixed: server now returns `protocolVersion`).
- End-to-end write/read verified via MCP tools against workspace `github-workspace` (`01a2941e-77cf-7757-8696-9bd44f247923`):
  - Created memory `01a2974d-93aa-73b2-9ad8-ed5a02aba8de` ("Continuum MCP health check (2026-12-21)")
  - `get_memory` returned the same record with matching fields (id/workspace/type/title/content/lifecycle/verification).
  - Minor representation note: `created_at` precision formatting differed (`...426136630Z` on create vs `...426136Z` on fetch) but represents the same instant.

### Live data-quality snapshot (via MCP list)
- Workspaces: **949** total (`ws1`: 947, `durable-ws`: 1, `github-workspace`: 1)
- Memories: **701** total (lifecycle: candidate 447, accepted 124, active 67, unverified 62, verified 1)
- Most records are test placeholders (`ws1`, `title/content`), indicating duplication/noise risk.

### Schema / code findings (root causes)
- `db/schema.sql`:
  - `workspaces` has no uniqueness constraint on `(organization_id, name)` (or name+scope). Duplicates are allowed.
  - `memories` has PK `id` and `UNIQUE(id, workspace_id)` only; no idempotency/dedupe key on `(workspace_id, subject_key, predicate)` or content hash/source.
- `crates/admin-api/src/postgres.rs`:
  - `insert_workspace(...)` does a plain `INSERT INTO workspaces ...` (no `ON CONFLICT` / dedupe).
  - memory insert is a plain `INSERT INTO memories ...` (no idempotency guard).
- `db/migrations/002_app_role_and_rls.sql` enables `ROW LEVEL SECURITY` + `FORCE ROW LEVEL SECURITY` and tenant policies (`app_all_workspaces()`, `app_workspace_ids()`), which is good for isolation/integrity.
- Relations already enforce uniqueness (`duplicate relation`), but workspaces/memories do not.

## Goals
- Preserve existing valid data (no destructive changes without backup + dry-run).
- Prevent new duplicate/noise records.
- Make cleanup deterministic and auditable.
- Keep tenant isolation (RLS) intact.

## Safe execution order (do not skip steps)

### Phase 0 — Contain (immediate, no DB mutation)
1. Stop running tests/health checks against the shared/production DB.
2. Use an isolated DB (or isolated workspace namespace) for MCP/admin-api tests.
3. Define a "test data" marking convention (e.g. `metadata.is_test = true`, naming prefix) so future cleanup is deterministic.
4. Confirm backup/restore path before any cleanup.

**Exit criteria:** new test runs do not create `ws1` workspaces/memories in shared DB.

### Phase 1 — Audit (read-only)
Run read-only queries first; export results for review.

```sql
-- 1) Duplicate workspaces by (organization_id, name)
SELECT organization_id, name, COUNT(*) AS cnt, ARRAY_AGG(id ORDER BY created_at, id) AS workspace_ids
FROM workspaces
GROUP BY organization_id, name
HAVING COUNT(*) > 1
ORDER BY cnt DESC, name;

-- 2) Workspace reference counts (know what depends on a workspace before any merge/delete)
SELECT w.id, w.name,
  (SELECT COUNT(*) FROM projects p WHERE p.workspace_id = w.id) AS projects,
  (SELECT COUNT(*) FROM agents a WHERE a.workspace_id = w.id) AS agents,
  (SELECT COUNT(*) FROM memory_events me WHERE me.workspace_id = w.id) AS memory_events,
  (SELECT COUNT(*) FROM memories m WHERE m.workspace_id = w.id) AS memories
FROM workspaces w
ORDER BY memories DESC, memory_events DESC;

-- 3) Exact duplicate memories (same workspace/type/title/content)
SELECT workspace_id, memory_type, title, content, COUNT(*) AS cnt,
       ARRAY_AGG(id ORDER BY created_at, id) AS memory_ids
FROM memories
GROUP BY workspace_id, memory_type, title, content
HAVING COUNT(*) > 1
ORDER BY cnt DESC;

-- 4) Potential semantic duplicates (when subject_key/predicate are used)
SELECT workspace_id, subject_key, predicate, COUNT(*) AS cnt,
       ARRAY_AGG(id ORDER BY created_at, id) AS memory_ids
FROM memories
WHERE subject_key IS NOT NULL AND predicate IS NOT NULL
GROUP BY workspace_id, subject_key, predicate
HAVING COUNT(*) > 1
ORDER BY cnt DESC;

-- 5) Orphan/reference sanity checks
SELECT m.id
FROM memories m
LEFT JOIN workspaces w ON w.id = m.workspace_id
WHERE w.id IS NULL;

SELECT m.id, m.project_id, m.workspace_id
FROM memories m
JOIN projects p ON p.id = m.project_id
WHERE p.workspace_id <> m.workspace_id;
```

**Exit criteria:** we have a reviewed duplicate report and a keep/merge/delete candidate list (no mutations yet).

### Phase 2 — Backup + dry-run cleanup plan (no destructive apply yet)
1. Take DB backup/snapshot and verify restore procedure.
2. Produce a **dry-run** script that only prints:
   - canonical workspace/memory ID to keep per duplicate group
   - dependent rows that would be re-pointed
   - rows that would be deleted/archived
3. Prefer merge/re-point over delete where references exist.
4. For placeholder test memories (`title='title' AND content='content'`, etc.), only target rows explicitly identified as test noise.

**Dry-run selection rule (example):** keep oldest record (`min(created_at), min(id)`), merge references to it.

**Exit criteria:** dry-run output reviewed; backup verified.

### Phase 3 — Schema/API hardening (prevent recurrence)
Apply after Phase 1 confirms duplicate shapes and after cleanup strategy is chosen.

#### DB constraints / migrations (proposed)
- Workspaces: add uniqueness for real workspaces, e.g.
  - `UNIQUE (organization_id, name)` (or include `scope` if names can repeat across scopes)
  - use a partial unique index if `organization_id` can be NULL and needs special handling.
- Memories: add an idempotency guard appropriate to the domain, e.g.
  - unique `(workspace_id, source_event_id)` when `source_event_id` is present
  - unique `(workspace_id, subject_key, predicate)` for canonical facts (partial index where not null)
  - optional content hash column + unique constraint for exact-content dedupe (only if semantics allow)
- Keep all existing RLS/FORCE RLS policies and tenant scoping.

#### API/MCP behavior (proposed)
- `create_workspace`: idempotent create-or-return-existing (or `409 Conflict`) on unique key.
- `create_memory_candidate`: accept idempotency key / dedupe by source_event or canonical key.
- Add admin-only merge/archive/delete tooling (MCP currently exposes create/list/get/verify/accept/activate only; no delete/merge).

**Exit criteria:** duplicate inserts are rejected or safely deduped; tests use isolated DB.

### Phase 4 — Controlled cleanup (explicit confirmation required)
Only after backup + dry-run approval:
1. Run in a transaction (or batched transactions) with lock/maintenance window.
2. Re-point FKs from duplicate workspace/memory IDs to canonical IDs where safe.
3. Delete/archive only confirmed duplicate test rows.
4. Re-run Phase 1 audit queries and MCP list/count checks.

**Exit criteria:** duplicate audit queries return zero unexpected rows; MCP read/write still passes.

## Risks / notes
- Adding uniqueness constraints will fail until existing duplicates are resolved.
- Deleting workspaces is unsafe unless dependent rows (`projects`, `agents`, `memory_events`, `memories`, versions/evidence/relations/embeddings) are handled.
- `created_at` precision formatting differs between create/read responses (same instant) — standardize serialization to avoid false integrity alarms.
- MCP currently lacks delete/merge endpoints, so cleanup must be done via DB/admin tooling (with audit log).

## Recommended next concrete action (safe)
- Run Phase 1 read-only audit queries against the target DB and save the output.
- Then implement Phase 3 as migrations + API idempotency (with tests) in `continuum`, using an isolated test DB.
