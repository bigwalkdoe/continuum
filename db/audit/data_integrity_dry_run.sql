-- Continuum data-integrity DRY RUN (READ-ONLY)
-- Produces a merge/delete PLAN only. It does NOT mutate data.
-- Review output, then use an explicitly reviewed apply script during a maintenance window.

\echo '== PLAN: duplicate workspaces to merge (keep oldest id) =='
WITH dups AS (
  SELECT organization_id, name,
         ARRAY_AGG(id ORDER BY created_at, id) AS ids,
         COUNT(*) AS cnt
  FROM workspaces
  GROUP BY organization_id, name
  HAVING COUNT(*) > 1
)
SELECT organization_id, name, cnt,
       ids[1] AS keep_workspace_id,
       ids[2:] AS duplicate_workspace_ids
FROM dups
ORDER BY cnt DESC, name;

\echo '== PLAN: duplicate memories to merge (exact content, keep oldest id) =='
WITH dups AS (
  SELECT workspace_id, memory_type, title, content,
         ARRAY_AGG(id ORDER BY created_at, id) AS ids,
         COUNT(*) AS cnt
  FROM memories
  GROUP BY workspace_id, memory_type, title, content
  HAVING COUNT(*) > 1
)
SELECT workspace_id, memory_type, title, left(content, 120) AS content_preview,
       cnt, ids[1] AS keep_memory_id, ids[2:] AS duplicate_memory_ids
FROM dups
ORDER BY cnt DESC
LIMIT 500;

\echo '== PLAN: placeholder test-noise memories (review before any action) =='
SELECT id, workspace_id, memory_type, title, left(content, 120) AS content_preview, created_at
FROM memories
WHERE (title = 'title' AND content = 'content')
   OR (title IN ('a','b','t') AND content IN ('a','b'))
ORDER BY created_at DESC;
