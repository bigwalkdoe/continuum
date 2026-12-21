-- Continuum data-integrity audit (READ-ONLY)
-- Run against a target DB before any cleanup/migration.
-- Example:
--   psql "$DATABASE_URL" -v ON_ERROR_STOP=1 -f db/audit/data_integrity_audit.sql

\echo '== Duplicate workspaces by (organization_id, name) =='
SELECT organization_id, name, COUNT(*) AS cnt,
       ARRAY_AGG(id ORDER BY created_at, id) AS workspace_ids
FROM workspaces
GROUP BY organization_id, name
HAVING COUNT(*) > 1
ORDER BY cnt DESC, name;

\echo '== Workspace reference counts =='
SELECT w.id, w.name, w.organization_id, w.created_at,
  (SELECT COUNT(*) FROM projects p WHERE p.workspace_id = w.id) AS projects,
  (SELECT COUNT(*) FROM agents a WHERE a.workspace_id = w.id) AS agents,
  (SELECT COUNT(*) FROM memory_events me WHERE me.workspace_id = w.id) AS memory_events,
  (SELECT COUNT(*) FROM memories m WHERE m.workspace_id = w.id) AS memories,
  (SELECT COUNT(*) FROM memory_versions mv JOIN memories m2 ON m2.id = mv.memory_id WHERE m2.workspace_id = w.id) AS memory_versions
FROM workspaces w
ORDER BY (SELECT COUNT(*) FROM memories m WHERE m.workspace_id = w.id) DESC, w.created_at DESC;

\echo '== Exact duplicate memories (workspace,type,title,content) =='
SELECT workspace_id, memory_type, title, left(content, 120) AS content_preview,
       COUNT(*) AS cnt, ARRAY_AGG(id ORDER BY created_at, id) AS memory_ids
FROM memories
GROUP BY workspace_id, memory_type, title, content
HAVING COUNT(*) > 1
ORDER BY cnt DESC
LIMIT 200;

\echo '== Potential semantic duplicates (workspace,subject_key,predicate) =='
SELECT workspace_id, subject_key, predicate, COUNT(*) AS cnt,
       ARRAY_AGG(id ORDER BY created_at, id) AS memory_ids
FROM memories
WHERE subject_key IS NOT NULL AND predicate IS NOT NULL
GROUP BY workspace_id, subject_key, predicate
HAVING COUNT(*) > 1
ORDER BY cnt DESC
LIMIT 200;

\echo '== Orphan memory rows (missing workspace) =='
SELECT m.id, m.workspace_id
FROM memories m
LEFT JOIN workspaces w ON w.id = m.workspace_id
WHERE w.id IS NULL
LIMIT 200;

\echo '== Cross-workspace project mismatches =='
SELECT m.id, m.project_id, m.workspace_id AS memory_workspace, p.workspace_id AS project_workspace
FROM memories m
JOIN projects p ON p.id = m.project_id
WHERE p.workspace_id <> m.workspace_id
LIMIT 200;

\echo '== Placeholder/test-noise candidates =='
SELECT id, workspace_id, memory_type, title, left(content, 120) AS content_preview, created_at
FROM memories
WHERE (title = 'title' AND content = 'content')
   OR (title IN ('a','b','t') AND content IN ('a','b'))
ORDER BY created_at DESC
LIMIT 200;
