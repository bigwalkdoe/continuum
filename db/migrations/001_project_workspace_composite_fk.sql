-- 001: Enforce that memories.project_id belongs to the memory's workspace.
--
-- Fresh installs get this from db/schema.sql. Existing volumes apply it here:
--
--   psql "$DATABASE_URL" -f db/migrations/001_project_workspace_composite_fk.sql
--
-- The script is idempotent. It does not modify or delete existing rows: if any
-- memory already points at a project in another workspace, the constraint
-- creation fails and those rows must be resolved first. Find them with:
--
--   SELECT m.id, m.workspace_id, m.project_id
--   FROM memories m
--   JOIN projects p ON p.id = m.project_id
--   WHERE p.workspace_id <> m.workspace_id;
--
-- For each row decide whether to reassign the memory to the project's workspace
-- or clear the project (project_id is nullable) before re-running this script.

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1
        FROM pg_constraint
        WHERE conrelid = 'projects'::regclass
          AND conname = 'projects_id_workspace_uk'
    ) THEN
        ALTER TABLE projects
            ADD CONSTRAINT projects_id_workspace_uk UNIQUE (id, workspace_id);
    END IF;

    IF EXISTS (
        SELECT 1
        FROM pg_constraint
        WHERE conrelid = 'memories'::regclass
          AND conname = 'memories_project_id_fkey'
    ) THEN
        ALTER TABLE memories DROP CONSTRAINT memories_project_id_fkey;
    END IF;

    IF NOT EXISTS (
        SELECT 1
        FROM pg_constraint
        WHERE conrelid = 'memories'::regclass
          AND conname = 'memories_project_workspace_fkey'
    ) THEN
        ALTER TABLE memories
            ADD CONSTRAINT memories_project_workspace_fkey
            FOREIGN KEY (project_id, workspace_id)
            REFERENCES projects (id, workspace_id);
    END IF;
END
$$;