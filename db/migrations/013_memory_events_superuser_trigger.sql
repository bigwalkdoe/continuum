-- 013: allow superusers in the memory_events immutability trigger
--
-- The memory_events trigger previously permitted writes only when the session
-- user was literally named "admin", which falsely rejected superuser
-- connections under other names (e.g. CI's POSTGRES_USER). Superusers are
-- administrators by definition, so the guard is now privilege-based: it blocks
-- only non-superusers who are not the admin role, leaving the unprivileged
-- app role (continuum_app, NOSUPERUSER) blocked while not rejecting
-- superusers under any name. Idempotent; safe to re-apply.

BEGIN;

CREATE OR REPLACE FUNCTION memory_events_protect()
RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'UPDATE' OR TG_OP = 'DELETE' THEN
        IF current_user <> 'admin'
            AND NOT EXISTS (
                SELECT 1 FROM pg_catalog.pg_roles
                WHERE rolname = current_user AND rolsuper
            )
        THEN
            RAISE EXCEPTION 'memory_events is immutable for non-admin roles';
        END IF;
    END IF;
    RETURN NEW;
END;
$$;

DROP TRIGGER IF EXISTS memory_events_immutable ON memory_events;
CREATE TRIGGER memory_events_immutable
BEFORE UPDATE OR DELETE ON memory_events
FOR EACH ROW EXECUTE FUNCTION memory_events_protect();

COMMIT;