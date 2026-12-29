-- 012: encrypted envelope columns (Phase 2)
--
-- Adds nullable encrypted-envelope columns to `memories` and `memory_events`
-- so sensitive fields can be stored at rest as ciphertext (AES-256-GCM
-- envelope: per-write DEK + KEK-wrapped DEK). Back-compat: plaintext columns
-- remain; rows written before encryption was enabled keep their plaintext and
-- are read as-is.

BEGIN;

ALTER TABLE memories
    ADD COLUMN IF NOT EXISTS content_encrypted TEXT,
    ADD COLUMN IF NOT EXISTS content_kek_version TEXT,
    ADD COLUMN IF NOT EXISTS content_wrapped_key TEXT;

ALTER TABLE memory_versions
    ADD COLUMN IF NOT EXISTS content_encrypted TEXT,
    ADD COLUMN IF NOT EXISTS content_kek_version TEXT,
    ADD COLUMN IF NOT EXISTS content_wrapped_key TEXT;

ALTER TABLE memory_events
    ADD COLUMN IF NOT EXISTS payload_encrypted TEXT,
    ADD COLUMN IF NOT EXISTS payload_kek_version TEXT,
    ADD COLUMN IF NOT EXISTS payload_wrapped_key TEXT;

-- Encrypted rows store a placeholder in `content`; exact-content dedupe must
-- only apply to plaintext rows or distinct encrypted payloads would collide
-- on the empty placeholder. Encrypted content remains opaque and is not
-- indexed/deduped in SQL.
DROP INDEX IF EXISTS memories_exact_dedupe_uidx;
CREATE UNIQUE INDEX memories_exact_dedupe_uidx
ON memories (workspace_id, memory_type, title, md5(content))
WHERE content_encrypted IS NULL;

COMMIT;