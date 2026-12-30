-- 007: record the target model/provider on compiled context packages so
-- budget accounting is attributable per model (#19). Backfills existing rows
-- to the default model key.

ALTER TABLE context_packages
    ADD COLUMN IF NOT EXISTS model TEXT NOT NULL DEFAULT 'v1';
