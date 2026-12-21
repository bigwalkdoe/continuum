-- 005_replication_consumer.sql
-- Add a claim lock timestamp to sync_outbox so crashed consumers can be
-- reclaimed, and keep the event payload on the outbox row for shipping.
ALTER TABLE sync_outbox ADD COLUMN IF NOT EXISTS locked_at TIMESTAMPTZ;
ALTER TABLE sync_outbox ADD COLUMN IF NOT EXISTS payload JSONB;
