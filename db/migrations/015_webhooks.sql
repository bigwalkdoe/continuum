-- 015: webhook subscriptions and deliveries.
--
-- Adds per-workspace webhook subscriptions and the delivery queue. Deliveries
-- are enqueued in the same transaction as the triggering memory event so a
-- delivery is never lost when the event commits.
--
-- Idempotent: safe to re-run on a fresh install (schema.sql already contains
-- these tables) and on an existing volume that predates webhooks.

CREATE TABLE IF NOT EXISTS webhook_subscriptions (
    id UUID PRIMARY KEY,
    workspace_id UUID NOT NULL REFERENCES workspaces(id),
    url TEXT NOT NULL,
    -- JSON array of event types to fan out to; empty means all events.
    event_types JSONB NOT NULL DEFAULT '[]',
    -- Secret used to HMAC-sign deliveries (application should encrypt at rest
    -- in production; stored as text here).
    secret TEXT NOT NULL,
    active BOOLEAN NOT NULL DEFAULT true,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS webhook_subscriptions_workspace_idx
    ON webhook_subscriptions(workspace_id);

CREATE TABLE IF NOT EXISTS webhook_deliveries (
    id UUID PRIMARY KEY,
    workspace_id UUID NOT NULL REFERENCES workspaces(id),
    subscription_id UUID NOT NULL REFERENCES webhook_subscriptions(id),
    event_id UUID NOT NULL,
    event_type TEXT NOT NULL,
    payload JSONB NOT NULL,
    -- pending | delivering | succeeded | failed | dead
    status TEXT NOT NULL DEFAULT 'pending',
    attempts INTEGER NOT NULL DEFAULT 0,
    max_attempts INTEGER NOT NULL DEFAULT 8,
    next_attempt_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    last_error TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    delivered_at TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS webhook_deliveries_due_idx
    ON webhook_deliveries(next_attempt_at)
    WHERE status IN ('pending', 'failed');
CREATE INDEX IF NOT EXISTS webhook_deliveries_subscription_idx
    ON webhook_deliveries(subscription_id, created_at DESC);

ALTER TABLE webhook_subscriptions ENABLE ROW LEVEL SECURITY;
ALTER TABLE webhook_subscriptions FORCE ROW LEVEL SECURITY;
DROP POLICY IF EXISTS tenant_isolation_webhook_subscriptions ON webhook_subscriptions;
CREATE POLICY tenant_isolation_webhook_subscriptions ON webhook_subscriptions
    USING (app_all_workspaces() OR workspace_id = ANY(app_workspace_ids()) OR current_setting('app.trusted_worker', true) = 'on')
    WITH CHECK (app_all_workspaces() OR workspace_id = ANY(app_workspace_ids()) OR current_setting('app.trusted_worker', true) = 'on');

ALTER TABLE webhook_deliveries ENABLE ROW LEVEL SECURITY;
ALTER TABLE webhook_deliveries FORCE ROW LEVEL SECURITY;
DROP POLICY IF EXISTS tenant_isolation_webhook_deliveries ON webhook_deliveries;
CREATE POLICY tenant_isolation_webhook_deliveries ON webhook_deliveries
    USING (app_all_workspaces() OR workspace_id = ANY(app_workspace_ids()) OR current_setting('app.trusted_worker', true) = 'on')
    WITH CHECK (app_all_workspaces() OR workspace_id = ANY(app_workspace_ids()) OR current_setting('app.trusted_worker', true) = 'on');