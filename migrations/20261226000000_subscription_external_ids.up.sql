-- These columns exist in production but were never captured in a migration.
-- IF NOT EXISTS makes this a no-op there and creates them everywhere else.
ALTER TABLE subscription_plans_users
    ADD COLUMN IF NOT EXISTS external_subscription_id TEXT,
    ADD COLUMN IF NOT EXISTS external_customer_id TEXT;
