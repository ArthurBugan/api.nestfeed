-- no-transaction
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_subscription_plans_users_user_id ON subscription_plans_users (user_id, started_at DESC);
