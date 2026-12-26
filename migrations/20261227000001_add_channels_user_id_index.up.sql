-- no-transaction
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_channels_user_id ON channels (user_id);
