-- no-transaction
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_channels_group_id ON channels (group_id);
