-- no-transaction
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_groups_parent_id ON groups (parent_id);
