-- no-transaction
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_group_members_user_id ON group_members (user_id);
