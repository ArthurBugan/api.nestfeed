-- no-transaction
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_share_links_group_id ON share_links (group_id);
