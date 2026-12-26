-- no-transaction
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_videos_group_id_published_at ON videos (group_id, published_at DESC);
