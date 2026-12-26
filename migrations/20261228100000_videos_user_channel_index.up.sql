-- no-transaction
-- The per-user existing-videos lookup of the YouTube video sync filters on
-- user_id and channel_id; without this it scanned the whole videos table
-- once per channel.
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_videos_user_channel ON videos (user_id, channel_id);
