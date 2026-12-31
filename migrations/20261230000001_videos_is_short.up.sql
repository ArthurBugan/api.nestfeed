-- Whether a video is a YouTube Short, checked at sync time (NULL when the
-- check could not tell, for example rows synced before this column). The
-- group feed's Videos / Shorts filter falls back to the duration for NULLs.
ALTER TABLE videos ADD COLUMN IF NOT EXISTS is_short BOOLEAN;
