ALTER TABLE videos
ADD COLUMN IF NOT EXISTS delete_started_at TIMESTAMP;

ALTER TABLE videos
ADD COLUMN IF NOT EXISTS delete_error TEXT;

CREATE INDEX IF NOT EXISTS videos_pending_delete_idx
ON videos (video_id)
WHERE delete_flag = 1;
