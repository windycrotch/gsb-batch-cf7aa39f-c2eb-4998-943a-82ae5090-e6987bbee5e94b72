DROP INDEX IF EXISTS videos_pending_delete_idx;

ALTER TABLE videos DROP COLUMN IF EXISTS delete_error;
ALTER TABLE videos DROP COLUMN IF EXISTS delete_started_at;
