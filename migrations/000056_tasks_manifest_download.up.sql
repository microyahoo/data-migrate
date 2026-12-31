ALTER TABLE tasks
    ADD COLUMN IF NOT EXISTS manifest_download_status TEXT NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS manifest_object_key TEXT NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS manifest_upload_temp_path TEXT NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS manifest_download_error TEXT NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS manifest_download_updated_at TIMESTAMPTZ;
