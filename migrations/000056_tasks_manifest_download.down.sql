ALTER TABLE tasks
    DROP COLUMN IF EXISTS manifest_download_updated_at,
    DROP COLUMN IF EXISTS manifest_download_error,
    DROP COLUMN IF EXISTS manifest_upload_temp_path,
    DROP COLUMN IF EXISTS manifest_object_key,
    DROP COLUMN IF EXISTS manifest_download_status;
