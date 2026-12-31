ALTER TABLE diff_manifest_tasks
    DROP COLUMN IF EXISTS destination_upload_job_id,
    DROP COLUMN IF EXISTS source_upload_job_id,
    DROP COLUMN IF EXISTS destination_upload_duration_ms,
    DROP COLUMN IF EXISTS source_upload_duration_ms,
    DROP COLUMN IF EXISTS destination_upload_speed,
    DROP COLUMN IF EXISTS source_upload_speed,
    DROP COLUMN IF EXISTS destination_upload_bytes,
    DROP COLUMN IF EXISTS source_upload_bytes,
    DROP COLUMN IF EXISTS destination_raw_bytes,
    DROP COLUMN IF EXISTS source_raw_bytes;
