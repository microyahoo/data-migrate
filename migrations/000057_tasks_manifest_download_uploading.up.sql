CREATE INDEX CONCURRENTLY tasks_manifest_download_uploading_idx
    ON tasks (manifest_download_updated_at)
    WHERE manifest_download_status = 'uploading';