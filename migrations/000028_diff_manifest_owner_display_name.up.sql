ALTER TABLE diff_manifest_tasks ADD COLUMN IF NOT EXISTS owner_display_name TEXT NOT NULL DEFAULT '';
