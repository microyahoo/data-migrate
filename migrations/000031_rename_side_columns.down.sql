-- Recreate the direction columns
ALTER TABLE tasks ADD COLUMN direction TEXT NOT NULL DEFAULT 'a_to_b';
ALTER TABLE shards ADD COLUMN direction TEXT NOT NULL DEFAULT 'a_to_b';

-- Rename columns back to side_a_fs/side_b_fs
ALTER TABLE tasks RENAME COLUMN source_fs TO side_a_fs;
ALTER TABLE tasks RENAME COLUMN destination_fs TO side_b_fs;

-- Note: We cannot restore the original b_to_a direction values
-- because that information is lost in the up migration.
-- All tasks will be a_to_b after rollback.
