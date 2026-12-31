-- First, swap source/dest values for all existing b_to_a tasks
-- (so they become source=sideB, dest=sideA before the rename)
UPDATE tasks
SET side_a_fs = side_b_fs,
    side_b_fs = side_a_fs
WHERE direction = 'b_to_a';

-- Rename columns to reflect source/destination semantics
ALTER TABLE tasks RENAME COLUMN side_a_fs TO source_fs;
ALTER TABLE tasks RENAME COLUMN side_b_fs TO destination_fs;

-- Drop the direction column from tasks and shards
ALTER TABLE tasks DROP COLUMN direction;
ALTER TABLE shards DROP COLUMN direction;
