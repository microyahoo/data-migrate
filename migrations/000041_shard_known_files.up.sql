-- Marks a shard whose inline paths are all confirmed regular files. The Agent
-- may then write them to a --files-from-raw list instead of emitting one
-- IncludeRule per path; rclone matches every source entry against every include
-- rule, so a large inline file list is O(entries × rules) and never finishes.
-- Root-level files from a scan set this; user-supplied path lists do not,
-- because their entries are not stat-checked and may name directories.
ALTER TABLE shards ADD COLUMN IF NOT EXISTS known_files BOOLEAN NOT NULL DEFAULT FALSE;