-- Per-task opt-in for capacity-aware file-list sharding. The global
-- [scheduler] smart_sharding setting remains the master switch; a task only
-- plans by capacity when both are on.
ALTER TABLE tasks ADD COLUMN IF NOT EXISTS capacity_sharding BOOLEAN NOT NULL DEFAULT FALSE;
