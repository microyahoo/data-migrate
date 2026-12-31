-- Append-only per-run history. tasks keeps only the current run's counters and
-- observation_executions is pruned after 7 days, so neither can answer "who
-- moved how much data last month". No FK to tasks: rows must outlive deletion.
CREATE TABLE IF NOT EXISTS task_runs (
    task_id            TEXT        NOT NULL,
    run_epoch          BIGINT      NOT NULL,
    name               TEXT        NOT NULL DEFAULT '',
    task_type          TEXT        NOT NULL DEFAULT 'sync',
    owner              TEXT        NOT NULL DEFAULT '',
    owner_display_name TEXT        NOT NULL DEFAULT '',
    source_fs          TEXT        NOT NULL DEFAULT '',
    destination_fs     TEXT        NOT NULL DEFAULT '',
    status             TEXT        NOT NULL,
    bytes_done         BIGINT      NOT NULL DEFAULT 0,
    files_done         BIGINT      NOT NULL DEFAULT 0,
    shards_total       INT         NOT NULL DEFAULT 0,
    shards_failed      INT         NOT NULL DEFAULT 0,
    last_error         TEXT        NOT NULL DEFAULT '',
    started_at         TIMESTAMPTZ,
    finished_at        TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (task_id, run_epoch)
);
CREATE INDEX IF NOT EXISTS task_runs_finished_idx ON task_runs (finished_at);
CREATE INDEX IF NOT EXISTS task_runs_owner_finished_idx ON task_runs (owner, finished_at);

-- A single-shard retry keeps progress_epoch, so a run that fails and is then
-- repaired upserts the same row and ends with its final outcome.
-- GREATEST covers the cancel path, which skips the shard counter reconcile
-- and can leave shard_bytes_done behind the live bytes_done.
CREATE OR REPLACE FUNCTION record_task_run() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO task_runs (task_id, run_epoch, name, task_type, owner, owner_display_name,
        source_fs, destination_fs, status, bytes_done, files_done, shards_total, shards_failed,
        last_error, started_at, finished_at)
    VALUES (NEW.id, NEW.progress_epoch, NEW.name, COALESCE(NULLIF(NEW.task_type, ''), 'sync'),
        NEW.owner, NEW.owner_display_name, NEW.source_fs, NEW.destination_fs, NEW.status,
        GREATEST(NEW.shard_bytes_done, NEW.bytes_done), GREATEST(NEW.shard_files_done, NEW.files_done),
        NEW.shards_total, NEW.shards_failed, NEW.last_error, NEW.last_run_at, clock_timestamp())
    ON CONFLICT (task_id, run_epoch) DO UPDATE SET
        status = EXCLUDED.status,
        bytes_done = EXCLUDED.bytes_done,
        files_done = EXCLUDED.files_done,
        shards_total = EXCLUDED.shards_total,
        shards_failed = EXCLUDED.shards_failed,
        last_error = EXCLUDED.last_error,
        finished_at = EXCLUDED.finished_at;
    RETURN NULL;
END $$;

DROP TRIGGER IF EXISTS tasks_record_run ON tasks;
CREATE TRIGGER tasks_record_run AFTER UPDATE OF status ON tasks FOR EACH ROW
WHEN (OLD.status IS DISTINCT FROM NEW.status AND NEW.status IN ('completed', 'failed', 'canceled'))
EXECUTE FUNCTION record_task_run();

-- Seed the latest run of every finished task so the first report is not empty.
INSERT INTO task_runs (task_id, run_epoch, name, task_type, owner, owner_display_name,
    source_fs, destination_fs, status, bytes_done, files_done, shards_total, shards_failed,
    last_error, started_at, finished_at)
SELECT id, progress_epoch, name, COALESCE(NULLIF(task_type, ''), 'sync'), owner, owner_display_name,
    source_fs, destination_fs, status, GREATEST(shard_bytes_done, bytes_done), GREATEST(shard_files_done, files_done),
    shards_total, shards_failed, last_error, last_run_at, updated_at
FROM tasks WHERE status IN ('completed', 'failed', 'canceled')
ON CONFLICT (task_id, run_epoch) DO NOTHING;
