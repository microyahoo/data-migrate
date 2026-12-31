BEGIN;

CREATE TABLE task_monitor_runs (
    execution_id uuid PRIMARY KEY,
    task_id text NOT NULL REFERENCES tasks(id) ON DELETE CASCADE,
    task_instance uuid NOT NULL,
    queue_id uuid NOT NULL,
    -- NULL for pre-migration tasks with unknown history; 0 until first observed.
    run_number bigint,
    queued_at timestamptz,
    started_at timestamptz,
    observed_at timestamptz,
    ended_at timestamptz
);
CREATE INDEX task_monitor_runs_number_idx ON task_monitor_runs(task_id, task_instance, run_number DESC NULLS LAST);
CREATE INDEX task_monitor_runs_history_idx ON task_monitor_runs(task_id, task_instance, observed_at DESC, execution_id DESC)
    WHERE observed_at IS NOT NULL;

CREATE FUNCTION bind_task_monitor_run() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE initial_number bigint := 0;
BEGIN
    IF TG_OP = 'UPDATE' THEN
        SELECT CASE WHEN run_number IS NOT NULL THEN 0 END INTO initial_number
        FROM task_monitor_runs WHERE execution_id = OLD.observation_execution_id;
    END IF;
    INSERT INTO task_monitor_runs(execution_id,task_id,task_instance,queue_id,run_number)
    VALUES(NEW.observation_execution_id,NEW.id,NEW.observation_instance,NEW.observation_queue_id,initial_number);
    RETURN NULL;
END $$;

CREATE TRIGGER bind_created_task_run AFTER INSERT ON tasks
FOR EACH ROW EXECUTE FUNCTION bind_task_monitor_run();
CREATE TRIGGER bind_rotated_task_run AFTER UPDATE ON tasks
FOR EACH ROW WHEN (OLD.observation_execution_id IS DISTINCT FROM NEW.observation_execution_id)
EXECUTE FUNCTION bind_task_monitor_run();

-- The projector processes each task's execution transitions in version order.
-- Record only confirmed runs, including late observations after a rerun.
CREATE FUNCTION observe_task_monitor_run() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    UPDATE task_monitor_runs b SET
        run_number = CASE WHEN b.run_number = 0 THEN 1 + (
            SELECT max(prior.run_number) FROM task_monitor_runs prior
            WHERE prior.task_id=b.task_id AND prior.task_instance=b.task_instance
        ) ELSE b.run_number END,
        started_at=NEW.started_at, observed_at=NEW.observed_at, ended_at=NEW.ended_at,
        queued_at=COALESCE(b.queued_at, (SELECT q.queued_at FROM observation_queues q
            WHERE q.queue_id=b.queue_id AND q.task_id=b.task_id AND q.closed_at=NEW.started_at))
    WHERE b.execution_id=NEW.execution_id AND b.task_id=NEW.task_id;
    RETURN NULL;
END $$;

CREATE TRIGGER observe_task_monitor_window AFTER INSERT OR UPDATE OF started_at,observed_at,ended_at ON observation_executions
FOR EACH ROW EXECUTE FUNCTION observe_task_monitor_run();

-- Only the current UUID can be attributed to an existing task incarnation.
INSERT INTO task_monitor_runs(execution_id,task_id,task_instance,queue_id,queued_at,started_at,observed_at,ended_at)
SELECT t.observation_execution_id,t.id,t.observation_instance,t.observation_queue_id,q.queued_at,e.started_at,e.observed_at,e.ended_at
FROM tasks t LEFT JOIN observation_executions e ON e.execution_id=t.observation_execution_id AND e.task_id=t.id
LEFT JOIN observation_queues q ON q.queue_id=t.observation_queue_id AND q.task_id=t.id AND q.closed_at=e.started_at;

COMMIT;
