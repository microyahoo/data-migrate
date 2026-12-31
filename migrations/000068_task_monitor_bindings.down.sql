BEGIN;
DROP TRIGGER observe_task_monitor_window ON observation_executions;
DROP TRIGGER bind_rotated_task_run ON tasks;
DROP TRIGGER bind_created_task_run ON tasks;
DROP FUNCTION observe_task_monitor_run();
DROP FUNCTION bind_task_monitor_run();
DROP TABLE task_monitor_runs;
COMMIT;
