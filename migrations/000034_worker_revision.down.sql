DROP TRIGGER IF EXISTS workers_bump_revision ON workers;
DROP FUNCTION IF EXISTS dataflux_bump_worker_revision();
ALTER TABLE workers DROP COLUMN revision;
