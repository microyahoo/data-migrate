ALTER TABLE tasks DROP COLUMN IF EXISTS owner_username;
ALTER TABLE workers DROP COLUMN IF EXISTS pool;
DROP TABLE IF EXISTS worker_pool_members;
DROP TABLE IF EXISTS worker_pools;
