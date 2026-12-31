-- Dedicated worker pools. The built-in "default" pool is not stored here, the
-- same way built-in regions are not stored in custom_regions.
CREATE TABLE IF NOT EXISTS worker_pools (
    id         TEXT        PRIMARY KEY,
    code       TEXT        NOT NULL UNIQUE,
    name       TEXT        NOT NULL,
    created_at TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL
);

-- The primary key on username enforces "a user belongs to at most one pool".
CREATE TABLE IF NOT EXISTS worker_pool_members (
    username TEXT PRIMARY KEY,
    pool_id  TEXT NOT NULL REFERENCES worker_pools(id) ON DELETE RESTRICT
);
CREATE INDEX IF NOT EXISTS worker_pool_members_pool_id_idx ON worker_pool_members (pool_id);

-- Pool code, operator-assigned only. Agent registration must never overwrite it.
ALTER TABLE workers ADD COLUMN IF NOT EXISTS pool TEXT NOT NULL DEFAULT 'default';

-- Lowercased IAM login name of the creator. Task.owner is the stable IAM key
-- (iam:<subject>), which an operator cannot type into a pool's member list.
ALTER TABLE tasks ADD COLUMN IF NOT EXISTS owner_username TEXT NOT NULL DEFAULT '';
