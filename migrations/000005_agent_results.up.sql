BEGIN;

ALTER TABLE result_sessions ADD COLUMN result_type TEXT NOT NULL DEFAULT '';
ALTER TABLE result_sessions ADD COLUMN content_type TEXT NOT NULL DEFAULT 'application/octet-stream';

CREATE TABLE result_chunks (
    result_id    TEXT NOT NULL REFERENCES result_sessions(result_id) ON DELETE CASCADE,
    chunk_index  BIGINT NOT NULL CHECK (chunk_index >= 0),
    data         BYTEA NOT NULL,
    checksum     BYTEA NOT NULL,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (result_id, chunk_index)
);

COMMIT;
