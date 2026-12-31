BEGIN;

ALTER TABLE result_sessions ADD COLUMN IF NOT EXISTS overall_checksum BYTEA;
ALTER TABLE result_chunks ADD COLUMN IF NOT EXISTS storage_uri TEXT NOT NULL DEFAULT '';
ALTER TABLE result_chunks ADD COLUMN IF NOT EXISTS chunk_bytes BIGINT NOT NULL DEFAULT 0;
-- Chunk payloads are stored in storage_uri when Server result-file mode is
-- enabled. Keep BYTEA for backward compatibility with inline rows, but allow
-- it to be NULL for file-backed chunks.
ALTER TABLE result_chunks ALTER COLUMN data DROP NOT NULL;
UPDATE result_chunks SET chunk_bytes = octet_length(data) WHERE chunk_bytes = 0;

COMMIT;
