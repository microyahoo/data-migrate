BEGIN;

-- This down migration removes file-backed metadata only. It intentionally does
-- not restore result_chunks.data NOT NULL: file-backed rows may have NULL BYTEA
-- payloads and cannot be reconstructed safely without reading their files.
ALTER TABLE result_chunks DROP COLUMN IF EXISTS chunk_bytes;
ALTER TABLE result_chunks DROP COLUMN IF EXISTS storage_uri;
ALTER TABLE result_sessions DROP COLUMN IF EXISTS overall_checksum;

COMMIT;
