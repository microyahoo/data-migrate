-- Data-insight export manifests gain an attribute sidecar: a TSV of per-file
-- metadata (size/type/mtime/atime/ctime) plus an optional MD5 column, produced
-- by the Worker's export_attrs phase.
--
-- export_attrs stores the normalized, canonical-order comma-joined attribute
-- list rather than TEXT[]: the read path is a plain strings.Split, and the
-- column/arg/scan triple in internal/store/diff_manifest.go stays text-only.
-- export_hash is an enum ("" = off, "md5sum") rather than a bool so a future
-- algorithm (sha256, crc64) needs no wire or schema change.
--
-- The attrs_* result columns mirror the existing source_*/destination_* ones:
-- counts and paths only, never file contents. attrs_object_key is the object
-- store key for the archived TSV; it is never serialized to the API (downloads
-- go through an authenticated 302), matching tasks.manifest_object_key.
--
-- ADD COLUMN with a non-null default is metadata-only on PostgreSQL 11+, so
-- this does not rewrite diff_manifest_tasks.
ALTER TABLE diff_manifest_tasks
    ADD COLUMN IF NOT EXISTS export_attrs   TEXT   NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS export_hash    TEXT   NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS attrs_path     TEXT   NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS attrs_lines    BIGINT NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS attrs_bytes    BIGINT NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS hash_bytes     BIGINT NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS hash_errors    BIGINT NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS attrs_missing  BIGINT NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS attrs_skipped  BIGINT NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS attrs_started_at   TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS attrs_completed_at TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS attrs_object_key        TEXT NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS attrs_download_status   TEXT NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS attrs_download_error    TEXT NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS attrs_download_updated_at TIMESTAMPTZ;
