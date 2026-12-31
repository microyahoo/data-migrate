-- Everything the data-insight export manifest feature needs on the task row:
-- resume/fencing state, live progress, the persisted inline selection, and the
-- anomaly list's archive state.
--
-- One file on purpose. None of these statements needs its own transaction (only
-- CREATE INDEX CONCURRENTLY does, which is why 000066 is separate), so the
-- migrator can run them as a single Exec. The feature has not shipped, so there
-- is no schema history to preserve by keeping them apart.

-- Resume support.
--
-- The export manifest pipeline runs on ONE pinned Worker, so an Agent restart
-- interrupts a 12-minute-to-hours pass with nothing to show for it. These columns
-- let the Server (a) notice a task whose runner is gone, (b) re-dispatch it to the
-- same Worker, and (c) fence that re-dispatch so two of them cannot run at once.
--
--   * Orchestration state. attrs_dispatch_version is bumped by an atomic claim
--     before a re-dispatch; it doubles as the fence that discards a late result
--     from the command it superseded. attrs_resume_attempts bounds how many
--     times we retry, because the delivery layer's retry_count is reset to zero
--     on every Agent reconnect and therefore cannot bound anything long-lived.
--     attrs_interrupted_at records a recoverable interruption (timeout or
--     process death) so the sweep can tell it apart from a real failure.
--
--   * Result reporting. attrs_resumed / attrs_resumed_row / attrs_resume_reason
--     are what the detail page shows. attrs_phase distinguishes collecting from
--     merging without inventing a new task status, which would touch the
--     frontend label table, the sweep's status filter and the timeout path.
--
-- ADD COLUMN with a non-null default is metadata-only on PostgreSQL 11+, so this
-- does not rewrite diff_manifest_tasks.
ALTER TABLE diff_manifest_tasks
    ADD COLUMN IF NOT EXISTS attrs_dispatch_version BIGINT NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS attrs_resume_attempts  INT    NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS attrs_interrupted_at   TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS attrs_resumed          BOOLEAN NOT NULL DEFAULT FALSE,
    ADD COLUMN IF NOT EXISTS attrs_resumed_row      BIGINT  NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS attrs_resume_reason    TEXT    NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS attrs_phase            TEXT    NOT NULL DEFAULT '';

-- Live progress for the attribute pass.
--
-- The pass reports only once, at the end, so a 9.18M-file inventory (12.8 min) or
-- a 100M one (2.3 h) showed a static "scanning" label with no evidence of motion.
-- The Agent emits absolute counters on the best-effort channel after each finished
-- batch, which is safe to roll out in either direction: an older Server ignores an
-- unknown best-effort body instead of rejecting it.
--
-- attrs_rows_done is the only one the UI needs: the denominator is source_lines,
-- which the listing stage already persists. attrs_paths_rows exists because
-- file_list has no listing stage, so its row total is unknown until the very end
-- -- there the batch count is the only evidence of progress.
--
-- The persisted inline (pasted) selection lives beside them: until it existed, an
-- inline selection lived only in the create request and in the materialize command
-- payload, so the detail page could not say what the task was asked to export and
-- copying a task silently produced an empty selection.
--
-- selection_path_count exists so the list and detail views can say "1,234 paths
-- (pasted)" without loading the array: a 200k-line paste is a few megabytes, and
-- every list request would pay for it. The array is read only by the dedicated
-- selection endpoint, which pages.
--
-- The archive state for the anomaly list joins them. The attribute TSV has
-- attrs_download_* because it is pushed from the Worker to the object store after
-- completion; the file that explains every entry which did not come out clean --
-- one that produced no row, or one whose checksum failed -- needs the same
-- lifecycle, or it exists only on the Worker and nobody outside it can audit a run.
-- The object key is not stored: it is derived from attrs_object_key's directory
-- plus a fixed name, because the Server chooses that name itself when it issues
-- the copy. Only the outcome has to be remembered.
ALTER TABLE diff_manifest_tasks
    ADD COLUMN IF NOT EXISTS attrs_rows_done       BIGINT NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS attrs_paths_rows      BIGINT NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS selection_paths       JSONB  NOT NULL DEFAULT '[]'::jsonb,
    ADD COLUMN IF NOT EXISTS selection_path_count  INT    NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS attrs_issues_status   TEXT   NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS attrs_issues_error    TEXT   NOT NULL DEFAULT '';

-- The resume sweep asks for the tasks that are mid-pipeline, ordered by when they
-- were last touched. Both the filter and the order are in the index, so the sweep
-- never sorts and never scans the finished tasks a deployment accumulates forever.
--
-- "pending" is in the predicate on purpose. A task is inserted as pending and only
-- becomes listing once the runner goroutine starts; a crash in between leaves a row
-- no runner will ever touch, and leaving it out here would make it permanently
-- invisible to the sweep that exists to find exactly that.
--
-- Plain CREATE INDEX on purpose: diff_manifest_tasks holds insight tasks, not
-- shard-scale rows, and every existing index on this table (000020, 000024) is
-- plain. The CONCURRENTLY rule in this repo exists for agent_commands, which is a
-- different order of magnitude; see 000066.
CREATE INDEX IF NOT EXISTS diff_manifest_tasks_non_terminal_idx
    ON diff_manifest_tasks(updated_at)
    WHERE status IN ('pending', 'listing', 'attributing');
