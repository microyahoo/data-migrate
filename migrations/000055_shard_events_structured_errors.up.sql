CREATE INDEX CONCURRENTLY shard_events_attempt_error_idx
    ON shard_events (attempt_id, received_at DESC, event_id DESC)
    WHERE payload ? 'error'
      AND jsonb_typeof(payload->'error') = 'object'
      AND payload->'error' <> '{}'::jsonb;
