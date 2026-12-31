CREATE INDEX CONCURRENTLY shards_attempt_idx
    ON shards (attempt_id)
    WHERE attempt_id IS NOT NULL;
