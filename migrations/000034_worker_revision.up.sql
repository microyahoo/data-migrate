ALTER TABLE workers ADD COLUMN revision BIGINT NOT NULL DEFAULT 0;

-- Every write path (including raw active_shards adjustments in the Agent
-- unit of work) must advance the revision so SSE consumers can discard
-- out-of-order worker snapshots.
CREATE FUNCTION dataflux_bump_worker_revision() RETURNS trigger AS $$
BEGIN
    IF TG_OP = 'UPDATE' THEN
        NEW.revision := OLD.revision + 1;
    ELSE
        NEW.revision := 1;
    END IF;
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

CREATE TRIGGER workers_bump_revision
    BEFORE INSERT OR UPDATE ON workers
    FOR EACH ROW EXECUTE FUNCTION dataflux_bump_worker_revision();
