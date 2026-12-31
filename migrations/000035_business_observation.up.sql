BEGIN;

CREATE TABLE observation_executions (
    execution_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    task_id TEXT NOT NULL,
    task_type TEXT NOT NULL,
    source_region TEXT NOT NULL DEFAULT '',
    destination_region TEXT NOT NULL DEFAULT '',
    region TEXT NOT NULL DEFAULT '',
    started_at TIMESTAMPTZ,
    observed_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    ended_at TIMESTAMPTZ,
    result TEXT CHECK (result IN ('success','failed','canceled')),
    phase TEXT NOT NULL,
    dispatch_wait_started_at TIMESTAMPTZ,
    CHECK ((ended_at IS NULL) = (result IS NULL))
);
CREATE UNIQUE INDEX observation_executions_active ON observation_executions(task_id) WHERE ended_at IS NULL;
CREATE INDEX observation_executions_recent ON observation_executions(ended_at, execution_id) WHERE ended_at IS NOT NULL;

CREATE TABLE observation_queues (
    queue_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    task_id TEXT NOT NULL,
    queued_at TIMESTAMPTZ NOT NULL,
    closed_at TIMESTAMPTZ
);
CREATE UNIQUE INDEX observation_queues_active ON observation_queues(task_id) WHERE closed_at IS NULL;
CREATE INDEX observation_queues_cleanup ON observation_queues(closed_at,queue_id) WHERE closed_at IS NOT NULL;

CREATE TABLE observation_shard_counts (
    task_id TEXT PRIMARY KEY,
    pending BIGINT NOT NULL DEFAULT 0,
    active BIGINT NOT NULL DEFAULT 0
);
INSERT INTO observation_shard_counts(task_id,pending,active)
SELECT task_id,COUNT(*) FILTER(WHERE status='pending'),COUNT(*) FILTER(WHERE status IN ('assigned','dispatched','running','unknown')) FROM shards GROUP BY task_id;

CREATE FUNCTION observation_refresh_dispatch(task_identity TEXT) RETURNS void LANGUAGE sql AS $$
    UPDATE observation_executions execution SET dispatch_wait_started_at=CASE
      WHEN execution.phase='running' AND COALESCE((SELECT pending>0 AND active=0 FROM observation_shard_counts WHERE task_id=task_identity),FALSE)
        AND NOT EXISTS (SELECT 1 FROM shard_attempts attempt JOIN shards shard ON shard.id=attempt.shard_id
          WHERE shard.task_id=task_identity AND attempt.status IN ('assigned','starting','running','cancel_requested','stopping','unknown'))
      THEN COALESCE(dispatch_wait_started_at,clock_timestamp()) ELSE NULL END
    WHERE task_id=task_identity AND ended_at IS NULL;
$$;

CREATE FUNCTION observation_lock_counts(task_identity TEXT) RETURNS void LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO observation_shard_counts(task_id) VALUES(task_identity) ON CONFLICT(task_id) DO NOTHING;
    PERFORM 1 FROM observation_shard_counts WHERE task_id=task_identity FOR UPDATE;
END $$;

CREATE INDEX observation_attempts_active ON shard_attempts(shard_id) WHERE status IN ('assigned','starting','running','cancel_requested','stopping','unknown');
CREATE FUNCTION observation_attempt_transition() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE task_identity TEXT;
BEGIN
    IF TG_OP='UPDATE' AND OLD.status IS NOT DISTINCT FROM NEW.status THEN RETURN NEW; END IF;
    SELECT task_id INTO task_identity FROM shards WHERE id=CASE WHEN TG_OP='DELETE' THEN OLD.shard_id ELSE NEW.shard_id END;
    IF task_identity IS NOT NULL THEN
        PERFORM observation_lock_counts(task_identity);
        IF EXISTS(SELECT 1 FROM tasks WHERE id=task_identity) THEN
            PERFORM observation_refresh_dispatch(task_identity);
        ELSE
            DELETE FROM observation_shard_counts WHERE task_id=task_identity;
        END IF;
    END IF;
    IF TG_OP='DELETE' THEN RETURN OLD; END IF;
    RETURN NEW;
END $$;
CREATE CONSTRAINT TRIGGER observation_attempt_transition AFTER INSERT OR UPDATE OF status OR DELETE ON shard_attempts DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION observation_attempt_transition();

CREATE FUNCTION observation_shard_transition() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE identity TEXT; pending_delta BIGINT := 0; active_delta BIGINT := 0;
BEGIN
    identity := CASE WHEN TG_OP='DELETE' THEN OLD.task_id ELSE NEW.task_id END;
    IF TG_OP<>'INSERT' THEN
        pending_delta := pending_delta-CASE WHEN OLD.status='pending' THEN 1 ELSE 0 END;
        active_delta := active_delta-CASE WHEN OLD.status IN ('assigned','dispatched','running','unknown') THEN 1 ELSE 0 END;
    END IF;
    IF TG_OP<>'DELETE' THEN
        pending_delta := pending_delta+CASE WHEN NEW.status='pending' THEN 1 ELSE 0 END;
        active_delta := active_delta+CASE WHEN NEW.status IN ('assigned','dispatched','running','unknown') THEN 1 ELSE 0 END;
    END IF;
    IF pending_delta<>0 OR active_delta<>0 THEN
        PERFORM observation_lock_counts(identity);
        IF NOT EXISTS(SELECT 1 FROM tasks WHERE id=identity) THEN
            DELETE FROM observation_shard_counts WHERE task_id=identity;
            IF TG_OP='DELETE' THEN RETURN OLD; END IF;
            RETURN NEW;
        END IF;
        UPDATE observation_shard_counts SET pending=pending+pending_delta,active=active+active_delta WHERE task_id=identity;
        PERFORM observation_refresh_dispatch(identity);
    END IF;
    IF TG_OP='DELETE' THEN RETURN OLD; END IF;
    RETURN NEW;
END $$;
CREATE CONSTRAINT TRIGGER observation_shard_transition AFTER INSERT OR UPDATE OF status OR DELETE ON shards DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION observation_shard_transition();

CREATE TABLE observation_execution_checkpoints (
    execution_id UUID PRIMARY KEY REFERENCES observation_executions(execution_id),
    checkpoint JSONB NOT NULL DEFAULT '{}',
    evaluated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    lease_epoch BIGINT NOT NULL
);
CREATE TABLE observation_unit_checkpoints (
    execution_id UUID NOT NULL REFERENCES observation_executions(execution_id),
    unit_id TEXT NOT NULL,
    attempt_id TEXT NOT NULL,
    bytes_done BIGINT NOT NULL,
    files_done BIGINT NOT NULL,
    checks_done BIGINT NOT NULL,
    state TEXT NOT NULL,
    PRIMARY KEY(execution_id,unit_id)
);

CREATE TABLE observation_results (
    kind TEXT NOT NULL CHECK (kind IN ('task','remote')),
    region TEXT NOT NULL,
    task_type TEXT NOT NULL,
    result TEXT NOT NULL CHECK (result IN ('success','failed','canceled')),
    count BIGINT NOT NULL DEFAULT 0 CHECK(count >= 0),
    duration_count BIGINT NOT NULL DEFAULT 0,
    duration_sum DOUBLE PRECISION NOT NULL DEFAULT 0,
    duration_buckets BIGINT[] NOT NULL DEFAULT ARRAY[0,0,0,0,0,0,0,0,0,0,0,0]::BIGINT[],
    PRIMARY KEY(kind,region,task_type,result)
);

CREATE TABLE observation_remote_syncs (
    sync_id TEXT PRIMARY KEY,
    remote_id TEXT NOT NULL,
    region TEXT NOT NULL,
    started_at TIMESTAMPTZ NOT NULL,
    deadline TIMESTAMPTZ NOT NULL,
    ended_at TIMESTAMPTZ,
    result TEXT CHECK (result IN ('success','failed','canceled')),
    CHECK ((ended_at IS NULL) = (result IS NULL))
);
CREATE INDEX observation_remote_recent ON observation_remote_syncs(ended_at,sync_id) WHERE ended_at IS NOT NULL;
CREATE INDEX observation_remote_deadline ON observation_remote_syncs(deadline,sync_id) WHERE ended_at IS NULL;

CREATE TABLE observation_live_progress (
    attempt_id TEXT PRIMARY KEY,
    sample_id TEXT NOT NULL,
    sampled_at TIMESTAMPTZ NOT NULL,
    received_at TIMESTAMPTZ NOT NULL,
    speed DOUBLE PRECISION CHECK(speed >= 0 AND speed < 'Infinity'::float8),
	connection_id TEXT NOT NULL DEFAULT '',
	phase TEXT NOT NULL DEFAULT 'transferring' CHECK(phase IN ('transferring','verifying')),
	bytes_done BIGINT NOT NULL DEFAULT 0,
	files_done BIGINT NOT NULL DEFAULT 0,
    checks_done BIGINT NOT NULL DEFAULT 0
);

CREATE FUNCTION observation_record_result() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    kind_value TEXT;
    type_value TEXT;
    elapsed DOUBLE PRECISION;
    counts BIGINT[] := ARRAY[0,0,0,0,0,0,0,0,0,0,0,0]::BIGINT[];
    boundaries DOUBLE PRECISION[] := ARRAY[10,30,60,120,300,600,1800,3600,7200,14400,28800,86400];
    bucket_index INTEGER;
BEGIN
    IF NEW.ended_at IS NULL OR (TG_OP='UPDATE' AND OLD.ended_at IS NOT NULL) THEN RETURN NEW; END IF;
    kind_value := CASE WHEN TG_TABLE_NAME='observation_executions' THEN 'task' ELSE 'remote' END;
    type_value := CASE WHEN kind_value='task' THEN to_jsonb(NEW)->>'task_type' ELSE '' END;
    IF kind_value='task' AND NEW.started_at IS NOT NULL THEN
        elapsed := GREATEST(0,EXTRACT(EPOCH FROM NEW.ended_at-NEW.started_at));
        FOR bucket_index IN 1..12 LOOP
            counts[bucket_index] := CASE WHEN elapsed<=boundaries[bucket_index] THEN 1 ELSE 0 END;
        END LOOP;
    END IF;
    INSERT INTO observation_results(kind,region,task_type,result,count,duration_count,duration_sum,duration_buckets)
    VALUES(kind_value,NEW.region,type_value,NEW.result,1,CASE WHEN elapsed IS NULL THEN 0 ELSE 1 END,COALESCE(elapsed,0),counts)
    ON CONFLICT(kind,region,task_type,result) DO UPDATE SET
      count=observation_results.count+1,
      duration_count=observation_results.duration_count+EXCLUDED.duration_count,
      duration_sum=observation_results.duration_sum+EXCLUDED.duration_sum,
      duration_buckets=ARRAY(SELECT observation_results.duration_buckets[position]+EXCLUDED.duration_buckets[position] FROM generate_series(1,12) position);
    RETURN NEW;
END $$;
CREATE TRIGGER observation_execution_result AFTER INSERT OR UPDATE OF ended_at ON observation_executions FOR EACH ROW EXECUTE FUNCTION observation_record_result();
CREATE TRIGGER observation_remote_result AFTER INSERT OR UPDATE OF ended_at ON observation_remote_syncs FOR EACH ROW EXECUTE FUNCTION observation_record_result();

CREATE FUNCTION observation_task_transition() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    changed_at TIMESTAMPTZ := clock_timestamp();
    src_region TEXT;
    dst_region TEXT;
    due_at TIMESTAMPTZ;
BEGIN
    IF TG_OP='DELETE' THEN
        PERFORM observation_lock_counts(OLD.id);
        UPDATE observation_queues SET closed_at=changed_at WHERE task_id=OLD.id AND closed_at IS NULL;
        UPDATE observation_executions SET ended_at=changed_at,result='canceled',dispatch_wait_started_at=NULL WHERE task_id=OLD.id AND ended_at IS NULL;
        DELETE FROM observation_shard_counts WHERE task_id=OLD.id;
        RETURN OLD;
    END IF;
    IF TG_OP='UPDATE' AND OLD.status IS NOT DISTINCT FROM NEW.status
      AND OLD.scheduled_start_at IS NOT DISTINCT FROM NEW.scheduled_start_at THEN RETURN NEW; END IF;
    PERFORM observation_lock_counts(NEW.id);
    IF NEW.status='pending' THEN
        due_at := COALESCE(NEW.scheduled_start_at,changed_at);
        INSERT INTO observation_queues(task_id,queued_at) VALUES(NEW.id,GREATEST(changed_at,due_at))
        ON CONFLICT(task_id) WHERE closed_at IS NULL DO UPDATE SET queued_at=EXCLUDED.queued_at
          WHERE observation_queues.queued_at>changed_at OR due_at>changed_at;
    ELSE
        UPDATE observation_queues SET closed_at=changed_at WHERE task_id=NEW.id AND closed_at IS NULL;
    END IF;
    IF NEW.status IN ('importing','running') THEN
        SELECT COALESCE(params::jsonb->>'dm_region','') INTO src_region FROM remotes WHERE name=split_part(NEW.source_fs,':',1);
        SELECT COALESCE(params::jsonb->>'dm_region','') INTO dst_region FROM remotes WHERE name=split_part(NEW.destination_fs,':',1);
        INSERT INTO observation_executions(task_id,task_type,source_region,destination_region,region,started_at,phase)
        VALUES(NEW.id,COALESCE(NULLIF(NEW.task_type,''),'sync'),COALESCE(src_region,''),COALESCE(dst_region,''),
          CASE WHEN NEW.task_type='insight' THEN COALESCE(src_region,'') ELSE COALESCE(NULLIF(dst_region,''),src_region,'') END,changed_at,NEW.status)
        ON CONFLICT(task_id) WHERE ended_at IS NULL DO UPDATE SET phase=EXCLUDED.phase;
    ELSIF NEW.status IN ('canceling','deleting') THEN
        UPDATE observation_executions SET phase=NEW.status,dispatch_wait_started_at=NULL WHERE task_id=NEW.id AND ended_at IS NULL;
    ELSIF NEW.status IN ('completed','failed','canceled','pending') THEN
        UPDATE observation_executions SET ended_at=changed_at,
          result=CASE NEW.status WHEN 'completed' THEN 'success' WHEN 'failed' THEN 'failed' ELSE 'canceled' END,
          dispatch_wait_started_at=NULL WHERE task_id=NEW.id AND ended_at IS NULL;
    END IF;
    PERFORM observation_refresh_dispatch(NEW.id);
    RETURN NEW;
END $$;
CREATE CONSTRAINT TRIGGER observation_task_transition AFTER INSERT OR UPDATE OF status,scheduled_start_at OR DELETE ON tasks DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION observation_task_transition();

CREATE FUNCTION observation_remote_transition() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    sync_value JSONB;
    terminal_result TEXT;
BEGIN
    sync_value := NEW.sync::jsonb;
    IF sync_value IS NULL OR COALESCE(sync_value->>'id','')='' THEN RETURN NEW; END IF;
    terminal_result := CASE sync_value->>'status' WHEN 'succeeded' THEN 'success' WHEN 'failed' THEN 'failed' WHEN 'timed_out' THEN 'failed' WHEN 'skipped' THEN 'canceled' END;
    INSERT INTO observation_remote_syncs(sync_id,remote_id,region,started_at,deadline,ended_at,result)
    VALUES(sync_value->>'id',NEW.id,COALESCE(NEW.params::jsonb->>'dm_region',''),(sync_value->>'started_at')::timestamptz,
      (sync_value->>'deadline')::timestamptz,CASE WHEN terminal_result IS NULL THEN NULL ELSE COALESCE((sync_value->>'finished_at')::timestamptz,clock_timestamp()) END,terminal_result)
    ON CONFLICT(sync_id) DO UPDATE SET ended_at=EXCLUDED.ended_at,result=EXCLUDED.result
      WHERE observation_remote_syncs.ended_at IS NULL AND EXCLUDED.ended_at IS NOT NULL;
    RETURN NEW;
END $$;
CREATE TRIGGER observation_remote_transition AFTER INSERT OR UPDATE OF sync ON remotes FOR EACH ROW EXECUTE FUNCTION observation_remote_transition();

INSERT INTO observation_remote_syncs(sync_id,remote_id,region,started_at,deadline)
SELECT sync::jsonb->>'id',id,COALESCE(params::jsonb->>'dm_region',''),(sync::jsonb->>'started_at')::timestamptz,(sync::jsonb->>'deadline')::timestamptz
FROM remotes WHERE sync::jsonb->>'status'='running' AND COALESCE(sync::jsonb->>'id','')<>'';

INSERT INTO observation_queues(task_id,queued_at)
SELECT id,GREATEST(clock_timestamp(),COALESCE(scheduled_start_at,clock_timestamp())) FROM tasks WHERE status='pending';
INSERT INTO observation_executions(task_id,task_type,source_region,destination_region,region,phase)
SELECT task.id,COALESCE(NULLIF(task.task_type,''),'sync'),COALESCE(src.params::jsonb->>'dm_region',''),COALESCE(dst.params::jsonb->>'dm_region',''),
 CASE WHEN task.task_type='insight' THEN COALESCE(src.params::jsonb->>'dm_region','') ELSE COALESCE(NULLIF(dst.params::jsonb->>'dm_region',''),src.params::jsonb->>'dm_region','') END,task.status
FROM tasks task LEFT JOIN remotes src ON src.name=split_part(task.source_fs,':',1) LEFT JOIN remotes dst ON dst.name=split_part(task.destination_fs,':',1)
WHERE task.status IN ('importing','running','canceling','deleting');
SELECT observation_refresh_dispatch(task_id) FROM observation_executions WHERE ended_at IS NULL;

COMMIT;
