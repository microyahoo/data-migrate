BEGIN;
SET LOCAL lock_timeout='10s';
LOCK TABLE tasks,shards,shard_attempts,remotes IN ACCESS EXCLUSIVE MODE;
DROP TRIGGER observation_task_transition ON tasks;
DROP TRIGGER observation_shard_transition ON shards;
DROP TRIGGER observation_attempt_transition ON shard_attempts;
DROP TRIGGER observation_remote_transition ON remotes;

ALTER TABLE tasks ADD COLUMN observation_instance UUID NOT NULL DEFAULT gen_random_uuid(),
 ADD COLUMN observation_version BIGINT NOT NULL DEFAULT 1,
 ADD COLUMN observation_execution_id UUID NOT NULL DEFAULT gen_random_uuid(),
 ADD COLUMN observation_queue_id UUID NOT NULL DEFAULT gen_random_uuid();
ALTER TABLE shards ADD COLUMN observation_instance UUID NOT NULL DEFAULT gen_random_uuid(),
 ADD COLUMN observation_version BIGINT NOT NULL DEFAULT 1,
 ADD COLUMN observation_task_instance UUID,
 ADD COLUMN observation_execution_id UUID;
ALTER TABLE shard_attempts ADD COLUMN observation_instance UUID NOT NULL DEFAULT gen_random_uuid(),
 ADD COLUMN observation_version BIGINT NOT NULL DEFAULT 1,
 ADD COLUMN observation_task_instance UUID,
 ADD COLUMN observation_execution_id UUID,
 ADD COLUMN observation_shard_instance UUID;
ALTER TABLE remotes ADD COLUMN observation_instance UUID NOT NULL DEFAULT gen_random_uuid(),
 ADD COLUMN observation_version BIGINT NOT NULL DEFAULT 1;
ALTER TABLE observation_executions ADD COLUMN phase_started_at TIMESTAMPTZ;
UPDATE tasks task SET observation_execution_id=execution.execution_id FROM observation_executions execution
 WHERE execution.task_id=task.id AND execution.ended_at IS NULL;
UPDATE tasks task SET observation_queue_id=queue.queue_id FROM observation_queues queue
 WHERE queue.task_id=task.id AND queue.closed_at IS NULL;
UPDATE shards shard SET observation_task_instance=task.observation_instance,observation_execution_id=task.observation_execution_id FROM tasks task WHERE task.id=shard.task_id;
UPDATE shard_attempts attempt SET observation_task_instance=shard.observation_task_instance,observation_execution_id=shard.observation_execution_id,observation_shard_instance=shard.observation_instance FROM shards shard WHERE shard.id=attempt.shard_id;

CREATE TABLE observation_events (
 scan_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
 event_id UUID NOT NULL DEFAULT gen_random_uuid() UNIQUE,
 schema_version INTEGER NOT NULL DEFAULT 1,
 entity_kind TEXT NOT NULL CHECK(entity_kind IN ('task','shard','attempt','remote')),
 entity_instance UUID NOT NULL,
 entity_version BIGINT NOT NULL CHECK(entity_version>0),
 occurred_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
 old_value JSONB,
 new_value JSONB,
 baseline BOOLEAN NOT NULL DEFAULT FALSE,
 processed_at TIMESTAMPTZ,
 attempts INTEGER NOT NULL DEFAULT 0,
 retry_at TIMESTAMPTZ NOT NULL DEFAULT '-infinity',
 error TEXT NOT NULL DEFAULT '',
 quarantined BOOLEAN NOT NULL DEFAULT FALSE,
 UNIQUE(entity_kind,entity_instance,entity_version)
);
CREATE INDEX observation_events_pending ON observation_events(scan_id) WHERE processed_at IS NULL;
CREATE INDEX observation_events_ready ON observation_events(retry_at,scan_id) WHERE processed_at IS NULL AND NOT quarantined;
CREATE INDEX observation_events_remote_pending ON observation_events((COALESCE(new_value,old_value)->>'id')) WHERE processed_at IS NULL AND entity_kind='remote';
CREATE INDEX observation_events_cleanup ON observation_events(processed_at,scan_id) WHERE processed_at IS NOT NULL;
CREATE TABLE observation_entities (
 entity_kind TEXT NOT NULL,
 entity_instance UUID NOT NULL,
 entity_version BIGINT NOT NULL,
 occurred_at TIMESTAMPTZ NOT NULL,
 value JSONB NOT NULL,
 deleted BOOLEAN NOT NULL DEFAULT FALSE,
 PRIMARY KEY(entity_kind,entity_instance)
);
CREATE INDEX observation_entities_execution ON observation_entities((value->>'execution_id'),entity_kind) WHERE NOT deleted;
CREATE INDEX observation_entities_task_identity ON observation_entities((value->>'id')) WHERE entity_kind='task' AND NOT deleted;
CREATE TABLE observation_dirty_executions (execution_id UUID PRIMARY KEY);
CREATE TABLE observation_pipeline (
 singleton BOOLEAN PRIMARY KEY DEFAULT TRUE CHECK(singleton),
 last_success TIMESTAMPTZ,
 invalidated_at TIMESTAMPTZ,
 reconciled_at TIMESTAMPTZ
);
INSERT INTO observation_pipeline(singleton) VALUES(TRUE);
CREATE TABLE observation_remote_sync_exclusions (sync_id TEXT PRIMARY KEY);

CREATE FUNCTION observation_value(value tasks) RETURNS JSONB LANGUAGE sql STABLE AS $$
 SELECT jsonb_build_object('id',value.id,'instance',value.observation_instance,'state',value.status,
 'execution_id',value.observation_execution_id,'queue_id',value.observation_queue_id,
 'task_type',COALESCE(NULLIF(value.task_type,''),'sync'),'scheduled_start_at',value.scheduled_start_at,
 'source_region',COALESCE((SELECT params::jsonb->>'dm_region' FROM remotes WHERE name=split_part(value.source_fs,':',1)),''),
 'destination_region',COALESCE((SELECT params::jsonb->>'dm_region' FROM remotes WHERE name=split_part(value.destination_fs,':',1)),''));
$$;
CREATE FUNCTION observation_value(value shards) RETURNS JSONB LANGUAGE sql STABLE AS $$
 SELECT jsonb_build_object('id',value.id,'instance',value.observation_instance,'state',value.status,
 'task_id',value.task_id,'task_instance',value.observation_task_instance,'execution_id',value.observation_execution_id,
 'attempt_id',value.attempt_id);
$$;
CREATE FUNCTION observation_value(value shard_attempts) RETURNS JSONB LANGUAGE sql STABLE AS $$
 SELECT jsonb_build_object('id',value.attempt_id,'instance',value.observation_instance,'state',value.status,
 'shard_id',value.shard_id,'shard_instance',value.observation_shard_instance,'task_instance',value.observation_task_instance,'execution_id',value.observation_execution_id,
 'assignment_version',value.assignment_version,'scheduler_epoch',value.scheduler_epoch,'worker_id',value.worker_id);
$$;
CREATE FUNCTION observation_value(value remotes) RETURNS JSONB LANGUAGE sql STABLE AS $$
 SELECT jsonb_build_object('id',value.id,'instance',value.observation_instance,'region',COALESCE(value.params::jsonb->>'dm_region',''),
 'sync',CASE WHEN value.sync IS NULL THEN NULL ELSE jsonb_build_object('id',value.sync::jsonb->>'id','status',value.sync::jsonb->>'status',
 'started_at',value.sync::jsonb->'started_at','deadline',value.sync::jsonb->'deadline','finished_at',value.sync::jsonb->'finished_at') END);
$$;

CREATE FUNCTION observation_prepare() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE task_row tasks; shard_row shards; changed BOOLEAN;
BEGIN
 IF TG_TABLE_NAME='tasks' THEN
  IF TG_OP='UPDATE' THEN
   -- Invariant: a new observation execution starts only when the task leaves
   -- the active states and later returns to one. Progress advancing inside a
   -- single run must not rotate the execution id.
   --
   -- Keying the rotation on progress_epoch advancing violates that invariant.
   -- The run start path bumps progress_epoch together with (or immediately
   -- before) writing status, so a rerun presents OLD.status and NEW.status both
   -- active while the epoch grows. Rotating there makes observation_apply see
   -- old_execution<>execution and close the previous row as result='canceled',
   -- recording a phantom sub-second "canceled" before every real execution and
   -- inflating dataflux_task_result{result="canceled"}.
   --
   -- progress_epoch keeps its separate job: it fences progress writes to the
   -- current run. It does not identify the run.
   --
   -- Replacing a manifest import (uploading a new manifest while the task is
   -- already "importing") is also active -> active, but it does start a new
   -- execution. The caller expresses that intent instead of this rule guessing
   -- it: handleUploadPathsFile closes the abandoned import as 'canceled' before
   -- re-entering 'importing', so the terminal -> active branch above rotates
   -- the execution id and the new import gets its own started_at and checkpoint.
   -- Do not restore an epoch-based condition to cover that case - it would
   -- reintroduce the phantom cancellation this rule exists to prevent.
   IF OLD.status IN ('completed','succeeded','failed','canceled')
     AND NEW.status IN ('pending','importing','running') THEN
    NEW.observation_execution_id:=gen_random_uuid();
   END IF;
   IF NEW.status='pending' AND OLD.status<>'pending' THEN
    NEW.observation_queue_id:=gen_random_uuid(); NEW.observation_execution_id:=gen_random_uuid();
   END IF;
   changed:=observation_value(OLD) IS DISTINCT FROM observation_value(NEW);
  END IF;
 ELSIF TG_TABLE_NAME='shards' THEN
  IF TG_OP='INSERT' OR NEW.status='pending' THEN
   SELECT observation_instance,observation_execution_id INTO task_row.observation_instance,task_row.observation_execution_id FROM tasks WHERE id=NEW.task_id;
   IF FOUND THEN
    NEW.observation_task_instance:=task_row.observation_instance;
    NEW.observation_execution_id:=task_row.observation_execution_id;
   END IF;
  END IF;
  IF TG_OP='UPDATE' THEN changed:=observation_value(OLD) IS DISTINCT FROM observation_value(NEW); END IF;
 ELSIF TG_TABLE_NAME='shard_attempts' THEN
  IF TG_OP='INSERT' THEN
   SELECT observation_task_instance,observation_execution_id,observation_instance INTO shard_row.observation_task_instance,shard_row.observation_execution_id,shard_row.observation_instance FROM shards WHERE id=NEW.shard_id;
   NEW.observation_task_instance:=shard_row.observation_task_instance;
   NEW.observation_execution_id:=shard_row.observation_execution_id;
   NEW.observation_shard_instance:=shard_row.observation_instance;
  END IF;
  IF TG_OP='UPDATE' THEN changed:=observation_value(OLD) IS DISTINCT FROM observation_value(NEW); END IF;
 ELSE
  IF TG_OP='UPDATE' THEN changed:=observation_value(OLD) IS DISTINCT FROM observation_value(NEW); END IF;
 END IF;
 IF TG_OP='INSERT' THEN
  NEW.observation_version:=1;
 ELSE
  NEW.observation_instance:=OLD.observation_instance;
  NEW.observation_version:=OLD.observation_version+CASE WHEN changed THEN 1 ELSE 0 END;
 END IF;
 RETURN NEW;
END $$;

CREATE FUNCTION observation_capture() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE before_value JSONB; after_value JSONB; identity UUID; version BIGINT; kind TEXT;
BEGIN
 IF TG_OP='UPDATE' AND NEW.observation_version=OLD.observation_version THEN RETURN NEW; END IF;
 kind:=CASE TG_TABLE_NAME WHEN 'tasks' THEN 'task' WHEN 'shards' THEN 'shard' WHEN 'shard_attempts' THEN 'attempt' ELSE 'remote' END;
 IF TG_OP<>'INSERT' THEN before_value:=observation_value(OLD); END IF;
 IF TG_OP<>'DELETE' THEN after_value:=observation_value(NEW); END IF;
 identity:=CASE WHEN TG_OP='DELETE' THEN OLD.observation_instance ELSE NEW.observation_instance END;
 version:=CASE WHEN TG_OP='DELETE' THEN OLD.observation_version+1 ELSE NEW.observation_version END;
 INSERT INTO observation_events(entity_kind,entity_instance,entity_version,old_value,new_value) VALUES(kind,identity,version,before_value,after_value);
 IF TG_OP='DELETE' THEN RETURN OLD; END IF;
 RETURN NEW;
END $$;

INSERT INTO observation_events(entity_kind,entity_instance,entity_version,new_value,baseline)
 SELECT 'task',observation_instance,observation_version,observation_value(tasks),TRUE FROM tasks;
INSERT INTO observation_events(entity_kind,entity_instance,entity_version,new_value,baseline)
 SELECT 'shard',observation_instance,observation_version,observation_value(shards),TRUE FROM shards;
INSERT INTO observation_events(entity_kind,entity_instance,entity_version,new_value,baseline)
 SELECT 'attempt',observation_instance,observation_version,observation_value(shard_attempts),TRUE FROM shard_attempts;
INSERT INTO observation_events(entity_kind,entity_instance,entity_version,new_value,baseline)
 SELECT 'remote',observation_instance,observation_version,observation_value(remotes),TRUE FROM remotes;

CREATE TRIGGER observation_prepare BEFORE INSERT OR UPDATE ON tasks FOR EACH ROW EXECUTE FUNCTION observation_prepare();
CREATE TRIGGER observation_capture AFTER INSERT OR UPDATE OR DELETE ON tasks FOR EACH ROW EXECUTE FUNCTION observation_capture();
CREATE TRIGGER observation_prepare BEFORE INSERT OR UPDATE ON shards FOR EACH ROW EXECUTE FUNCTION observation_prepare();
CREATE TRIGGER observation_capture AFTER INSERT OR UPDATE OR DELETE ON shards FOR EACH ROW EXECUTE FUNCTION observation_capture();
CREATE TRIGGER observation_prepare BEFORE INSERT OR UPDATE ON shard_attempts FOR EACH ROW EXECUTE FUNCTION observation_prepare();
CREATE TRIGGER observation_capture AFTER INSERT OR UPDATE OR DELETE ON shard_attempts FOR EACH ROW EXECUTE FUNCTION observation_capture();
CREATE TRIGGER observation_prepare BEFORE INSERT OR UPDATE ON remotes FOR EACH ROW EXECUTE FUNCTION observation_prepare();
CREATE TRIGGER observation_capture AFTER INSERT OR UPDATE OR DELETE ON remotes FOR EACH ROW EXECUTE FUNCTION observation_capture();

CREATE FUNCTION observation_project_sync(sync_value JSONB,region_value TEXT,event_time TIMESTAMPTZ,closing BOOLEAN,baseline BOOLEAN) RETURNS void LANGUAGE plpgsql AS $$
DECLARE result_value TEXT; ended TIMESTAMPTZ; sync_identity TEXT;
BEGIN
 sync_identity:=sync_value->>'id';
 IF COALESCE(sync_identity,'')='' THEN RETURN; END IF;
 result_value:=CASE sync_value->>'status' WHEN 'succeeded' THEN 'success' WHEN 'failed' THEN 'failed' WHEN 'timed_out' THEN 'failed' WHEN 'skipped' THEN 'canceled' END;
 IF baseline AND result_value IS NOT NULL AND NOT EXISTS(SELECT 1 FROM observation_remote_syncs WHERE sync_id=sync_identity) THEN
  INSERT INTO observation_remote_sync_exclusions(sync_id) VALUES(sync_identity) ON CONFLICT DO NOTHING;
 END IF;
 IF EXISTS(SELECT 1 FROM observation_remote_sync_exclusions WHERE sync_id=sync_identity) THEN RETURN; END IF;
 IF closing AND result_value IS NULL THEN result_value:='canceled'; END IF;
 IF result_value IS NOT NULL THEN ended:=COALESCE((sync_value->>'finished_at')::timestamptz,event_time); END IF;
 INSERT INTO observation_remote_syncs(sync_id,remote_id,region,started_at,deadline,ended_at,result)
 VALUES(sync_identity,sync_value->>'remote_id',region_value,COALESCE((sync_value->>'started_at')::timestamptz,event_time),
 COALESCE((sync_value->>'deadline')::timestamptz,event_time),ended,result_value)
 ON CONFLICT(sync_id) DO UPDATE SET ended_at=EXCLUDED.ended_at,result=EXCLUDED.result
 WHERE observation_remote_syncs.ended_at IS NULL AND EXCLUDED.ended_at IS NOT NULL;
END $$;

CREATE FUNCTION observation_apply(event_scan_id BIGINT) RETURNS TEXT LANGUAGE plpgsql AS $$
DECLARE event observation_events; previous observation_entities; data JSONB; prior JSONB; source_region TEXT; destination_region TEXT;
 region_value TEXT; state_value TEXT; execution UUID; old_execution UUID; queue_identity UUID; result_value TEXT;
BEGIN
 SELECT * INTO STRICT event FROM observation_events WHERE scan_id=event_scan_id;
 IF event.schema_version<>1 THEN RAISE EXCEPTION 'unsupported observation schema %',event.schema_version; END IF;
 SELECT * INTO previous FROM observation_entities WHERE entity_kind=event.entity_kind AND entity_instance=event.entity_instance;
 IF FOUND THEN
  IF previous.entity_version>=event.entity_version THEN RETURN 'duplicate'; END IF;
  IF previous.entity_version+1<>event.entity_version THEN RETURN 'waiting_version'; END IF;
  IF (previous.value-'source_region'-'destination_region') IS DISTINCT FROM (event.old_value-'source_region'-'destination_region') THEN RAISE EXCEPTION 'observation previous value conflict'; END IF;
 ELSIF event.entity_version<>1 OR event.old_value IS NOT NULL THEN RETURN 'waiting_version';
 END IF;
 data:=COALESCE(event.new_value,event.old_value);
 prior:=event.old_value;
 state_value:=data->>'state';
 execution:=(data->>'execution_id')::uuid;
 IF event.entity_kind='task' THEN
  IF event.new_value IS NOT NULL AND EXISTS(SELECT 1 FROM observation_entities WHERE entity_kind='task' AND NOT deleted AND value->>'id'=data->>'id' AND entity_instance<>event.entity_instance) THEN RETURN 'waiting_task_instance'; END IF;
  source_region:=COALESCE(data->>'source_region',''); destination_region:=COALESCE(data->>'destination_region','');
  region_value:=CASE WHEN data->>'task_type'='insight' THEN source_region ELSE COALESCE(NULLIF(destination_region,''),source_region) END;
  old_execution:=(prior->>'execution_id')::uuid;
  IF prior->>'state'='pending' AND (event.new_value IS NULL OR state_value<>'pending' OR prior->>'queue_id' IS DISTINCT FROM data->>'queue_id') THEN
   UPDATE observation_queues SET closed_at=event.occurred_at WHERE queue_id=(prior->>'queue_id')::uuid AND closed_at IS NULL;
  END IF;
  IF old_execution IS NOT NULL AND (event.new_value IS NULL OR state_value IN ('completed','succeeded','failed','canceled','pending') OR old_execution<>execution) THEN
   result_value:=CASE WHEN event.new_value IS NULL OR old_execution<>execution THEN 'canceled' WHEN state_value IN ('completed','succeeded') THEN 'success' WHEN state_value='failed' THEN 'failed' ELSE 'canceled' END;
   UPDATE observation_executions SET ended_at=event.occurred_at,result=result_value,dispatch_wait_started_at=NULL WHERE execution_id=old_execution AND ended_at IS NULL;
  END IF;
  IF event.new_value IS NOT NULL AND state_value='pending' THEN
   queue_identity:=(data->>'queue_id')::uuid;
   INSERT INTO observation_queues(queue_id,task_id,queued_at) VALUES(queue_identity,data->>'id',GREATEST(event.occurred_at,COALESCE((data->>'scheduled_start_at')::timestamptz,event.occurred_at)))
   ON CONFLICT(queue_id) DO UPDATE SET queued_at=EXCLUDED.queued_at
   WHERE observation_queues.queued_at>event.occurred_at OR (data->>'scheduled_start_at')::timestamptz>event.occurred_at;
  ELSIF event.new_value IS NOT NULL AND state_value IN ('importing','running') THEN
   INSERT INTO observation_executions(execution_id,task_id,task_type,source_region,destination_region,region,started_at,observed_at,phase,phase_started_at)
   VALUES(execution,data->>'id',data->>'task_type',source_region,destination_region,region_value,CASE WHEN event.baseline THEN NULL ELSE event.occurred_at END,event.occurred_at,state_value,event.occurred_at)
   ON CONFLICT(execution_id) DO UPDATE SET phase=EXCLUDED.phase,
    phase_started_at=CASE WHEN observation_executions.phase IS DISTINCT FROM EXCLUDED.phase THEN EXCLUDED.phase_started_at ELSE COALESCE(observation_executions.phase_started_at,EXCLUDED.phase_started_at) END
   WHERE observation_executions.ended_at IS NULL;
  ELSIF event.new_value IS NOT NULL AND state_value IN ('canceling','deleting') THEN
   UPDATE observation_executions SET phase_started_at=CASE WHEN phase IS DISTINCT FROM state_value THEN event.occurred_at ELSE phase_started_at END,
    phase=state_value,dispatch_wait_started_at=NULL WHERE execution_id=execution AND ended_at IS NULL;
  END IF;
 ELSIF event.entity_kind IN ('shard','attempt') THEN
  IF data->>'task_instance' IS NOT NULL AND NOT EXISTS(SELECT 1 FROM observation_entities WHERE entity_kind='task' AND entity_instance=(data->>'task_instance')::uuid) THEN RETURN 'waiting_task'; END IF;
  IF event.entity_kind='attempt' AND data->>'shard_instance' IS NOT NULL AND NOT EXISTS(SELECT 1 FROM observation_entities WHERE entity_kind='shard' AND entity_instance=(data->>'shard_instance')::uuid) THEN RETURN 'waiting_shard'; END IF;
  IF state_value IN ('assigned','dispatched','running','starting','cancel_requested','stopping','unknown') OR prior->>'state' IN ('assigned','dispatched','running','starting','cancel_requested','stopping','unknown') THEN
   UPDATE observation_executions SET dispatch_wait_started_at=NULL WHERE execution_id IN (execution,(prior->>'execution_id')::uuid) AND ended_at IS NULL;
  END IF;
 ELSIF event.entity_kind='remote' THEN
  IF prior->'sync' IS NOT NULL AND (event.new_value IS NULL OR prior->'sync'->>'id' IS DISTINCT FROM data->'sync'->>'id') THEN
   PERFORM observation_project_sync((prior->'sync') || jsonb_build_object('remote_id',prior->>'id'),COALESCE(prior->>'region',''),event.occurred_at,TRUE,FALSE);
  END IF;
  IF event.new_value IS NOT NULL THEN
   PERFORM observation_project_sync((data->'sync') || jsonb_build_object('remote_id',data->>'id'),COALESCE(data->>'region',''),event.occurred_at,FALSE,event.baseline);
  END IF;
 END IF;
 INSERT INTO observation_dirty_executions(execution_id)
 SELECT identity FROM (VALUES(execution),((prior->>'execution_id')::uuid)) AS affected(identity)
 WHERE identity IS NOT NULL ON CONFLICT DO NOTHING;
 INSERT INTO observation_entities(entity_kind,entity_instance,entity_version,occurred_at,value,deleted)
 VALUES(event.entity_kind,event.entity_instance,event.entity_version,event.occurred_at,data,event.new_value IS NULL)
 ON CONFLICT(entity_kind,entity_instance) DO UPDATE SET entity_version=EXCLUDED.entity_version,occurred_at=EXCLUDED.occurred_at,value=EXCLUDED.value,deleted=EXCLUDED.deleted;
 RETURN 'applied';
END $$;

CREATE FUNCTION observation_project_batch(batch_size INTEGER) RETURNS INTEGER LANGUAGE plpgsql AS $$
DECLARE identity BIGINT; outcome TEXT; processed INTEGER:=0; message TEXT; error_state TEXT;
BEGIN
 FOR identity IN EXECUTE $events$ SELECT scan_id FROM observation_events event WHERE processed_at IS NULL AND NOT quarantined AND retry_at<=statement_timestamp()
  ORDER BY retry_at,scan_id LIMIT LEAST(GREATEST($1,1),1000) FOR UPDATE $events$ USING batch_size
 LOOP
  BEGIN
   outcome:=observation_apply(identity);
   IF outcome IN ('applied','duplicate') THEN
    UPDATE observation_events SET processed_at=clock_timestamp(),error='' WHERE scan_id=identity;
    processed:=processed+1;
   ELSE
    UPDATE observation_events SET error=outcome,retry_at=clock_timestamp()+interval '1 second' WHERE scan_id=identity;
   END IF;
  EXCEPTION WHEN OTHERS THEN
   GET STACKED DIAGNOSTICS message=MESSAGE_TEXT,error_state=RETURNED_SQLSTATE;
   UPDATE observation_events SET attempts=attempts+1,error=left(error_state || ': ' || message,512),quarantined=attempts+1>=3,retry_at=clock_timestamp()+interval '1 second' WHERE scan_id=identity;
  END;
 END LOOP;
 RETURN processed;
END $$;

CREATE FUNCTION observation_reconcile_dispatch(event_time TIMESTAMPTZ) RETURNS void LANGUAGE sql AS $$
 WITH counts AS (
  SELECT execution.execution_id,execution.task_id,execution.phase,execution.phase_started_at,
   COUNT(*) FILTER(WHERE entity.entity_kind='shard' AND entity.value->>'state'='pending') AS pending,
   COUNT(*) FILTER(WHERE entity.entity_kind='shard' AND entity.value->>'state' IN ('assigned','dispatched','running','unknown')) AS active,
   COUNT(*) FILTER(WHERE entity.entity_kind='attempt' AND entity.value->>'state' IN ('assigned','starting','running','cancel_requested','stopping','unknown')) AS attempts,
   MAX(entity.occurred_at) AS changed_at
  FROM observation_executions execution JOIN observation_dirty_executions dirty USING(execution_id) LEFT JOIN observation_entities entity
   ON entity.value->>'execution_id'=execution.execution_id::text AND NOT entity.deleted AND entity.entity_kind IN ('shard','attempt')
  WHERE execution.ended_at IS NULL GROUP BY execution.execution_id
 ), updated AS (
  UPDATE observation_executions execution SET dispatch_wait_started_at=CASE WHEN counts.phase='running' AND counts.pending>0 AND counts.active=0 AND counts.attempts=0
   THEN COALESCE(execution.dispatch_wait_started_at,GREATEST(counts.changed_at,counts.phase_started_at),event_time) ELSE NULL END FROM counts WHERE execution.execution_id=counts.execution_id RETURNING execution.execution_id
 )
 INSERT INTO observation_shard_counts(task_id,pending,active) SELECT task_id,pending,active FROM counts
 ON CONFLICT(task_id) DO UPDATE SET pending=EXCLUDED.pending,active=EXCLUDED.active;
 DELETE FROM observation_shard_counts counts WHERE task_id IN (SELECT task_id FROM observation_executions JOIN observation_dirty_executions USING(execution_id))
  AND NOT EXISTS(SELECT 1 FROM observation_executions WHERE observation_executions.task_id=counts.task_id AND ended_at IS NULL);
 DELETE FROM observation_dirty_executions;
$$;
COMMIT;
