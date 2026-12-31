package store

import (
	"context"
	"errors"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/microyahoo/dataflux/internal/model"
)

type MonitorRun struct {
	ID         string     `json:"id"`
	Started    *time.Time `json:"started,omitempty"`
	Observed   *time.Time `json:"observed,omitempty"`
	Finished   *time.Time `json:"finished,omitempty"`
	Latest     *time.Time `json:"latest,omitempty"`
	Queued     *time.Time `json:"queued,omitempty"`
	Number     int        `json:"number,omitempty"`
	Current    bool       `json:"current"`
	FinalBytes *int64     `json:"final_bytes,omitempty"`
	// Only a terminal execution without a projected window needs recovery.
	// UpdatedAt bounds the search but is not the execution's finish time.
	RecoveryUntil *time.Time `json:"-"`
}
type MonitorEvent struct {
	At      time.Time `json:"at"`
	Kind    string    `json:"kind"`
	Shard   string    `json:"shard"`
	Attempt string    `json:"attempt"`
	Worker  string    `json:"worker"`
}

func (p *PG) GetTaskMonitorIdentity(ctx context.Context, id string) (*model.Task, bool) {
	var task model.Task
	err := p.pool.QueryRow(ctx, `SELECT id, task_type, owner, created_at, is_public, share_token FROM tasks WHERE id=$1`, id).
		Scan(&task.ID, &task.TaskType, &task.Owner, &task.CreatedAt, &task.IsPublic, &task.ShareToken)
	if err != nil {
		return nil, false
	}
	return &task, true
}

func (m *Memory) GetTaskMonitorIdentity(_ context.Context, id string) (*model.Task, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	t, ok := m.tasks[id]
	if !ok {
		return nil, false
	}
	return &model.Task{ID: t.ID, TaskType: t.TaskType, Owner: t.Owner, CreatedAt: t.CreatedAt, IsPublic: t.IsPublic, ShareToken: t.ShareToken}, true
}

// Bind every read to the same task incarnation and owner checked by the handler.
const monitorBindings = ` FROM tasks t JOIN task_monitor_runs b
 ON b.task_id=t.id AND b.task_instance=t.observation_instance `
const monitorSubject = ` WHERE t.id=$1 AND t.owner=$2 AND t.created_at=$3 `

func (p *PG) MonitorRun(ctx context.Context, t *model.Task, id string, includeFinalBytes bool) (*MonitorRun, error) {
	if id != "" {
		execution, err := uuid.Parse(id)
		if err != nil {
			return nil, nil
		}
		id = execution.String()
	}
	// A partial retry retains successful shards from the prior execution.
	// Sum only the selected run's logical bytes, matching the chart. Only
	// window requests need the total, never individual panels or event pages.
	// Reruns of pre-migration tasks also have a NULL run_number. Wait for
	// the projector to reach the terminal task version before recovering.
	var run MonitorRun
	err := p.pool.QueryRow(ctx, `SELECT b.execution_id::text,b.execution_id=t.observation_execution_id,
 b.started_at,b.observed_at,b.ended_at,COALESCE(c.evaluated_at,b.observed_at),
 COALESCE(b.queued_at,q.queued_at),COALESCE(b.run_number,0),
 CASE WHEN $5 AND b.execution_id=t.observation_execution_id AND t.status='completed' THEN (
   SELECT CASE WHEN count(*)=0 THEN COALESCE(NULLIF(t.bytes_done,0),t.shard_bytes_done)
     ELSE sum(s.bytes_done) FILTER (WHERE s.observation_execution_id=b.execution_id
       AND s.observation_task_instance=b.task_instance)::bigint END
   FROM shards s WHERE s.task_id=t.id
 ) END,
 CASE WHEN b.observed_at IS NULL AND b.run_number IS NULL AND b.execution_id=t.observation_execution_id
   AND t.status IN ('completed','failed','canceled') AND EXISTS (
     SELECT 1 FROM observation_entities e WHERE e.entity_kind='task'
       AND e.entity_instance=t.observation_instance AND e.entity_version=t.observation_version
       AND NOT e.deleted
   ) THEN t.updated_at END`+monitorBindings+`
 LEFT JOIN observation_execution_checkpoints c ON c.execution_id=b.execution_id
 LEFT JOIN observation_queues q ON b.observed_at IS NULL AND q.queue_id=b.queue_id AND q.closed_at IS NULL`+monitorSubject+`
 AND b.execution_id=COALESCE(NULLIF($4,'')::uuid,t.observation_execution_id)`,
		t.ID, t.Owner, t.CreatedAt, id, includeFinalBytes).Scan(&run.ID, &run.Current, &run.Started, &run.Observed, &run.Finished, &run.Latest, &run.Queued, &run.Number,
		&run.FinalBytes, &run.RecoveryUntil)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	return &run, err
}

func (p *PG) MonitorPastRuns(ctx context.Context, t *model.Task, offset int) ([]MonitorRun, error) {
	rows, err := p.pool.Query(ctx, `SELECT b.execution_id::text, b.started_at, b.observed_at, b.ended_at`+monitorBindings+monitorSubject+`
 AND b.execution_id<>t.observation_execution_id AND b.observed_at IS NOT NULL
 ORDER BY b.observed_at DESC,b.execution_id DESC LIMIT 11 OFFSET $4`, t.ID, t.Owner, t.CreatedAt, offset)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	runs := []MonitorRun{}
	for rows.Next() {
		var r MonitorRun
		if err := rows.Scan(&r.ID, &r.Started, &r.Observed, &r.Finished); err != nil {
			return nil, err
		}
		runs = append(runs, r)
	}
	return runs, rows.Err()
}

const monitorAttemptsSQL = `WITH attempts AS NOT MATERIALIZED (
 SELECT * FROM shard_attempts
 WHERE observation_execution_id=$4::uuid AND observation_task_instance=(
   SELECT observation_instance FROM tasks WHERE id=$1 AND owner=$2 AND created_at=$3
 )
)
`

// Only window discovery needs these bounds. Stop after one index entry per
// endpoint, including when no attempt has started or finished yet.
const monitorEventBoundsSQL = monitorAttemptsSQL + `
 SELECT (SELECT created_at FROM attempts ORDER BY created_at LIMIT 1),
        GREATEST(
          (SELECT created_at FROM attempts ORDER BY created_at DESC LIMIT 1),
          (SELECT started_at FROM attempts WHERE started_at IS NOT NULL ORDER BY started_at DESC LIMIT 1),
          (SELECT finished_at FROM attempts WHERE finished_at IS NOT NULL ORDER BY finished_at DESC LIMIT 1)
        )`

func (p *PG) MonitorEventBounds(ctx context.Context, t *model.Task, id string) (*time.Time, *time.Time, error) {
	var first, last *time.Time
	err := p.pool.QueryRow(ctx, monitorEventBoundsSQL, t.ID, t.Owner, t.CreatedAt, id).Scan(&first, &last)
	return first, last, err
}

// Each event stream needs at most the rows through the end of the requested page.
const monitorEventsSQL = monitorAttemptsSQL + `
SELECT at,kind,shard_id,attempt_id,worker_id FROM (
 (SELECT created_at AS at,'assigned' AS kind,shard_id,attempt_id,worker_id FROM attempts
  WHERE created_at BETWEEN $5 AND $6 ORDER BY created_at DESC,attempt_id LIMIT ($7::bigint+11))
 UNION ALL
 (SELECT started_at,'started',shard_id,attempt_id,worker_id FROM attempts
  WHERE started_at BETWEEN $5 AND $6 ORDER BY started_at DESC,attempt_id LIMIT ($7::bigint+11))
 UNION ALL
 (SELECT finished_at,status,shard_id,attempt_id,worker_id FROM attempts
  WHERE finished_at BETWEEN $5 AND $6 ORDER BY finished_at DESC,attempt_id LIMIT ($7::bigint+11))
) events ORDER BY at DESC,attempt_id,kind LIMIT 11 OFFSET $7`

func (p *PG) MonitorEvents(ctx context.Context, t *model.Task, id string, from, to time.Time, offset int) ([]MonitorEvent, error) {
	rows, err := p.pool.Query(ctx, monitorEventsSQL, t.ID, t.Owner, t.CreatedAt, id, from, to, offset)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	events := []MonitorEvent{}
	for rows.Next() {
		var e MonitorEvent
		if err := rows.Scan(&e.At, &e.Kind, &e.Shard, &e.Attempt, &e.Worker); err != nil {
			return nil, err
		}
		events = append(events, e)
	}
	return events, rows.Err()
}

// The memory store has no durable observation projection.
func (*Memory) MonitorRun(context.Context, *model.Task, string, bool) (*MonitorRun, error) {
	return nil, nil
}
func (*Memory) MonitorPastRuns(context.Context, *model.Task, int) ([]MonitorRun, error) {
	return []MonitorRun{}, nil
}
func (*Memory) MonitorEventBounds(context.Context, *model.Task, string) (*time.Time, *time.Time, error) {
	return nil, nil, nil
}
func (*Memory) MonitorEvents(context.Context, *model.Task, string, time.Time, time.Time, int) ([]MonitorEvent, error) {
	return []MonitorEvent{}, nil
}
