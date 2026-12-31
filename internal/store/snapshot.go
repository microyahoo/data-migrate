package store

import (
	"context"
	"time"

	"github.com/microyahoo/dataflux/internal/model"
)

const upsertInsightSnapshotSQL = `
	INSERT INTO insight_snapshots
	  (id, task_id, shard_id, path_prefix, bytes_done, files_done, run_at, created_at)
	VALUES ($1,$2,$3,$4,$5,$6,$7,$8)
	ON CONFLICT (id) DO UPDATE SET
	  task_id=EXCLUDED.task_id,
	  shard_id=EXCLUDED.shard_id,
	  path_prefix=EXCLUDED.path_prefix,
	  bytes_done=EXCLUDED.bytes_done,
	  files_done=EXCLUDED.files_done,
	  run_at=EXCLUDED.run_at,
	  created_at=EXCLUDED.created_at`

func (p *PG) CreateInsightSnapshot(s *model.InsightSnapshot) error {
	_, err := p.pool.Exec(context.Background(), upsertInsightSnapshotSQL,
		s.ID, s.TaskID, s.ShardID, s.PathPrefix, s.BytesDone, s.FilesDone, s.RunAt, s.CreatedAt,
	)
	return err
}

func (p *PG) CreateInsightSnapshots(snapshots []*model.InsightSnapshot) error {
	if len(snapshots) == 0 {
		return nil
	}
	ctx := context.Background()
	tx, err := p.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx) //nolint:errcheck

	for _, snapshot := range snapshots {
		if _, err := tx.Exec(ctx, upsertInsightSnapshotSQL,
			snapshot.ID,
			snapshot.TaskID,
			snapshot.ShardID,
			snapshot.PathPrefix,
			snapshot.BytesDone,
			snapshot.FilesDone,
			snapshot.RunAt,
			snapshot.CreatedAt,
		); err != nil {
			return err
		}
	}
	return tx.Commit(ctx)
}

func (p *PG) ListInsightSnapshotsByTask(taskID string) []*model.InsightSnapshot {
	rows, err := p.pool.Query(context.Background(), `
		SELECT id, task_id, shard_id, path_prefix, bytes_done, files_done, run_at, created_at
		FROM insight_snapshots
		WHERE task_id=$1
		ORDER BY run_at DESC, path_prefix ASC`,
		taskID,
	)
	if err != nil {
		return nil
	}
	defer rows.Close()

	var snapshots []*model.InsightSnapshot
	for rows.Next() {
		s := &model.InsightSnapshot{}
		_ = rows.Scan(&s.ID, &s.TaskID, &s.ShardID, &s.PathPrefix, &s.BytesDone, &s.FilesDone, &s.RunAt, &s.CreatedAt)
		snapshots = append(snapshots, s)
	}
	return snapshots
}

func (p *PG) ListInsightRunsByTask(taskID string) ([]InsightRun, error) {
	rows, err := p.pool.Query(context.Background(), `
		SELECT run_at,
		       COUNT(*) AS snapshot_count,
		       COALESCE(SUM(bytes_done), 0) AS bytes_done,
		       COALESCE(SUM(files_done), 0) AS files_done
		FROM insight_snapshots
		WHERE task_id=$1
		GROUP BY run_at
		ORDER BY run_at DESC`,
		taskID,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var runs []InsightRun
	for rows.Next() {
		var run InsightRun
		if err := rows.Scan(&run.RunAt, &run.SnapshotCount, &run.BytesDone, &run.FilesDone); err != nil {
			return nil, err
		}
		runs = append(runs, run)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return runs, nil
}

func (p *PG) ListInsightSnapshotsByRun(taskID string, runAt time.Time, offset, limit int) ([]*model.InsightSnapshot, int, error) {
	var total int
	if err := p.pool.QueryRow(context.Background(), `
		SELECT COUNT(*)
		FROM insight_snapshots
		WHERE task_id=$1 AND run_at=$2`,
		taskID, runAt,
	).Scan(&total); err != nil {
		return nil, 0, err
	}

	rows, err := p.pool.Query(context.Background(), `
		SELECT id, task_id, shard_id, path_prefix, bytes_done, files_done, run_at, created_at
		FROM insight_snapshots
		WHERE task_id=$1 AND run_at=$2
		ORDER BY path_prefix ASC, id ASC
		LIMIT $3 OFFSET $4`,
		taskID, runAt, limit, offset,
	)
	if err != nil {
		return nil, 0, err
	}
	defer rows.Close()

	var snapshots []*model.InsightSnapshot
	for rows.Next() {
		snapshot := &model.InsightSnapshot{}
		if err := rows.Scan(
			&snapshot.ID,
			&snapshot.TaskID,
			&snapshot.ShardID,
			&snapshot.PathPrefix,
			&snapshot.BytesDone,
			&snapshot.FilesDone,
			&snapshot.RunAt,
			&snapshot.CreatedAt,
		); err != nil {
			return nil, 0, err
		}
		snapshots = append(snapshots, snapshot)
	}
	if err := rows.Err(); err != nil {
		return nil, 0, err
	}
	return snapshots, total, nil
}

func (p *PG) ListLatestInsightSnapshotsByTask(taskID string) ([]*model.InsightSnapshot, error) {
	rows, err := p.pool.Query(context.Background(), `
		SELECT id, task_id, shard_id, path_prefix, bytes_done, files_done, run_at, created_at
		FROM insight_snapshots
		WHERE task_id=$1
		  AND run_at = (
		    SELECT MAX(run_at)
		    FROM insight_snapshots
		    WHERE task_id=$1
		  )
		ORDER BY path_prefix ASC, id ASC`,
		taskID,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var snapshots []*model.InsightSnapshot
	for rows.Next() {
		snapshot := &model.InsightSnapshot{}
		if err := rows.Scan(
			&snapshot.ID,
			&snapshot.TaskID,
			&snapshot.ShardID,
			&snapshot.PathPrefix,
			&snapshot.BytesDone,
			&snapshot.FilesDone,
			&snapshot.RunAt,
			&snapshot.CreatedAt,
		); err != nil {
			return nil, err
		}
		snapshots = append(snapshots, snapshot)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return snapshots, nil
}

func (p *PG) CountInsightRuns() (map[string]int, error) {
	rows, err := p.pool.Query(context.Background(), `
		SELECT task_id, COUNT(DISTINCT run_at)
		FROM insight_snapshots
		GROUP BY task_id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	counts := make(map[string]int)
	for rows.Next() {
		var taskID string
		var runs int
		if err := rows.Scan(&taskID, &runs); err != nil {
			return nil, err
		}
		counts[taskID] = runs
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return counts, nil
}

func (p *PG) DeleteInsightSnapshotsByTask(taskID string) error {
	_, err := p.pool.Exec(context.Background(), `DELETE FROM insight_snapshots WHERE task_id=$1`, taskID)
	return err
}
