package store

import (
	"context"
	"fmt"

	"github.com/microyahoo/dataflux/internal/model"
)

func (p *PG) SumTaskTransfers(ctx context.Context, taskIDs []string) (map[string]model.TaskTransferTotal, error) {
	out := map[string]model.TaskTransferTotal{}
	if len(taskIDs) == 0 {
		return out, nil
	}
	rows, err := p.pool.Query(ctx, `
		SELECT task_id, COUNT(*), COALESCE(SUM(bytes_done), 0)::BIGINT, COALESCE(SUM(files_done), 0)::BIGINT
		FROM task_runs WHERE task_id = ANY($1)
		GROUP BY task_id`, taskIDs)
	if err != nil {
		return nil, fmt.Errorf("sum task transfers: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var id string
		var t model.TaskTransferTotal
		if err := rows.Scan(&id, &t.Runs, &t.Bytes, &t.Files); err != nil {
			return nil, fmt.Errorf("scan task transfers: %w", err)
		}
		out[id] = t
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate task transfers: %w", err)
	}
	return out, nil
}
