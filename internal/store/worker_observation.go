package store

import (
	"context"
	"sort"

	"github.com/microyahoo/dataflux/internal/model"
)

type WorkerObservationReader interface {
	ListWorkersContext(context.Context) ([]*model.Worker, error)
}

func (p *PG) ListWorkersContext(ctx context.Context) ([]*model.Worker, error) {
	rows, err := p.pool.Query(ctx, `SELECT `+workerColumns+` FROM workers WHERE deleted_at IS NULL ORDER BY id ASC`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	workers := make([]*model.Worker, 0)
	for rows.Next() {
		worker, err := scanWorker(rows)
		if err != nil {
			return nil, err
		}
		workers = append(workers, worker)
	}
	return workers, rows.Err()
}

func (p *PG) Ping(ctx context.Context) error {
	return p.pool.Ping(ctx)
}

func (m *Memory) ListWorkersContext(ctx context.Context) ([]*model.Worker, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	workers := make([]*model.Worker, 0, len(m.workers))
	for _, worker := range m.workers {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		workers = append(workers, cloneWorker(worker))
	}
	sort.Slice(workers, func(left, right int) bool { return workers[left].ID < workers[right].ID })
	return workers, ctx.Err()
}
