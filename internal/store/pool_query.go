package store

import (
	"context"
	"sort"

	"github.com/microyahoo/dataflux/internal/model"
)

func (p *PG) ListPoolsPage(ctx context.Context, offset, limit int) ([]*model.Pool, int, error) {
	var total int
	if err := p.pool.QueryRow(ctx, `SELECT count(*) FROM worker_pools`).Scan(&total); err != nil {
		return nil, 0, err
	}
	rows, err := p.pool.Query(ctx, `SELECT id, code, name, created_at, updated_at
		FROM worker_pools ORDER BY name, code LIMIT $1 OFFSET $2`, limit, offset)
	if err != nil {
		return nil, 0, err
	}
	pools := make([]*model.Pool, 0)
	ids := make([]string, 0)
	byID := make(map[string]*model.Pool)
	for rows.Next() {
		pool, err := scanPool(rows)
		if err != nil {
			rows.Close()
			return nil, 0, err
		}
		pool.Members = []string{}
		pools = append(pools, pool)
		ids = append(ids, pool.ID)
		byID[pool.ID] = pool
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, 0, err
	}
	if len(ids) == 0 {
		return pools, total, nil
	}
	members, err := p.pool.Query(ctx, `SELECT pool_id, username FROM worker_pool_members
		WHERE pool_id = ANY($1) ORDER BY username`, ids)
	if err != nil {
		return nil, 0, err
	}
	defer members.Close()
	for members.Next() {
		var id, username string
		if err := members.Scan(&id, &username); err != nil {
			return nil, 0, err
		}
		byID[id].Members = append(byID[id].Members, username)
	}
	return pools, total, members.Err()
}

func (p *PG) ListPoolWorkerIDs(ctx context.Context, code string) ([]string, error) {
	rows, err := p.pool.Query(ctx, `SELECT id FROM workers WHERE pool=$1 AND deleted_at IS NULL ORDER BY id`, code)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	ids := make([]string, 0)
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		ids = append(ids, id)
	}
	return ids, rows.Err()
}

func (p *PG) ListPoolWorkerIDsByCodes(ctx context.Context, codes []string) (map[string][]string, error) {
	out := make(map[string][]string, len(codes))
	if len(codes) == 0 {
		return out, nil
	}
	rows, err := p.pool.Query(ctx, `SELECT pool, id FROM workers WHERE deleted_at IS NULL AND pool = ANY($1) ORDER BY pool, id`, codes)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var code, id string
		if err := rows.Scan(&code, &id); err != nil {
			return nil, err
		}
		out[code] = append(out[code], id)
	}
	return out, rows.Err()
}

func (m *Memory) ListPoolWorkerIDsByCodes(ctx context.Context, codes []string) (map[string][]string, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	wanted := make(map[string]struct{}, len(codes))
	for _, code := range codes {
		wanted[code] = struct{}{}
	}
	out := make(map[string][]string, len(codes))
	for _, worker := range m.workers {
		code := model.WorkerPoolOf(worker)
		if _, ok := wanted[code]; ok {
			out[code] = append(out[code], worker.ID)
		}
	}
	for code := range out {
		sort.Strings(out[code])
	}
	return out, nil
}

func (m *Memory) ListPoolsPage(ctx context.Context, offset, limit int) ([]*model.Pool, int, error) {
	if err := ctx.Err(); err != nil {
		return nil, 0, err
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	pools := make([]*model.Pool, 0, len(m.pools))
	for _, pool := range m.pools {
		pools = append(pools, pool)
	}
	sortedPools(pools)
	total := len(pools)
	if offset > total {
		offset = total
	}
	end := min(offset+limit, total)
	page := make([]*model.Pool, 0, end-offset)
	for _, pool := range pools[offset:end] {
		page = append(page, m.clonePoolLocked(pool))
	}
	return page, total, nil
}

func (m *Memory) ListPoolWorkerIDs(ctx context.Context, code string) ([]string, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	ids := make([]string, 0)
	for _, worker := range m.workers {
		if model.WorkerPoolOf(worker) == code {
			ids = append(ids, worker.ID)
		}
	}
	sort.Strings(ids)
	return ids, nil
}
