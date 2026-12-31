package store

import (
	"context"
	"errors"
	"sort"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/microyahoo/dataflux/internal/model"
)

// ErrPoolMemberTaken means a username is already a member of another pool.
var ErrPoolMemberTaken = errors.New("user already belongs to another pool")

// ErrPoolNotFound means the pool does not exist, possibly because it was
// deleted concurrently.
var ErrPoolNotFound = errors.New("pool not found")

// PoolInUseError reports why DeletePool refused: a live worker or a member
// still references the pool. Exactly one field is set.
type PoolInUseError struct {
	WorkerID string
	Member   string
}

func (e *PoolInUseError) Error() string {
	if e.WorkerID != "" {
		return "pool still has worker " + e.WorkerID
	}
	return "pool still has member " + e.Member
}

func (p *PG) CreatePool(pl *model.Pool) error {
	_, err := p.pool.Exec(context.Background(), `
		INSERT INTO worker_pools (id, code, name, created_at, updated_at)
		VALUES ($1,$2,$3,$4,$5)`,
		pl.ID, pl.Code, pl.Name, pl.CreatedAt, pl.UpdatedAt,
	)
	return err
}

func (p *PG) GetPool(id string) (*model.Pool, bool) {
	pl, err := scanPool(p.pool.QueryRow(context.Background(), `
		SELECT id, code, name, created_at, updated_at FROM worker_pools WHERE id=$1`, id))
	if err != nil {
		return nil, false
	}
	pl.Members = p.poolMembers(pl.ID)
	return pl, true
}

func (p *PG) GetPoolByCode(code string) (*model.Pool, bool) {
	pl, err := scanPool(p.pool.QueryRow(context.Background(), `
		SELECT id, code, name, created_at, updated_at FROM worker_pools WHERE code=$1`, code))
	if err != nil {
		return nil, false
	}
	pl.Members = p.poolMembers(pl.ID)
	return pl, true
}

func (p *PG) ListPools() []*model.Pool {
	rows, err := p.pool.Query(context.Background(), `
		SELECT id, code, name, created_at, updated_at
		FROM worker_pools ORDER BY name ASC, code ASC`)
	if err != nil {
		return nil
	}
	out := make([]*model.Pool, 0)
	byID := make(map[string]*model.Pool)
	for rows.Next() {
		if pl, err := scanPool(rows); err == nil {
			pl.Members = []string{}
			out = append(out, pl)
			byID[pl.ID] = pl
		}
	}
	rows.Close()
	memberRows, err := p.pool.Query(context.Background(), `
		SELECT pool_id, username FROM worker_pool_members ORDER BY username ASC`)
	if err != nil {
		return out
	}
	defer memberRows.Close()
	for memberRows.Next() {
		var poolID, username string
		if memberRows.Scan(&poolID, &username) == nil {
			if pl, ok := byID[poolID]; ok {
				pl.Members = append(pl.Members, username)
			}
		}
	}
	return out
}

func (p *PG) UpdatePool(pl *model.Pool) error {
	_, err := p.pool.Exec(context.Background(), `
		UPDATE worker_pools SET name=$2, updated_at=$3 WHERE id=$1`,
		pl.ID, pl.Name, pl.UpdatedAt,
	)
	return err
}

// DeletePool removes an unused pool. The FOR UPDATE lock serializes it with
// SetWorkerPool (FOR SHARE) and member inserts (FK check), so a worker or
// member cannot be attached between the in-use checks and the delete.
func (p *PG) DeletePool(id string) error {
	ctx := context.Background()
	tx, err := p.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	var code string
	if err := tx.QueryRow(ctx, `SELECT code FROM worker_pools WHERE id=$1 FOR UPDATE`, id).Scan(&code); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrPoolNotFound
		}
		return err
	}
	var workerID string
	err = tx.QueryRow(ctx, `SELECT id FROM workers WHERE pool=$1 AND deleted_at IS NULL ORDER BY id LIMIT 1`, code).Scan(&workerID)
	if err == nil {
		return &PoolInUseError{WorkerID: workerID}
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return err
	}
	var member string
	err = tx.QueryRow(ctx, `SELECT username FROM worker_pool_members WHERE pool_id=$1 ORDER BY username LIMIT 1`, id).Scan(&member)
	if err == nil {
		return &PoolInUseError{Member: member}
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return err
	}
	if _, err := tx.Exec(ctx, `DELETE FROM worker_pools WHERE id=$1`, id); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// poolMembershipLockClass namespaces the advisory lock that serializes
// SetPoolMembers.
const poolMembershipLockClass = 0x64667063 // "dfpc"

// SetPoolMembers replaces the pool's member list in one transaction.
//
// Membership changes are serialized globally. username is unique across pools,
// so two concurrent replacements that insert the same users in different
// orders wait on each other's uncommitted index entries and deadlock, and a
// replacement racing one that is removing a user from another pool reports a
// false ErrPoolMemberTaken.
func (p *PG) SetPoolMembers(poolID string, usernames []string) error {
	ctx := context.Background()
	tx, err := p.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock($1, 0)`, int32(poolMembershipLockClass)); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `DELETE FROM worker_pool_members WHERE pool_id=$1`, poolID); err != nil {
		return err
	}
	for _, username := range usernames {
		if _, err := tx.Exec(ctx, `INSERT INTO worker_pool_members (username, pool_id) VALUES ($1,$2)`, username, poolID); err != nil {
			var pgErr *pgconn.PgError
			if errors.As(err, &pgErr) && pgErr.Code == "23505" {
				return ErrPoolMemberTaken
			}
			if errors.As(err, &pgErr) && pgErr.Code == "23503" {
				return ErrPoolNotFound
			}
			return err
		}
	}
	return tx.Commit(ctx)
}

// ListPoolMemberships maps every pool member's username to its pool code.
func (p *PG) ListPoolMemberships() (map[string]string, error) {
	rows, err := p.pool.Query(context.Background(), `
		SELECT m.username, wp.code
		FROM worker_pool_members m JOIN worker_pools wp ON wp.id = m.pool_id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make(map[string]string)
	for rows.Next() {
		var username, code string
		if err := rows.Scan(&username, &code); err != nil {
			return nil, err
		}
		out[username] = code
	}
	return out, rows.Err()
}

// SetWorkerPool writes only the pool column so Agent heartbeats, which go
// through RegisterWorker/UpdateWorker, can never revert an operator's choice.
// A dedicated pool's row is held FOR SHARE until commit, so a concurrent
// DeletePool either sees this worker or makes this call fail with
// ErrPoolNotFound.
func (p *PG) SetWorkerPool(workerID, pool string) error {
	ctx := context.Background()
	tx, err := p.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if err := setWorkerPool(ctx, tx, workerID, pool); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func setWorkerPool(ctx context.Context, tx pgx.Tx, workerID, pool string) error {
	if pool != model.DefaultPool {
		var one int
		if err := tx.QueryRow(ctx, `SELECT 1 FROM worker_pools WHERE code=$1 FOR SHARE`, pool).Scan(&one); err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return ErrPoolNotFound
			}
			return err
		}
	}
	tag, err := tx.Exec(ctx, `UPDATE workers SET pool=$2 WHERE id=$1 AND deleted_at IS NULL`, workerID, pool)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return errors.New("worker not found")
	}
	return nil
}

func (p *PG) poolMembers(poolID string) []string {
	rows, err := p.pool.Query(context.Background(),
		`SELECT username FROM worker_pool_members WHERE pool_id=$1 ORDER BY username ASC`, poolID)
	if err != nil {
		return []string{}
	}
	defer rows.Close()
	out := []string{}
	for rows.Next() {
		var username string
		if rows.Scan(&username) == nil {
			out = append(out, username)
		}
	}
	return out
}

func scanPool(row pgx.Row) (*model.Pool, error) {
	pl := &model.Pool{}
	err := row.Scan(&pl.ID, &pl.Code, &pl.Name, &pl.CreatedAt, &pl.UpdatedAt)
	return pl, err
}

func sortedPools(pools []*model.Pool) {
	sort.Slice(pools, func(i, j int) bool {
		if pools[i].Name == pools[j].Name {
			return pools[i].Code < pools[j].Code
		}
		return pools[i].Name < pools[j].Name
	})
}
