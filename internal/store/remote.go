package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/util"
)

var ErrRemoteSyncRunning = errors.New("远端正在同步，请等待同步完成后再修改或删除")

const remoteColumns = `id, name, type, params, mount_points, allowed_users, created_at, updated_at, sync`
const remoteSyncUnlocked = `(sync IS NULL OR sync->>'status' <> 'running' OR (sync->>'deadline')::timestamptz <= NOW())`

func (p *PG) CreateRemote(r *model.Remote) error {
	paramsJSON, _ := json.Marshal(r.Params)
	mountsJSON, _ := json.Marshal(r.MountPoints)
	usersJSON, _ := json.Marshal(r.AllowedUsers)
	syncJSON, _ := json.Marshal(r.Sync)
	_, err := p.pool.Exec(context.Background(), `
		INSERT INTO remotes (id, name, type, params, mount_points, allowed_users, created_at, updated_at, sync)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8,NULLIF($9::jsonb, 'null'::jsonb))`,
		r.ID, r.Name, r.Type, string(paramsJSON), string(mountsJSON), string(usersJSON), r.CreatedAt, r.UpdatedAt, string(syncJSON),
	)
	return err
}

func (p *PG) GetRemote(id string) (*model.Remote, bool) {
	return p.GetRemoteContext(context.Background(), id)
}

func (storage *PG) GetRemoteContext(ctx context.Context, id string) (*model.Remote, bool) {
	row := storage.pool.QueryRow(ctx,
		`SELECT `+remoteColumns+` FROM remotes WHERE id=$1`, id)
	r, err := scanRemote(row)
	if err != nil {
		return nil, false
	}
	return r, true
}

func (p *PG) GetRemoteByName(name string) (*model.Remote, bool) {
	row := p.pool.QueryRow(context.Background(),
		`SELECT `+remoteColumns+` FROM remotes WHERE name=$1`, name)
	r, err := scanRemote(row)
	if err != nil {
		return nil, false
	}
	return r, true
}

func (p *PG) ListRemotes() []*model.Remote {
	remotes, _ := p.ListRemotesPage(0, 0)
	return remotes
}

func (p *PG) ListRemotesPage(offset, limit int) ([]*model.Remote, int) {
	var total int
	if err := p.pool.QueryRow(context.Background(),
		`SELECT COUNT(*) FROM remotes`).Scan(&total); err != nil {
		return nil, 0
	}
	if offset < 0 {
		offset = 0
	}
	if offset >= total {
		return []*model.Remote{}, total
	}

	q := `SELECT ` + remoteColumns + ` FROM remotes ORDER BY created_at DESC, id ASC`
	var rows pgx.Rows
	var err error
	if limit > 0 {
		rows, err = p.pool.Query(context.Background(), q+` LIMIT $1 OFFSET $2`, limit, offset)
	} else if offset > 0 {
		rows, err = p.pool.Query(context.Background(), q+` OFFSET $1`, offset)
	} else {
		rows, err = p.pool.Query(context.Background(), q)
	}
	if err != nil {
		return nil, total
	}
	defer rows.Close()
	var out []*model.Remote
	for rows.Next() {
		if r, err := scanRemote(rows); err == nil {
			out = append(out, r)
		}
	}
	return out, total
}

func (p *PG) UpdateRemote(r *model.Remote) error {
	paramsJSON, _ := json.Marshal(r.Params)
	mountsJSON, _ := json.Marshal(r.MountPoints)
	usersJSON, _ := json.Marshal(r.AllowedUsers)
	syncJSON, _ := json.Marshal(r.Sync)
	tag, err := p.pool.Exec(context.Background(), `
		UPDATE remotes SET name=$2, type=$3, params=$4, mount_points=$5, allowed_users=$6, updated_at=$7, sync=NULLIF($8::jsonb, 'null'::jsonb) WHERE id=$1 AND `+remoteSyncUnlocked,
		r.ID, r.Name, r.Type, string(paramsJSON), string(mountsJSON), string(usersJSON), r.UpdatedAt, string(syncJSON),
	)
	if err == nil && tag.RowsAffected() == 0 {
		return p.remoteMutationError(r.ID)
	}
	return err
}

// UpdateRemotes writes a batch of remote updates in one transaction so a
// source-region binding move (remove from the old target, add to the new one)
// cannot be observed or persisted half-applied. Rows are updated in ID order
// to keep the lock order deterministic for concurrent batches.
func (p *PG) UpdateRemotes(rs []*model.Remote) error {
	if len(rs) == 0 {
		return nil
	}
	ordered := make([]*model.Remote, len(rs))
	copy(ordered, rs)
	sort.Slice(ordered, func(i, j int) bool { return ordered[i].ID < ordered[j].ID })
	ctx := context.Background()
	tx, err := p.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	for _, r := range ordered {
		paramsJSON, _ := json.Marshal(r.Params)
		mountsJSON, _ := json.Marshal(r.MountPoints)
		usersJSON, _ := json.Marshal(r.AllowedUsers)
		syncJSON, _ := json.Marshal(r.Sync)
		tag, err := tx.Exec(ctx, `
			UPDATE remotes SET name=$2, type=$3, params=$4, mount_points=$5, allowed_users=$6, updated_at=$7, sync=NULLIF($8::jsonb, 'null'::jsonb) WHERE id=$1 AND `+remoteSyncUnlocked,
			r.ID, r.Name, r.Type, string(paramsJSON), string(mountsJSON), string(usersJSON), r.UpdatedAt, string(syncJSON),
		)
		if err != nil {
			return err
		}
		if tag.RowsAffected() == 0 {
			// Check on the same transaction connection. p.remoteMutationError
			// opens another pool connection while this transaction still holds
			// its connection, which can stall on a single-connection pool.
			var exists bool
			if err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM remotes WHERE id=$1)`, r.ID).Scan(&exists); err != nil {
				return err
			}
			if exists {
				return ErrRemoteSyncRunning
			}
			return fmt.Errorf("remote %s not found", r.ID)
		}
	}
	return tx.Commit(ctx)
}

func (p *PG) DeleteRemote(id string) error {
	tag, err := p.pool.Exec(context.Background(), `DELETE FROM remotes WHERE id=$1 AND `+remoteSyncUnlocked, id)
	if err == nil && tag.RowsAffected() == 0 {
		return p.remoteMutationError(id)
	}
	return err
}

func (p *PG) remoteMutationError(id string) error {
	if _, ok := p.GetRemote(id); ok {
		return ErrRemoteSyncRunning
	}
	return fmt.Errorf("remote %s not found", id)
}

// The operation ID fences late completions from an earlier save. Updating only
// sync avoids rewriting credentials or configuration from a stale snapshot.
func (p *PG) UpdateRemoteSync(id string, status *model.RemoteSync) (bool, error) {
	payload, err := json.Marshal(status)
	if err != nil {
		return false, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	tag, err := p.pool.Exec(ctx, `UPDATE remotes SET sync=$3::jsonb WHERE id=$1 AND sync->>'id'=$2 AND sync->>'status'='running' AND (sync->>'deadline')::timestamptz > NOW()`, id, status.ID, string(payload))
	return tag.RowsAffected() == 1, err
}

func (m *Memory) UpdateRemoteSync(id string, status *model.RemoteSync) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	r, ok := m.remotes[id]
	if !ok || !r.Sync.Running(time.Now()) || r.Sync.ID != status.ID {
		return false, nil
	}
	r.Sync = util.MustDeepCopy(status)
	return true, nil
}

func scanRemote(row pgx.Row) (*model.Remote, error) {
	r := &model.Remote{Params: map[string]string{}}
	var paramsStr, mountsStr, usersStr string
	var syncJSON []byte
	err := row.Scan(&r.ID, &r.Name, &r.Type, &paramsStr, &mountsStr, &usersStr, &r.CreatedAt, &r.UpdatedAt, &syncJSON)
	if err != nil {
		return nil, err
	}
	_ = json.Unmarshal([]byte(paramsStr), &r.Params)
	_ = json.Unmarshal([]byte(mountsStr), &r.MountPoints)
	_ = json.Unmarshal([]byte(usersStr), &r.AllowedUsers)
	if len(syncJSON) > 0 {
		_ = json.Unmarshal(syncJSON, &r.Sync)
	}
	return r, nil
}
