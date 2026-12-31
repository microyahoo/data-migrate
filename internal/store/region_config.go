package store

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
)

// GetRegionManifestDir returns the region's configured shared manifest
// directory, or "" when the region has no row. Query errors are returned so a
// database outage is never mistaken for "unconfigured" (which would silently
// send parts to worker_dir).
func (p *PG) GetRegionManifestDir(code string) (string, error) {
	var dir string
	err := p.pool.QueryRow(context.Background(),
		`SELECT manifest_dir FROM region_configs WHERE region_code=$1`, code).Scan(&dir)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	return dir, nil
}

func (p *PG) SetRegionManifestDir(code, dir string) error {
	_, err := p.pool.Exec(context.Background(), `
		INSERT INTO region_configs (region_code, manifest_dir, updated_at)
		VALUES ($1,$2,$3)
		ON CONFLICT (region_code) DO UPDATE SET
		  manifest_dir=EXCLUDED.manifest_dir, updated_at=EXCLUDED.updated_at`,
		code, dir, time.Now().UTC())
	return err
}

func (p *PG) ListRegionManifestDirs() (map[string]string, error) {
	rows, err := p.pool.Query(context.Background(), `SELECT region_code, manifest_dir FROM region_configs`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make(map[string]string)
	for rows.Next() {
		var code, dir string
		if err := rows.Scan(&code, &dir); err != nil {
			return nil, err
		}
		out[code] = dir
	}
	return out, rows.Err()
}

func (m *Memory) GetRegionManifestDir(code string) (string, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.regionManifestDir[code], nil
}

func (m *Memory) SetRegionManifestDir(code, dir string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.regionManifestDir[code] = dir
	return nil
}

func (m *Memory) ListRegionManifestDirs() (map[string]string, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make(map[string]string, len(m.regionManifestDir))
	for code, dir := range m.regionManifestDir {
		out[code] = dir
	}
	return out, nil
}
