package store

import (
	"context"

	"github.com/jackc/pgx/v5"

	"github.com/microyahoo/dataflux/internal/model"
)

func (p *PG) CreateRegion(r *model.Region) error {
	_, err := p.pool.Exec(context.Background(), `
		INSERT INTO custom_regions (id, code, name, created_at, updated_at)
		VALUES ($1,$2,$3,$4,$5)`,
		r.ID, r.Code, r.Name, r.CreatedAt, r.UpdatedAt,
	)
	return err
}

func (p *PG) GetRegion(id string) (*model.Region, bool) {
	r, err := scanRegion(p.pool.QueryRow(context.Background(), `
		SELECT id, code, name, created_at, updated_at
		FROM custom_regions WHERE id=$1`, id))
	return r, err == nil
}

func (p *PG) GetRegionByCode(code string) (*model.Region, bool) {
	r, err := scanRegion(p.pool.QueryRow(context.Background(), `
		SELECT id, code, name, created_at, updated_at
		FROM custom_regions WHERE code=$1`, code))
	return r, err == nil
}

func (p *PG) ListRegions() []*model.Region {
	rows, err := p.pool.Query(context.Background(), `
		SELECT id, code, name, created_at, updated_at
		FROM custom_regions ORDER BY name ASC, code ASC`)
	if err != nil {
		return nil
	}
	defer rows.Close()
	out := make([]*model.Region, 0)
	for rows.Next() {
		if r, err := scanRegion(rows); err == nil {
			out = append(out, r)
		}
	}
	return out
}

func (p *PG) UpdateRegion(r *model.Region) error {
	_, err := p.pool.Exec(context.Background(), `
		UPDATE custom_regions SET name=$2, updated_at=$3 WHERE id=$1`,
		r.ID, r.Name, r.UpdatedAt,
	)
	return err
}

func (p *PG) DeleteRegion(id string) error {
	_, err := p.pool.Exec(context.Background(), `DELETE FROM custom_regions WHERE id=$1`, id)
	return err
}

func scanRegion(row pgx.Row) (*model.Region, error) {
	r := &model.Region{}
	err := row.Scan(&r.ID, &r.Code, &r.Name, &r.CreatedAt, &r.UpdatedAt)
	return r, err
}
