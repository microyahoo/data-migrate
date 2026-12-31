package store

import (
	"context"

	"github.com/microyahoo/dataflux/internal/model"
)

func (p *PG) AppendAudit(a *model.AuditLog) error {
	_, err := p.pool.Exec(context.Background(), `
		INSERT INTO audit_logs (id, task_id, actor, action, detail, created_at)
		VALUES ($1,$2,$3,$4,$5,$6)`,
		a.ID, a.TaskID, a.Actor, a.Action, a.Detail, a.CreatedAt,
	)
	return err
}
