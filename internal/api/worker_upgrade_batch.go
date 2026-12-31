package api

import (
	"context"
	"errors"
	"net/http"

	"github.com/danielgtaylor/huma/v2"
	"github.com/google/uuid"

	"github.com/microyahoo/dataflux/internal/agentcontract"
	"github.com/microyahoo/dataflux/internal/store"
)

type upgradeBatchInput struct {
	Body struct {
		BatchID       string                      `json:"batch_id" format:"uuid" doc:"Client request ID. Reuse it when retrying the same selection."`
		MaxConcurrent int                         `json:"max_concurrent" minimum:"1" maximum:"10" doc:"Maximum simultaneous Agent upgrades in this batch."`
		Targets       []store.WorkerUpgradeTarget `json:"targets" minItems:"1" maxItems:"100" doc:"Selected Workers with the exact release shown for each."`
	}
}

type upgradeBatchPath struct {
	ID string `path:"id" format:"uuid"`
}

type upgradeBatchResponse struct {
	Body *store.WorkerUpgradeBatch
}

type upgradeBatchStore interface {
	ReleaseWorkerUpgradeSlot(context.Context, string, string) (*store.WorkerUpgradeBatch, error)
	WithdrawWaitingWorkerUpgrades(context.Context, string) (*store.WorkerUpgradeBatch, error)
	CreateWorkerUpgradeBatch(context.Context, string, int, []store.WorkerUpgradeTarget) (*store.WorkerUpgradeBatch, error)
	WorkerUpgradeBatch(context.Context, string) (*store.WorkerUpgradeBatch, error)
}

func (s *Server) adminUpgradeBatches(ctx context.Context) (upgradeBatchStore, error) {
	u, err := userFromCtx(ctx)
	if err != nil {
		return nil, err
	}
	if !u.IsAdmin {
		return nil, huma.Error403Forbidden("admin only")
	}
	db, ok := s.Store.(upgradeBatchStore)
	if !ok {
		return nil, huma.Error503ServiceUnavailable("工作节点升级批次不可用")
	}
	return db, nil
}

func (s *Server) registerWorkerUpgradeBatches(api huma.API) {
	huma.Register(api, huma.Operation{OperationID: "upgradeWorkerAgents", Method: http.MethodPost, Path: "/api/workers/upgrade", DefaultStatus: http.StatusAccepted, Tags: []string{"workers"}, Description: "Administrator only. Pins each selected installation and release. Reuse the batch ID to replay the same submission.", Summary: "Queue a bounded batch of Agent-only upgrades"}, s.createUpgradeBatch)
	huma.Register(api, huma.Operation{OperationID: "getWorkerUpgradeBatch", Method: http.MethodGet, Path: "/api/worker-upgrade-batches/{id}", Tags: []string{"workers"}, Description: "Administrator only. Reports each target against its original command, including after a later single-worker retry.", Summary: "Read outcomes for the original batch selection"}, s.getUpgradeBatch)
	huma.Register(api, huma.Operation{OperationID: "withdrawWaitingWorkerUpgrades", Method: http.MethodPost, Path: "/api/worker-upgrade-batches/{id}/withdraw", Tags: []string{"workers"}, Description: "Administrator only. Releases waiting targets and preserves commands that have already received a slot.", Summary: "Withdraw only batch members still waiting for a slot"}, s.withdrawUpgradeBatch)
	huma.Register(api, huma.Operation{
		OperationID: "releaseWorkerUpgradeSlot", Method: http.MethodPost, Path: "/api/worker-upgrade-batches/{id}/release-slot",
		Tags: []string{"workers"}, Summary: "Release an overdue upgrade's batch slot",
		Description: "Administrator only. Allows the next Worker to proceed while preserving the original command and any late result.",
	}, s.releaseWorkerUpgradeSlot)
}

func (s *Server) createUpgradeBatch(ctx context.Context, in *upgradeBatchInput) (*upgradeBatchResponse, error) {
	db, err := s.adminUpgradeBatches(ctx)
	if err != nil {
		return nil, err
	}
	req := in.Body
	id, err := uuid.Parse(req.BatchID)
	if err != nil {
		return nil, badRequest("invalid batch ID")
	}
	seen := make(map[string]bool, len(req.Targets))
	for _, t := range req.Targets {
		if seen[t.WorkerID] || agentcontract.ReleaseTag(t.TargetVersion) == "" {
			return nil, badRequest("duplicate Worker or invalid release identifier")
		}
		seen[t.WorkerID] = true
	}
	b, err := db.CreateWorkerUpgradeBatch(ctx, id.String(), req.MaxConcurrent, req.Targets)
	if errors.Is(err, store.ErrUpgradeConflict) {
		return nil, huma.Error409Conflict(err.Error())
	}
	if err != nil {
		return nil, &apiError{status: http.StatusServiceUnavailable, Message: "could not queue 工作节点升级 batch", cause: err}
	}
	return &upgradeBatchResponse{Body: b}, nil
}

func (s *Server) getUpgradeBatch(ctx context.Context, in *upgradeBatchPath) (*upgradeBatchResponse, error) {
	return s.readOrWithdrawUpgradeBatch(ctx, in, false)
}
func (s *Server) withdrawUpgradeBatch(ctx context.Context, in *upgradeBatchPath) (*upgradeBatchResponse, error) {
	return s.readOrWithdrawUpgradeBatch(ctx, in, true)
}
func (s *Server) readOrWithdrawUpgradeBatch(ctx context.Context, in *upgradeBatchPath, withdraw bool) (*upgradeBatchResponse, error) {
	db, err := s.adminUpgradeBatches(ctx)
	if err != nil {
		return nil, err
	}
	id, err := uuid.Parse(in.ID)
	if err != nil {
		return nil, badRequest("invalid batch ID")
	}
	read := db.WorkerUpgradeBatch
	if withdraw {
		read = db.WithdrawWaitingWorkerUpgrades
	}
	b, err := read(ctx, id.String())
	if err != nil {
		return nil, &apiError{status: http.StatusServiceUnavailable, Message: "could not read 工作节点升级 batch", cause: err}
	}
	if b == nil {
		return nil, huma.Error404NotFound("工作节点升级批次不存在")
	}
	return &upgradeBatchResponse{Body: b}, nil
}

type releaseUpgradeSlotInput struct {
	ID   string `path:"id" format:"uuid"`
	Body struct {
		CommandID string `json:"command_id" format:"uuid" doc:"Original overdue Agent upgrade command."`
	}
}

func (s *Server) releaseWorkerUpgradeSlot(ctx context.Context, in *releaseUpgradeSlotInput) (*upgradeBatchResponse, error) {
	db, err := s.adminUpgradeBatches(ctx)
	if err != nil {
		return nil, err
	}
	b, err := db.ReleaseWorkerUpgradeSlot(ctx, in.ID, in.Body.CommandID)
	if errors.Is(err, store.ErrUpgradeConflict) {
		return nil, huma.Error409Conflict(err.Error())
	}
	if err != nil {
		return nil, &apiError{status: http.StatusServiceUnavailable, Message: "could not release 工作节点升级 slot", cause: err}
	}
	return &upgradeBatchResponse{Body: b}, nil
}
