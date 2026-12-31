package api

import (
	"context"
	"errors"
	"net/http"

	"github.com/danielgtaylor/huma/v2"
	"github.com/microyahoo/dataflux/internal/agentcontract"
	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/store"
)

type workerUpgradePath struct {
	ID string `path:"id"`
}
type workerUpgradeInput struct {
	ID   string `path:"id"`
	Body struct {
		IncludeRclone bool   `json:"include_rclone,omitempty" doc:"Also replace the bundled rclone on an operator-disabled Worker. Running shards fail and can be retried manually."`
		TargetVersion string `json:"target_version" minLength:"1" maxLength:"128" doc:"Exact latest release identifier displayed for this Worker."`
	}
}
type workerUpgradeResponse struct {
	Body struct {
		Upgrade *store.WorkerUpgrade `json:"upgrade" doc:"Latest Agent upgrade request, null if none exists."`
	}
}

func (s *Server) registerWorkerUpgrade(api huma.API) {
	const path = "/api/workers/{id}/upgrade"
	huma.Register(api, huma.Operation{
		OperationID: "upgradeWorkerAgent", Method: http.MethodPost, Path: path, DefaultStatus: http.StatusAccepted,
		Summary: "Queue an Agent upgrade for one Worker", Tags: []string{"workers"},
		Description: "Administrator only. Pins the Worker's advertised release and keeps rclone running by default. Administrators can include rclone after disabling Worker scheduling. Repeated requests reuse the active command.",
	}, s.queueWorkerUpgrade)
	huma.Register(api, huma.Operation{
		OperationID: "getWorkerUpgrade", Method: http.MethodGet, Path: path, Tags: []string{"workers"},
		Summary:     "Read the most recent Agent upgrade",
		Description: "Administrator only. Returns null when the Worker has no upgrade history.",
	}, s.getWorkerUpgrade)
}

func (s *Server) upgradeWorker(ctx context.Context, id string) (*model.Worker, error) {
	user, err := userFromCtx(ctx)
	if err != nil {
		return nil, err
	}
	if !user.IsAdmin {
		return nil, huma.Error403Forbidden("admin only")
	}
	w, ok := s.Store.GetWorker(id)
	if !ok {
		return nil, huma.Error404NotFound("工作节点不存在")
	}
	return w, nil
}

func (s *Server) queueWorkerUpgrade(ctx context.Context, in *workerUpgradeInput) (*workerUpgradeResponse, error) {
	w, err := s.upgradeWorker(ctx, in.ID)
	if err != nil {
		return nil, err
	}
	target := in.Body.TargetVersion
	if agentcontract.ReleaseTag(target) == "" {
		return nil, badRequest("invalid release identifier")
	}
	if w.ConnectionState != "connected" || w.StateStoreID == "" || w.NodeUID == "" || w.AgentVersion == "" || !workerHasCapability(w, agentcontract.AgentUpgradeCapability) || w.AvailableAgentVersion != target {
		return nil, huma.Error409Conflict("工作节点已离线、不支持远程升级或声明版本已变化")
	}
	if in.Body.IncludeRclone && (!workerHasCapability(w, agentcontract.RcloneUpgradeCapability) || !w.SchedulingDisabled || w.SchedulingReason != "operator_disabled") {
		return nil, huma.Error409Conflict("remote rclone upgrade requires a capable Worker with scheduling disabled by an administrator")
	}
	gateway, ok := s.AgentCommands.(interface {
		QueueWorkerUpgrade(context.Context, *model.Worker, string, bool) (string, error)
	})
	if !ok {
		return nil, huma.Error503ServiceUnavailable("Agent upgrade gateway unavailable")
	}
	id, err := gateway.QueueWorkerUpgrade(ctx, w, target, in.Body.IncludeRclone)
	if errors.Is(err, store.ErrUpgradeConflict) {
		return nil, huma.Error409Conflict(err.Error())
	}
	if err != nil {
		return nil, &apiError{status: http.StatusServiceUnavailable, Message: "could not queue 工作节点升级", cause: err}
	}
	if id != "" {
		return s.readWorkerUpgrade(ctx, w.ID, id)
	}
	response := &workerUpgradeResponse{}
	response.Body.Upgrade = &store.WorkerUpgrade{TargetVersion: target, Status: "current"}
	return response, nil
}

func (s *Server) getWorkerUpgrade(ctx context.Context, in *workerUpgradePath) (*workerUpgradeResponse, error) {
	if _, err := s.upgradeWorker(ctx, in.ID); err != nil {
		return nil, err
	}
	return s.readWorkerUpgrade(ctx, in.ID, "")
}

func (s *Server) readWorkerUpgrade(ctx context.Context, workerID, commandID string) (*workerUpgradeResponse, error) {
	reader, ok := s.Store.(interface {
		WorkerUpgrade(context.Context, string, string) (*store.WorkerUpgrade, error)
	})
	if !ok {
		return nil, huma.Error503ServiceUnavailable("Agent upgrade history unavailable")
	}
	row, err := reader.WorkerUpgrade(ctx, workerID, commandID)
	if err != nil {
		return nil, &apiError{status: http.StatusInternalServerError, Message: "could not read 工作节点升级", cause: err}
	}
	if row == nil && commandID != "" {
		return nil, huma.Error500InternalServerError("queued 工作节点升级 record missing")
	}
	response := &workerUpgradeResponse{}
	response.Body.Upgrade = row
	return response, nil
}
