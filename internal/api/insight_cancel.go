package api

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"time"

	agentv1 "github.com/microyahoo/dataflux/gen/dataflux/agent/v1"
	"github.com/microyahoo/dataflux/internal/logging"
	"github.com/microyahoo/dataflux/internal/model"
	"go.uber.org/zap"
)

func (s *Server) handleCancelInsightManifest(w http.ResponseWriter, r *http.Request) {
	user, ok := requireUser(w, r)
	if !ok {
		return
	}
	s.insightManifestMu.Lock()
	task, err := s.lookupDiffManifestTask(r.Context(), r.PathValue("id"))
	if err != nil {
		s.insightManifestMu.Unlock()
		writeManifestReadError(w, err)
		return
	}
	if task == nil || task.ParentTaskID != "" {
		s.insightManifestMu.Unlock()
		writeError(w, http.StatusNotFound, fmt.Errorf("insight manifest task not found"))
		return
	}
	// Owner or admin, on top of the IAM Execute grant the route already requires.
	// IAM decides who may call cancel at all; this check decides WHICH task they may
	// cancel, so one user's manifest stays out of another's reach.
	allowed, aerr := s.canManageDiffManifest(r.Context(), user, task)
	if aerr != nil {
		s.insightManifestMu.Unlock()
		writeManifestReadError(w, aerr)
		return
	}
	if !allowed {
		s.insightManifestMu.Unlock()
		writeError(w, http.StatusNotFound, fmt.Errorf("insight manifest task not found"))
		return
	}
	switch task.Status {
	case model.DiffManifestCompleted, model.DiffManifestFailed, model.DiffManifestCanceled:
		s.insightManifestMu.Unlock()
		writeJSON(w, http.StatusOK, task)
		return
	}
	if s.AgentCommands == nil {
		s.insightManifestMu.Unlock()
		writeError(w, http.StatusServiceUnavailable, fmt.Errorf("Agent command gateway is not configured"))
		return
	}
	task.Status, task.UpdatedAt = model.DiffManifestCanceling, time.Now().UTC()
	if err := s.Store.UpdateDiffManifestTask(task); err != nil {
		s.insightManifestMu.Unlock()
		writeError(w, http.StatusInternalServerError, err)
		return
	}
	s.insightManifestMu.Unlock()
	var done <-chan struct{}
	if entry, exists := s.manifestImports.Load(task.ID); exists {
		operation := entry.(*manifestImportEntry)
		operation.cancel()
		done = operation.done
	}
	writeJSON(w, http.StatusAccepted, task)
	go s.finishInsightCancellation(context.WithoutCancel(r.Context()), task, done)
}

// handleDeleteInsightManifest permanently removes a diff/export insight task.
// Unlike ordinary tasks (the tasks table), these live in diff_manifest_tasks
// and are invisible to DELETE /api/tasks/{id}, so they need their own delete.
// A running task must be canceled first; only terminal tasks can be deleted.
func (s *Server) handleDeleteInsightManifest(w http.ResponseWriter, r *http.Request) {
	user, ok := requireUser(w, r)
	if !ok {
		return
	}
	s.insightManifestMu.Lock()
	task, err := s.lookupDiffManifestTask(r.Context(), r.PathValue("id"))
	if err != nil {
		s.insightManifestMu.Unlock()
		writeManifestReadError(w, err)
		return
	}
	if task == nil || task.ParentTaskID != "" {
		s.insightManifestMu.Unlock()
		writeError(w, http.StatusNotFound, fmt.Errorf("insight manifest task not found"))
		return
	}
	// Owner or admin, same reasoning as cancel: the route needs an IAM Delete grant,
	// and this check stops a permitted user from deleting someone else's task.
	allowed, aerr := s.canManageDiffManifest(r.Context(), user, task)
	if aerr != nil {
		s.insightManifestMu.Unlock()
		writeManifestReadError(w, aerr)
		return
	}
	if !allowed {
		s.insightManifestMu.Unlock()
		writeError(w, http.StatusNotFound, fmt.Errorf("insight manifest task not found"))
		return
	}
	switch task.Status {
	case model.DiffManifestCompleted, model.DiffManifestFailed, model.DiffManifestCanceled:
	default:
		s.insightManifestMu.Unlock()
		writeError(w, http.StatusConflict, fmt.Errorf("cancel the task before deleting it"))
		return
	}
	if err := s.Store.DeleteDiffManifestTask(task.ID); err != nil {
		s.insightManifestMu.Unlock()
		writeError(w, http.StatusInternalServerError, err)
		return
	}
	s.insightManifestMu.Unlock()
	if s.Hub != nil {
		s.Hub.Publish(EventTaskDeleted, map[string]any{"id": task.ID, "owner": task.Owner, "is_public": false})
	}
	// Drain any lingering import goroutine after the row is gone so a late
	// flush cannot recreate state for the deleted task.
	s.cancelAndWaitManifestImport(task.ID)
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) finishInsightCancellation(ctx context.Context, task *model.DiffManifestTask, done <-chan struct{}) {
	// Let the canceled Server pipeline stop persisting producers before
	// resolving the original ledgers. Agent tombstones fence late delivery.
	var failures []string
	if done != nil {
		timer := time.NewTimer(30 * time.Second)
		select {
		case <-done:
		case <-timer.C:
			failures = append(failures, "Server manifest pipeline has not stopped")
		}
		timer.Stop()
	}
	seen := map[string]bool{}
	for _, id := range []string{task.SourceWorkerID, task.DestinationWorkerID, task.ProcessorWorkerID} {
		if id == "" || seen[id] {
			continue
		}
		seen[id] = true
		commandCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		err := s.executeDiffCommand(commandCtx, id, "cancel_manifest_operation", &agentv1.Command{
			Scope:  agentv1.CommandScope_COMMAND_SCOPE_WORKER,
			Action: &agentv1.Command_CancelManifestOperation{CancelManifestOperation: &agentv1.CancelManifestOperation{JobId: task.ID, Reason: "canceled by user"}},
		}, nil)
		cancel()
		if err != nil {
			failures = append(failures, fmt.Sprintf("worker=%s: %v", id, err))
		}
	}
	s.insightManifestMu.Lock()
	defer s.insightManifestMu.Unlock()
	current, ok := s.Store.GetDiffManifestTask(task.ID)
	if !ok || current.Status != model.DiffManifestCanceling {
		return
	}
	now := time.Now().UTC()
	current.UpdatedAt = now
	if len(failures) > 0 {
		current.LastError = "cancellation awaiting Worker acknowledgement; retry cancel: " + strings.Join(failures, "; ")
	} else {
		current.Status, current.CompletedAt, current.LastError = model.DiffManifestCanceled, &now, "canceled by user"
		if current.SourceStatus != model.DiffManifestSideCompleted && current.SourceStatus != model.DiffManifestSideFailed {
			current.SourceStatus, current.SourceCompletedAt = model.DiffManifestSideCanceled, &now
		}
		if current.DestinationStatus != model.DiffManifestSideCompleted && current.DestinationStatus != model.DiffManifestSideFailed {
			current.DestinationStatus, current.DestinationCompletedAt = model.DiffManifestSideCanceled, &now
		}
	}
	if err := s.Store.UpdateDiffManifestTask(current); err != nil {
		logging.FromContextWithOf(ctx, s.log(), logging.LogContext{TaskID: task.ID}).Error("insight manifest: persist cancellation failed", logging.Err(err))
	}
	fields := []zap.Field{zap.String("state", string(current.Status))}
	if current.LastError != "" {
		fields = append(fields, zap.String("error", current.LastError))
	}
	logging.FromContextWithOf(ctx, s.log(), logging.LogContext{TaskID: task.ID}).Info("insight manifest: cancellation state", fields...)
}
