package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"reflect"
	"strconv"

	"github.com/danielgtaylor/huma/v2"

	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/observability"
	"github.com/microyahoo/dataflux/internal/store"
)

type rcdAssignmentResolutionRequest struct {
	TaskID            string            `json:"task_id" doc:"Task owning the shard."`
	AttemptID         string            `json:"attempt_id" doc:"Original attempt being verified."`
	AssignmentVersion uint64            `json:"assignment_version" doc:"Assignment version returned by the shard."`
	SchedulerEpoch    uint64            `json:"scheduler_epoch" doc:"Scheduler epoch of the original assignment."`
	Disposition       model.ShardStatus `json:"disposition" enum:"succeeded,failed,canceled" doc:"Verified shard outcome. Cancellation is restricted to stopped, stopping or reverted tasks."`
	Evidence          string            `json:"evidence" doc:"Audit evidence of source and destination verification, up to 4096 UTF-8 bytes after JSON decoding."`
	VerifiedFiles     *int64            `json:"verified_files,omitempty" minimum:"0" doc:"Required only for succeeded, including zero."`
	VerifiedBytes     *int64            `json:"verified_bytes,omitempty" minimum:"0" doc:"Required only for succeeded, including zero."`
	ExecutionFence    string            `json:"execution_fence" doc:"Record how original writes ended and late submission was fenced, up to 4096 UTF-8 bytes after JSON decoding."`
	StateStoreLost    bool              `json:"state_store_lost,omitempty" doc:"Set only after confirming permanent loss of the original disconnected SQLite ledger."`
}

func (s *Server) handleResolveRCDAssignment(w http.ResponseWriter, r *http.Request) {
	user, ok := requireAdmin(w, r)
	if !ok {
		return
	}
	var body rcdAssignmentResolutionRequest
	decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, 64<<10))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&body); err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	if err := decoder.Decode(new(any)); err != io.EOF {
		writeError(w, http.StatusBadRequest, fmt.Errorf("expected a single assignment resolution object"))
		return
	}
	verifier, ok := s.Store.(interface {
		ResolveRCDAssignment(context.Context, store.ResolveRCDAssignmentParams) (store.AcceptDurableEventResult, error)
	})
	if !ok {
		writeError(w, http.StatusServiceUnavailable, fmt.Errorf("rcd assignment resolution requires PostgreSQL"))
		return
	}
	result, err := verifier.ResolveRCDAssignment(r.Context(), store.ResolveRCDAssignmentParams{
		TaskID: body.TaskID, ShardID: r.PathValue("id"), AttemptID: body.AttemptID, Operator: user.OwnershipID(),
		AssignmentVersion: body.AssignmentVersion, SchedulerEpoch: body.SchedulerEpoch, Disposition: body.Disposition, Evidence: body.Evidence,
		ExecutionFence: body.ExecutionFence, StateStoreLost: body.StateStoreLost, VerifiedFiles: body.VerifiedFiles, VerifiedBytes: body.VerifiedBytes,
	})
	switch {
	case errors.Is(err, store.ErrInvalidRCDAssignmentResolution):
		writeError(w, http.StatusBadRequest, err)
	case errors.Is(err, store.ErrTaskNotFound):
		writeError(w, http.StatusNotFound, err)
	case errors.Is(err, store.ErrRCDAssignmentResolutionConflict):
		writeError(w, http.StatusConflict, err)
	case err != nil:
		observability.RecordResponseError(w, err)
		writeJSON(w, http.StatusInternalServerError, apiError{Message: "Could not record rcd assignment resolution"})
	default:
		if s.Scheduler != nil {
			s.Scheduler.HandleAgentAttemptUpdate(result)
			s.Scheduler.RequestDispatch()
		}
		w.WriteHeader(http.StatusNoContent)
	}
}

func documentRCDResolutionOperations(api huma.API) {
	schemas := api.OpenAPI().Components.Schemas
	responses := map[string]*huma.Response{"204": {Description: "Resolution recorded and original Worker capacity released"}}
	for _, status := range []int{400, 401, 403, 404, 409, 500, 503} {
		responses[strconv.Itoa(status)] = &huma.Response{Description: http.StatusText(status), Content: map[string]*huma.MediaType{"application/json": {Schema: schemas.Schema(reflect.TypeFor[apiError](), true, "")}}}
	}
	api.OpenAPI().AddOperation(&huma.Operation{
		OperationID: "resolveRCDAssignment", Method: http.MethodPost, Path: "/api/shards/{id}/resolve-rcd-assignment", Summary: "Resolve a lost rcd result", Tags: []string{"shards"},
		Description: "Administrator only. Requires an unknown shard with rcd_resolution_eligible. Maximum JSON request body is 64 KiB. Submit the original assignment identity and audit evidence. A successful transfer requires verified file and byte totals. Stopping tasks require canceled. On 409 reload the assignment and verify again. This operation does not stop rcd.",
		Security:    []map[string][]string{{"cookieAuth": {}}, {"bearerAuth": {}}},
		Parameters:  []*huma.Param{{Name: "id", In: "path", Required: true, Schema: &huma.Schema{Type: "string"}}},
		RequestBody: &huma.RequestBody{Required: true, Content: map[string]*huma.MediaType{"application/json": {Schema: schemas.Schema(reflect.TypeFor[rcdAssignmentResolutionRequest](), true, "")}}},
		Responses:   responses,
	})
}
