package api

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"

	agentv1 "github.com/microyahoo/dataflux/gen/dataflux/agent/v1"
	"github.com/microyahoo/dataflux/internal/errtext"
	"github.com/microyahoo/dataflux/internal/store"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// AgentLogQuerier is intentionally separate from AgentCommandExecutor. A log
// read is transient and must not be persisted as a normal Agent command.
type AgentLogQuerier interface {
	QueryAttemptLogs(context.Context, string, *agentv1.QueryRcloneLogs) (*agentv1.LogQueryResult, error)
}

type shardLogAttemptView struct {
	AttemptID     string    `json:"attempt_id"`
	AttemptNumber int       `json:"attempt_number"`
	WorkerID      string    `json:"worker_id"`
	Status        string    `json:"status"`
	Stage         string    `json:"stage,omitempty"`
	CreatedAt     time.Time `json:"created_at"`
	UpdatedAt     time.Time `json:"updated_at"`
}

type shardLogItemView struct {
	OccurredAt time.Time `json:"occurred_at"`
	Level      string    `json:"level"`
	Stage      string    `json:"stage,omitempty"`
	Message    string    `json:"message"`
}

type shardLogsResponse struct {
	Attempts   []shardLogAttemptView `json:"attempts"`
	AttemptID  string                `json:"attempt_id"`
	Items      []shardLogItemView    `json:"items"`
	NextCursor string                `json:"next_cursor,omitempty"`
	HasMore    bool                  `json:"has_more"`
	Truncated  bool                  `json:"truncated"`
	Expired    bool                  `json:"expired"`
	State      string                `json:"state,omitempty"`
}

func (s *Server) handleShardLogs(w http.ResponseWriter, r *http.Request) {
	shard, ok := s.getShard(r.Context(), r.PathValue("id"))
	if !ok {
		writeError(w, http.StatusNotFound, fmt.Errorf("shard not found"))
		return
	}
	if _, _, _, ok := s.loadTaskForRead(w, r, shard.TaskID); !ok {
		return
	}
	attempts, err := s.shardLogAttempts(r.Context(), shard.ID, shard.AttemptID, shard.WorkerID, string(shard.Status), shard.CreatedAt, shard.UpdatedAt)
	if err != nil {
		writeError(w, http.StatusInternalServerError, err)
		return
	}
	selected := strings.TrimSpace(r.URL.Query().Get("attempt_id"))
	if selected == "" && len(attempts) > 0 {
		selected = attempts[0].AttemptID
	}
	if selected == "" {
		writeJSON(w, http.StatusOK, shardLogsResponse{Attempts: attempts, Items: []shardLogItemView{}, State: "not_started"})
		return
	}
	selectedAttempt, found := findShardLogAttempt(attempts, selected)
	if !found {
		writeError(w, http.StatusNotFound, fmt.Errorf("attempt not found for shard"))
		return
	}
	response := shardLogsResponse{Attempts: attempts, AttemptID: selected, Items: []shardLogItemView{}}
	if s.AgentLogQueries == nil {
		response.State = "agent_unsupported"
		writeJSON(w, http.StatusOK, response)
		return
	}
	limit := 100
	if raw := strings.TrimSpace(r.URL.Query().Get("limit")); raw != "" {
		if parsed, parseErr := strconv.Atoi(raw); parseErr == nil && parsed > 0 {
			limit = parsed
		}
	}
	if limit > 200 {
		limit = 200
	}
	ctx, cancel := context.WithTimeout(r.Context(), 4*time.Second)
	defer cancel()
	result, queryErr := s.AgentLogQueries.QueryAttemptLogs(ctx, selectedAttempt.WorkerID, &agentv1.QueryRcloneLogs{
		AttemptId: selected, Cursor: strings.TrimSpace(r.URL.Query().Get("cursor")), PageLines: uint32(limit), PageBytes: 64 << 10,
	})
	if queryErr != nil {
		response.State = logQueryState(queryErr)
		writeJSON(w, http.StatusOK, response)
		return
	}
	if result.GetError() != "" {
		response.State = "agent_error"
		writeJSON(w, http.StatusOK, response)
		return
	}
	response.NextCursor, response.HasMore, response.Truncated, response.Expired = result.GetNextCursor(), result.GetHasMore(), result.GetTruncated(), result.GetExpired()
	if response.Expired {
		response.State = "expired"
	}
	for _, item := range result.GetItems() {
		occurredAt := time.Time{}
		if ts := item.GetOccurredAt(); ts != nil && ts.IsValid() {
			occurredAt = ts.AsTime()
		}
		response.Items = append(response.Items, shardLogItemView{OccurredAt: occurredAt, Level: item.GetLevel(), Stage: item.GetStage(), Message: errtext.Redact(item.GetMessage())})
	}
	writeJSON(w, http.StatusOK, response)
}

func (s *Server) shardLogAttempts(ctx context.Context, shardID, currentAttemptID, workerID, shardStatus string, createdAt, updatedAt time.Time) ([]shardLogAttemptView, error) {
	if s.AttemptHistory == nil {
		if currentAttemptID == "" {
			return []shardLogAttemptView{}, nil
		}
		return []shardLogAttemptView{{AttemptID: currentAttemptID, WorkerID: workerID, Status: shardStatus, CreatedAt: createdAt, UpdatedAt: updatedAt}}, nil
	}
	items, err := s.AttemptHistory.ListShardAttempts(ctx, shardID)
	if err != nil {
		return nil, fmt.Errorf("list shard attempts: %w", err)
	}
	result := make([]shardLogAttemptView, 0, len(items))
	for _, item := range items {
		result = append(result, shardLogAttemptView{AttemptID: item.AttemptID, AttemptNumber: item.AttemptNumber, WorkerID: item.WorkerID, Status: item.Status, Stage: item.Stage, CreatedAt: item.CreatedAt, UpdatedAt: item.UpdatedAt})
	}
	return result, nil
}

func findShardLogAttempt(attempts []shardLogAttemptView, id string) (shardLogAttemptView, bool) {
	for _, attempt := range attempts {
		if attempt.AttemptID == id {
			return attempt, true
		}
	}
	return shardLogAttemptView{}, false
}

func logQueryState(err error) string {
	if errors.Is(err, context.DeadlineExceeded) {
		return "timeout"
	}
	switch status.Code(err) {
	case codes.ResourceExhausted:
		return "rate_limited"
	case codes.FailedPrecondition:
		return "agent_unsupported"
	case codes.Unavailable:
		return "worker_offline"
	default:
		return "retryable_error"
	}
}

var _ store.ShardAttemptHistoryStore = (*store.PG)(nil)
