package api

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/microyahoo/dataflux/internal/auth"
	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/scheduler"
	"github.com/microyahoo/dataflux/internal/store"
)

func TestEventAuthorizationProbeDoesNotOpenStream(t *testing.T) {
	server := &Server{}
	req := httptest.NewRequest(http.MethodGet, "/api/events?probe=1", nil)
	req = req.WithContext(auth.WithUser(req.Context(), &auth.User{Username: "alice"}))
	recorder := httptest.NewRecorder()

	server.handleEvents(recorder, req)

	if recorder.Code != http.StatusNoContent {
		t.Fatalf("status = %d, want %d", recorder.Code, http.StatusNoContent)
	}
}

type eventStreamRecorder struct {
	*httptest.ResponseRecorder
	onFlush func()
}

func (r *eventStreamRecorder) Flush() {
	r.ResponseRecorder.Flush()
	r.onFlush()
}

func TestSSESubscriptionGauge(t *testing.T) {
	st := store.NewMemory()
	server := NewServer(st, scheduler.New(st), nil, nil, nil)
	check := func(want float64) {
		t.Helper()
		requireMetricGauge(t, scrapeMetrics(t, server), "dataflux_sse_subscriptions", map[string]string{}, want)
	}
	check(0)
	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/events", server.handleEvents)
	handler := server.InstrumentHTTP(mux, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// A stream request is already in flight before the user check.
		check(0)
		mux.ServeHTTP(w, r)
	}))
	denied := httptest.NewRecorder()
	handler.ServeHTTP(denied, httptest.NewRequest(http.MethodGet, "/api/events", nil))
	if denied.Code != http.StatusUnauthorized {
		t.Fatalf("unauthenticated status = %d", denied.Code)
	}
	check(0)

	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	ctx = auth.WithUser(ctx, &auth.User{Username: "viewer"})
	stream := &eventStreamRecorder{httptest.NewRecorder(), func() {
		check(1)
		cancel()
	}}
	handler.ServeHTTP(stream, httptest.NewRequestWithContext(ctx, http.MethodGet, "/api/events", nil))
	if !stream.Flushed {
		t.Fatal("SSE connection was not established")
	}
	check(0)
}

func TestEventVisibilityFailsClosed(t *testing.T) {
	st := store.NewMemory()
	if err := st.CreateTask(&model.Task{ID: "owned", Owner: "iam:user-1"}); err != nil {
		t.Fatal(err)
	}
	if err := st.CreateTask(&model.Task{ID: "other", Owner: "iam:user-2"}); err != nil {
		t.Fatal(err)
	}
	if err := st.CreateTask(&model.Task{ID: "public", Owner: "iam:user-3", IsPublic: true}); err != nil {
		t.Fatal(err)
	}
	server := &Server{Store: st}
	user := &auth.User{Provider: "iam", Subject: "user-1", Username: "alice"}
	event := func(eventType string, payload any) []byte {
		data, err := json.Marshal(map[string]any{"type": eventType, "payload": payload})
		if err != nil {
			t.Fatal(err)
		}
		return data
	}

	tests := []struct {
		name    string
		raw     []byte
		visible bool
	}{
		{name: "owned task", raw: event("task_updated", map[string]string{"id": "owned"}), visible: true},
		{name: "other task", raw: event("task_updated", map[string]string{"id": "other"})},
		{name: "public task", raw: event("task_updated", map[string]string{"id": "public"}), visible: true},
		{name: "owned progress", raw: event("task_progress", map[string]string{"task_id": "owned"}), visible: true},
		{name: "other progress", raw: event("task_progress", map[string]string{"task_id": "other"})},
		{name: "worker", raw: event("worker_updated", map[string]string{"id": "worker-1"})},
		{name: "worker deleted", raw: event("worker_deleted", map[string]string{"id": "worker-1"})},
		{name: "unknown", raw: event("future_sensitive_event", map[string]string{"secret": "value"})},
		{name: "malformed", raw: []byte("not-json")},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if got := server.eventVisibleTo(test.raw, user); got != test.visible {
				t.Fatalf("eventVisibleTo() = %v, want %v", got, test.visible)
			}
		})
	}
}

func TestPublicProgressIsLightweightAndRevokedEventsAreHidden(t *testing.T) {
	st := store.NewMemory()
	if err := st.CreateTask(&model.Task{ID: "public", Owner: "iam:owner", IsPublic: true}); err != nil {
		t.Fatal(err)
	}
	server := &Server{Store: st}
	visitor := &auth.User{Provider: "iam", Subject: "visitor", Username: "visitor"}
	raw, _ := json.Marshal(map[string]any{"type": "task_progress", "payload": map[string]any{
		"task_id": "public", "transferred": 42, "pct": 50, "share_token": "never-disclose", "owner": "iam:owner",
	}})
	filtered := server.eventForUser(raw, visitor)
	var event struct {
		Type string         `json:"type"`
		Data map[string]any `json:"payload"`
	}
	if err := json.Unmarshal(filtered, &event); err != nil {
		t.Fatal(err)
	}
	if event.Type != "task_progress" || event.Data["task_id"] != "public" || event.Data["transferred"] != float64(42) || event.Data["pct"] != float64(50) {
		t.Fatalf("public event was not a lightweight progress update: %s", filtered)
	}
	if event.Data["share_token"] != nil || event.Data["owner"] != nil {
		t.Fatalf("public progress leaked non-progress fields: %s", filtered)
	}
	if err := st.SetTaskPublic("public", false); err != nil {
		t.Fatal(err)
	}
	if server.eventVisibleTo(raw, visitor) {
		t.Fatal("revoked public progress event remained visible")
	}
}

func TestUnpublishEventDoesNotDiscloseTaskID(t *testing.T) {
	server := &Server{Store: store.NewMemory()}
	visitor := &auth.User{Provider: "iam", Subject: "visitor", Username: "visitor"}
	raw, _ := json.Marshal(map[string]any{"type": "task_visibility_changed", "payload": map[string]any{"id": "private-again", "is_public": false}})
	filtered := server.eventForUser(raw, visitor)
	if filtered == nil || strings.Contains(string(filtered), "private-again") {
		t.Fatalf("unpublish event leaked task ID: %s", filtered)
	}
}

func TestDeletedTaskEventIsVisibleOnlyToOwnerOrPublicReaders(t *testing.T) {
	server := &Server{Store: store.NewMemory()}
	event, _ := json.Marshal(map[string]any{
		"type":    "task_deleted",
		"payload": map[string]any{"id": "deleted", "owner": "iam:owner", "is_public": false},
	})
	owner := &auth.User{Provider: "iam", Subject: "owner"}
	visitor := &auth.User{Provider: "iam", Subject: "visitor"}
	if !server.eventVisibleTo(event, owner) {
		t.Fatal("owner did not receive deleted task event")
	}
	if server.eventVisibleTo(event, visitor) {
		t.Fatal("private deleted task event leaked to visitor")
	}
	publicEvent, _ := json.Marshal(map[string]any{
		"type":    "task_deleted",
		"payload": map[string]any{"id": "deleted", "owner": "iam:owner", "is_public": true},
	})
	filtered := server.eventForUser(publicEvent, visitor)
	if filtered == nil || !strings.Contains(string(filtered), "deleted") || strings.Contains(string(filtered), "iam:owner") {
		t.Fatalf("public deleted event was not safely filtered: %s", filtered)
	}
}

func TestOwnerReceivesDeletedTaskIDWhenUnpublishing(t *testing.T) {
	server := &Server{Store: store.NewMemory()}
	raw, _ := json.Marshal(map[string]any{"type": "task_visibility_changed", "payload": map[string]any{
		"id": "private-again", "owner": "iam:owner", "is_public": false,
	}})
	owner := &auth.User{Provider: "iam", Subject: "owner"}
	filtered := server.eventForUser(raw, owner)
	if filtered == nil || !strings.Contains(string(filtered), "private-again") {
		t.Fatalf("owner did not receive task ID on unpublish: %s", filtered)
	}
}
