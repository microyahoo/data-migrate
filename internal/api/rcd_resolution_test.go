package api

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/microyahoo/dataflux/internal/auth"
	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/store"
)

type moveVerificationStore struct {
	*store.Memory
	params store.ResolveRCDAssignmentParams
	err    error
}

func (s *moveVerificationStore) ResolveRCDAssignment(_ context.Context, params store.ResolveRCDAssignmentParams) (store.AcceptDurableEventResult, error) {
	s.params = params
	return store.AcceptDurableEventResult{}, s.err
}

func TestResolveRCDAssignmentRoute(t *testing.T) {
	st := &moveVerificationStore{Memory: store.NewMemory()}
	router := newRetryTestServer(st).Routes()
	const route = "/api/shards/s/resolve-rcd-assignment"
	send := func(admin bool, body string) int {
		req := httptest.NewRequest(http.MethodPost, route, strings.NewReader(body))
		req = req.WithContext(auth.WithUser(req.Context(), &auth.User{Username: "operator", Provider: "iam", Subject: "uid", IsAdmin: admin}))
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)
		return rec.Code
	}
	const body = `{"task_id":"t","attempt_id":"a","assignment_version":2,"scheduler_epoch":7,"disposition":"failed","evidence":"compared files","execution_fence":"rcd exited"}`
	require.Equal(t, http.StatusForbidden, send(false, body))
	require.Equal(t, http.StatusBadRequest, send(true, body+"{}"))
	require.Empty(t, st.params.ShardID)
	require.Equal(t, http.StatusNoContent, send(true, body))
	require.Equal(t, store.ResolveRCDAssignmentParams{TaskID: "t", ShardID: "s", AttemptID: "a", Operator: "iam:uid",
		AssignmentVersion: 2, SchedulerEpoch: 7, Disposition: model.ShardStatusFailed, Evidence: "compared files", ExecutionFence: "rcd exited"}, st.params)
	const success = `{"task_id":"t","attempt_id":"a","assignment_version":2,"scheduler_epoch":7,
		"disposition":"succeeded","evidence":"compared files","execution_fence":"rcd exited","verified_files":0,"verified_bytes":0}`
	require.Equal(t, http.StatusForbidden, send(false, success))
	require.Equal(t, http.StatusNoContent, send(true, success))
	require.Equal(t, "rcd exited", st.params.ExecutionFence)
	require.NotNil(t, st.params.VerifiedBytes)
	require.NotNil(t, st.params.VerifiedFiles)
	// Each control byte can expand to six JSON bytes on the wire.
	evidence := strings.Repeat("\x01", 4096)
	longRequest := rcdAssignmentResolutionRequest{ExecutionFence: evidence,
		TaskID: "t", AttemptID: "a", AssignmentVersion: 2, SchedulerEpoch: 7, Disposition: model.ShardStatusFailed, Evidence: evidence}
	encoded, err := json.Marshal(longRequest)
	require.NoError(t, err)
	require.Greater(t, len(encoded), 16<<10)
	require.Equal(t, http.StatusNoContent, send(true, string(encoded)))
	require.Equal(t, evidence, st.params.ExecutionFence)
	require.Equal(t, http.StatusBadRequest, send(true, string(encoded)+strings.Repeat(" ", 64<<10)))
	st.err = store.ErrRCDAssignmentResolutionConflict
	require.Equal(t, http.StatusConflict, send(true, body))

	st.err = nil
	router = (&Server{Store: st}).Routes()
	require.Equal(t, http.StatusNoContent, send(true, body))

	st.err = errors.New("internal database diagnostic")
	req := httptest.NewRequest(http.MethodPost, route, strings.NewReader(success))
	req = req.WithContext(auth.WithUser(req.Context(), &auth.User{Username: "operator", IsAdmin: true}))
	response := httptest.NewRecorder()
	router.ServeHTTP(response, req)
	require.Equal(t, http.StatusInternalServerError, response.Code)
	require.JSONEq(t, `{"error":"Could not record rcd assignment resolution"}`, response.Body.String())
}
