package rcloneclient

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"
)

func TestStartCopyFilePinsVerifiedConnection(t *testing.T) {
	for _, tc := range []struct {
		name, reportedGeneration string
		probeJobID               int64
		closeConnection          bool
		rejectSubmission         bool
		wantBoundary             bool
		wantStart                bool
	}{
		{name: "verified", reportedGeneration: "rcd", probeJobID: 41, wantBoundary: true, wantStart: true},
		{name: "wrong generation", reportedGeneration: "replacement", probeJobID: 41},
		{name: "missing job ID", reportedGeneration: "rcd"},
		{name: "connection replaced", reportedGeneration: "rcd", probeJobID: 41, closeConnection: true, wantBoundary: true},
		{name: "submission fenced", reportedGeneration: "rcd", probeJobID: 41, rejectSubmission: true, wantBoundary: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var starts atomic.Int32
			probeAddress := make(chan string, 1)
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/rc/noop":
					var req struct {
						Async bool `json:"_async"`
					}
					if err := json.NewDecoder(r.Body).Decode(&req); err != nil || !req.Async {
						t.Errorf("expected async rc/noop, got %+v, err=%v", req, err)
					}
					select {
					case probeAddress <- r.RemoteAddr:
					default:
						t.Error("copyfile probed more than once")
					}
					if tc.closeConnection {
						w.Header().Set("Connection", "close")
					}
					_ = json.NewEncoder(w).Encode(jobStart{ExecuteID: tc.reportedGeneration, JobID: tc.probeJobID})
				case "/operations/copyfile":
					starts.Add(1)
					select {
					case addr := <-probeAddress:
						if r.RemoteAddr != addr {
							t.Errorf("copyfile used %q, probe used %q", r.RemoteAddr, addr)
						}
					default:
						t.Error("copyfile was sent without probing rcd")
					}
					_, _ = io.WriteString(w, `{"executeId":"rcd","jobid":42}`)
				default:
					http.NotFound(w, r)
				}
			}))
			defer srv.Close()
			client := New(srv.URL, "", "")
			client.ExpectedExecuteID = "rcd"
			var crossedBoundary bool
			denied := errors.New("submission fenced")
			job, err := client.StartCopyFile(t.Context(), "src", "file", "dst", "file", "group", func() error {
				crossedBoundary = true
				if tc.rejectSubmission {
					return denied
				}
				return nil
			})
			if crossedBoundary != tc.wantBoundary || (tc.rejectSubmission && !errors.Is(err, denied)) {
				t.Fatalf("crossed boundary=%t err=%v", crossedBoundary, err)
			}
			if tc.wantStart {
				if err != nil || job != 42 || starts.Load() != 1 {
					t.Fatalf("job=%d requests=%d err=%v", job, starts.Load(), err)
				}
			} else if !StartNotSubmitted(err) || job != 0 || starts.Load() != 0 {
				t.Fatalf("job=%d requests=%d err=%v", job, starts.Load(), err)
			}
		})
	}
}

func TestJobListResponseLimitLogsAtMostOncePerMinute(t *testing.T) {
	core, logs := observer.New(zapcore.WarnLevel)

	body := `{"executeId":"rcd","jobids":[` + strings.Repeat("1000000,", maxJobResponseBytes/8) + `1000000]}`
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/job/list" {
			t.Errorf("unexpected RC request %s", r.URL.Path)
			http.NotFound(w, r)
			return
		}
		_, _ = io.WriteString(w, body)
	}))
	defer srv.Close()
	c := New(srv.URL, "", "", WithLogger(zap.New(core)))
	list := func() {
		t.Helper()
		if _, err := c.ListJobs(t.Context()); err == nil || !strings.Contains(err.Error(), "job/list response exceeds") {
			t.Fatalf("expected job list size error, got %v", err)
		}
	}
	list()
	list()
	const warning = "rclone job discovery blocked"
	if count := logs.FilterMessage(warning).Len(); count != 1 {
		t.Fatalf("expected one warning across repeated oversized lists, got %d", count)
	}
	c.jobListLimitLoggedAt.Store(time.Now().Add(-time.Minute).UnixNano())
	list()
	if count := logs.FilterMessage(warning).Len(); count != 2 {
		t.Fatalf("expected the warning to repeat after one minute, got %d", count)
	}
}

func TestIndependentDiscoveryStreamsOversizedJobList(t *testing.T) {
	// Two copies of the same IDs occur in job/list and only one is needed.
	ids := strings.Repeat("10000000,", maxJobResponseBytes/16) + "1"
	body := `{"finishedIds":[` + ids + `],"jobids":[` + ids + `],"executeId":"rcd"}`
	if len(body) <= maxJobResponseBytes {
		t.Fatalf("job list is only %d bytes", len(body))
	}
	var checked atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/job/list":
			_, _ = io.WriteString(w, body)
		case "/job/status":
			checked.Add(1)
			_ = json.NewEncoder(w).Encode(JobStatus{ExecuteID: "rcd", ID: 10000000, Group: "other"})
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()
	c := New(srv.URL, "", "")
	c.ExpectedExecuteID = "rcd"
	if _, err := c.UniqueJobByGroup(t.Context(), "target"); !errors.Is(err, ErrDiscoveryPending) {
		t.Fatalf("expected discovery to advance to the next batch, got %v", err)
	}
	if checked.Load() != 64 || c.discovery.ids[len(c.discovery.ids)-1] != 1 {
		t.Fatalf("checked=%d, job IDs=%d", checked.Load(), len(c.discovery.ids))
	}
	if _, err := c.observeJobList(t.Context(), false); err != nil {
		t.Fatal(err)
	}
}

func TestIndependentDiscoveryRejectsTooManyJobIDs(t *testing.T) {
	ids := strings.Repeat("1,", maxDiscoveryJobIDs-1) + "1"
	for _, tc := range []struct {
		name    string
		ids     string
		limited bool
	}{
		{"at limit", ids, false},
		{"over limit", ids + ",2", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			observation := jobListObservation{includeIDs: true}
			err := observation.decodeRCResponse(strings.NewReader(`{"jobids":[` + tc.ids + `],"executeId":"rcd"}`))
			if tc.limited {
				if !errors.Is(err, errDiscoveryLimit) || len(observation.JobIDs) != 0 {
					t.Fatalf("partial result: %d IDs, error=%v", len(observation.JobIDs), err)
				}
				return
			}
			if err != nil || len(observation.JobIDs) != maxDiscoveryJobIDs {
				t.Fatalf("decoded %d IDs, error=%v", len(observation.JobIDs), err)
			}
		})
	}
}

func TestIndependentDiscoveryRevalidatesCachedMatchAfterRCDReplacement(t *testing.T) {
	var replaced atomic.Bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		executeID := "original"
		if replaced.Load() {
			executeID = "replacement"
		}
		if r.URL.Path == "/job/status" {
			_ = json.NewEncoder(w).Encode(JobStatus{ID: 2, ExecuteID: executeID, Group: "target"})
			return
		}
		_ = json.NewEncoder(w).Encode(JobList{ExecuteID: executeID, JobIDs: []int64{2}})
	}))
	defer srv.Close()
	client := New(srv.URL, "", "")
	client.ExpectedExecuteID = "original"
	job, err := client.UniqueJobByGroup(t.Context(), "target")
	if err != nil || job.ID != 2 || job.ExecuteID != "original" {
		t.Fatalf("original discovery: job=%+v error=%v", job, err)
	}
	replaced.Store(true)
	job, err = client.UniqueJobByGroup(t.Context(), "target")
	if err == nil || job != nil {
		t.Fatalf("cached match after replacement: job=%+v error=%v", job, err)
	}
}

func TestIndependentDiscoveryDropsIndexOnGroupLimit(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/job/status" {
			_ = json.NewEncoder(w).Encode(JobStatus{ExecuteID: "rcd", ID: 2, Group: "other"})
			return
		}
		_ = json.NewEncoder(w).Encode(JobList{ExecuteID: "rcd", JobIDs: []int64{2}})
	}))
	defer srv.Close()
	c := New(srv.URL, "", "")
	c.ExpectedExecuteID = "rcd"
	c.discovery.ids = []int64{2}
	c.discovery.matches = map[string]jobGroupMatch{"target": {id: 1}}
	c.discovery.groupBytes = maxDiscoveryGroupBytes

	job, err := c.UniqueJobByGroup(t.Context(), "target")
	if !errors.Is(err, errDiscoveryLimit) || job != nil || c.discovery.ids != nil || c.discovery.matches != nil {
		t.Fatalf("incomplete discovery: job=%v error=%v", job, err)
	}
	c.discovery.nextBatch = time.Time{}
	job, err = c.UniqueJobByGroup(t.Context(), "other")
	if err != nil || job.ID != 2 {
		t.Fatalf("restarted discovery: job=%v error=%v", job, err)
	}
}

func TestAsyncMoveSubmissionProof(t *testing.T) {
	t.Run("cancel before and after send", func(t *testing.T) {
		received := make(chan struct{})
		release := make(chan struct{})
		srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { close(received); <-release }))
		defer srv.Close()
		defer close(release)
		client := New(srv.URL, "", "")
		client.ExpectedExecuteID = "rcd"
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		_, err := client.AsyncMove(ctx, "src", "dst", "", "group", JobConfig{})
		if !errors.Is(err, context.Canceled) || !StartNotSubmitted(err) {
			t.Fatalf("pre-send cancellation: %v", err)
		}
		ctx, cancel = context.WithTimeout(t.Context(), 3*time.Second)
		defer cancel()
		done := make(chan error, 1)
		go func() { _, err := client.AsyncMove(ctx, "src", "dst", "", "group", JobConfig{}); done <- err }()
		select {
		case <-received:
			cancel()
		case <-ctx.Done():
			t.Fatal("request did not arrive")
		}
		if err := <-done; !errors.Is(err, context.Canceled) || StartNotSubmitted(err) {
			t.Fatalf("post-send cancellation: %v", err)
		}
	})
	for _, tc := range []struct {
		status   int
		rejected bool
	}{{400, true}, {401, true}, {403, true}, {404, true}, {408, false}, {500, false}, {307, false}, {200, false}} {
		t.Run(fmt.Sprint(tc.status), func(t *testing.T) {
			var requests atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				requests.Add(1)
				w.Header().Set("Location", "/redirected")
				w.WriteHeader(tc.status)
				_, _ = io.WriteString(w, "incomplete response")
			}))
			defer server.Close()
			c := New(server.URL, "", "")
			c.ExpectedExecuteID = "rcd"
			_, err := c.AsyncMove(t.Context(), "source", "target", "", "group", JobConfig{})
			if err == nil || StartNotSubmitted(err) != tc.rejected || requests.Load() != 1 {
				t.Fatalf("status %d requests=%d err=%v proof=%t", tc.status, requests.Load(), err, StartNotSubmitted(err))
			}
			server.Close()
			_, err = c.AsyncMove(t.Context(), "source", "target", "", "group", JobConfig{})
			if !StartNotSubmitted(err) {
				t.Fatalf("closed listener: %v", err)
			}
		})
	}
}

func TestManifestMinAgeRejectedBeforeSubmission(t *testing.T) {
	client := New("http://unused", "", "")
	client.HTTPClient = nil // Either start would panic if it tried to send.
	for _, start := range []func(context.Context, string, string, string, string, JobConfig) (int64, error){client.AsyncCopy, client.AsyncMove} {
		job, err := start(t.Context(), "source", "destination", "", "group", JobConfig{FilesFromRaw: "/files.txt", MinAge: "1h"})
		if job != 0 || !StartNotSubmitted(err) || !strings.Contains(err.Error(), "FilesFromRaw cannot be combined with MinAge") {
			t.Fatalf("job=%d err=%v", job, err)
		}
	}
}

func TestIndependentDiscoveryAdvancesPage(t *testing.T) {
	for _, count := range []int{65, 100001} {
		t.Run(fmt.Sprint(count), func(t *testing.T) { testIndependentDiscoveryPage(t, count) })
	}
}

func TestIndependentDiscoverySkipsOversizedJobOutput(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/job/list" {
			_ = json.NewEncoder(w).Encode(JobList{ExecuteID: "rcd", JobIDs: []int64{1, 2}})
			return
		}
		var req struct {
			JobID int64 `json:"jobid"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Error(err)
			return
		}
		if req.JobID == 1 {
			// Check that arbitrary nesting and escaped delimiters in output
			// cannot be mistaken for the top-level job identity.
			_, _ = io.WriteString(w, `{"output":{"group":"target","list":[{"name":"`+strings.Repeat("x", maxJobResponseBytes)+`\"}],:"}]},"group":"unrelated","executeId":"rcd","id":1}`)
			return
		}
		_ = json.NewEncoder(w).Encode(JobStatus{ExecuteID: "rcd", ID: req.JobID, Group: "target"})
	}))
	defer srv.Close()
	c := New(srv.URL, "", "")
	c.ExpectedExecuteID = "rcd"
	if _, err := c.JobStatus(t.Context(), 1); err == nil || !strings.Contains(err.Error(), "response exceeds") {
		t.Fatalf("full job status error=%v", err)
	}
	job, err := c.UniqueJobByGroup(t.Context(), "target")
	if err != nil || job.ID != 2 {
		t.Fatalf("job=%v err=%v", job, err)
	}
}

func testIndependentDiscoveryPage(t *testing.T, count int) {
	var checked atomic.Int32
	ids := make([]int64, count)
	for i := range ids {
		ids[i] = int64(i + 1)
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/job/list" {
			_ = json.NewEncoder(w).Encode(JobList{ExecuteID: "rcd", JobIDs: ids})
			return
		}
		var req struct {
			JobID int64 `json:"jobid"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		checked.Add(1)
		_ = json.NewEncoder(w).Encode(JobStatus{ExecuteID: "rcd", ID: req.JobID, Group: fmt.Sprint(req.JobID)})
	}))
	defer srv.Close()
	c := New(srv.URL, "", "")
	c.ExpectedExecuteID = "rcd"
	if _, err := c.UniqueJobByGroup(t.Context(), "1"); !errors.Is(err, ErrDiscoveryPending) || checked.Load() != 64 {
		t.Fatalf("first page checked=%d err=%v", checked.Load(), err)
	}
	c.discovery.nextBatch = time.Time{}
	job, err := c.UniqueJobByGroup(t.Context(), "1")
	if count > 65 {
		if !errors.Is(err, ErrDiscoveryPending) || checked.Load() != 128 || c.discovery.cursor != 128 {
			t.Fatalf("second large page checked=%d cursor=%d err=%v", checked.Load(), c.discovery.cursor, err)
		}
		return
	}
	if err != nil || job.ID != 1 || checked.Load() != 65 {
		t.Fatalf("second page checked=%d job=%v err=%v", checked.Load(), job, err)
	}
}

func TestFilesFromPermissionDenialRequiresSubmissionProof(t *testing.T) {
	const filesFrom = "/tmp/manifest.txt"
	for _, msg := range []string{"open " + filesFrom + ": permission denied", "open /other: permission denied", "read " + filesFrom + ": permission denied"} {
		for _, endpoint := range []string{"sync/move", "sync/copy"} {
			body, err := json.Marshal(map[string]any{
				"error": msg, "path": endpoint, "status": 500,
				"input": map[string]any{"_async": true, "_filter": map[string]any{"FilesFromRaw": []string{filesFrom}}},
			})
			if err != nil {
				t.Fatal(err)
			}
			response := &HTTPError{Path: endpoint, StatusCode: 500, Body: string(body)}
			if got, want := StartNotSubmitted(classifyFilesFromStartError(response, endpoint, filesFrom)), msg == "open "+filesFrom+": permission denied"; got != want {
				t.Fatalf("endpoint=%s error=%q not submitted=%v, want %v", endpoint, msg, got, want)
			}
		}
	}
}

func TestUniqueJobByGroup(t *testing.T) {
	statuses := map[int64]JobStatus{
		11: {ID: 11, Group: "attempt-a", Finished: true, Success: true},
		12: {ID: 12, Group: "attempt-b", Finished: false},
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/job/list":
			_ = json.NewEncoder(w).Encode(JobList{JobIDs: []int64{11, 12}})
		case "/job/status":
			var params struct {
				JobID int64 `json:"jobid"`
			}
			if err := json.NewDecoder(r.Body).Decode(&params); err != nil {
				t.Fatalf("decode status request: %v", err)
			}
			_ = json.NewEncoder(w).Encode(statuses[params.JobID])
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	got, err := New(srv.URL, "", "").UniqueJobByGroup(context.Background(), "attempt-b")
	if err != nil {
		t.Fatalf("UniqueJobByGroup: %v", err)
	}
	if got.ID != 12 || got.Group != "attempt-b" {
		t.Fatalf("unexpected job: %+v", got)
	}
}

func TestJobStatusClassifiesExpiredJob(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/job/status" {
			http.NotFound(w, r)
			return
		}
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = io.WriteString(w, `{"error":"job not found","input":{"jobid":7},"path":"job/status","status":500}`)
	}))
	defer srv.Close()

	_, err := New(srv.URL, "", "").JobStatus(context.Background(), 7)
	if !errors.Is(err, ErrJobNotFound) {
		t.Fatalf("JobStatus error = %v, want ErrJobNotFound", err)
	}
	if !IsJobNotFound(fmt.Errorf("wrapped: %w", err)) {
		t.Fatal("IsJobNotFound rejected a wrapped ErrJobNotFound")
	}
}

func TestCopyFileUsesAsyncJob(t *testing.T) {
	var copyCalls, statusCalls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/operations/copyfile":
			copyCalls.Add(1)
			var params map[string]any
			if err := json.NewDecoder(r.Body).Decode(&params); err != nil {
				t.Fatal(err)
			}
			if params["_async"] != true {
				t.Fatalf("copyfile params = %#v", params)
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"jobid": 42})
		case "/job/status":
			statusCalls.Add(1)
			_ = json.NewEncoder(w).Encode(JobStatus{ID: 42, Finished: true, Success: true})
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	if err := New(srv.URL, "", "").CopyFile(context.Background(), "source:", "a", "/tmp", "b"); err != nil {
		t.Fatal(err)
	}
	if copyCalls.Load() != 1 || statusCalls.Load() != 1 {
		t.Fatalf("calls copy=%d status=%d", copyCalls.Load(), statusCalls.Load())
	}
}

func TestCopyFileReturnsAsyncJobFailure(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/operations/copyfile":
			_ = json.NewEncoder(w).Encode(map[string]any{"jobid": 43})
		case "/job/status":
			_ = json.NewEncoder(w).Encode(JobStatus{ID: 43, Finished: true, Error: "source missing"})
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	err := New(srv.URL, "", "").CopyFile(context.Background(), "source:", "a", "/tmp", "b")
	if err == nil || !strings.Contains(err.Error(), "source missing") {
		t.Fatalf("error = %v", err)
	}
}

func TestCopyFileWaitsBeyondHTTPTimeout(t *testing.T) {
	var polls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/operations/copyfile":
			_ = json.NewEncoder(w).Encode(map[string]any{"jobid": 44})
		case "/job/status":
			_ = json.NewEncoder(w).Encode(JobStatus{ID: 44, Finished: polls.Add(1) >= 2, Success: true})
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()
	client := New(srv.URL, "", "")
	client.HTTPClient.Timeout = 100 * time.Millisecond
	started := time.Now()
	if err := client.CopyFile(context.Background(), "source:", "a", "/tmp", "b"); err != nil {
		t.Fatal(err)
	}
	if polls.Load() != 2 || time.Since(started) <= client.HTTPClient.Timeout {
		t.Fatal("expected a transfer spanning multiple requests beyond the HTTP timeout")
	}
}

func TestCopyFileStopsJobWhenWaitInterrupted(t *testing.T) {
	for _, cause := range []string{"canceled", "status failed"} {
		t.Run(cause, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			var stops atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/operations/copyfile":
					_ = json.NewEncoder(w).Encode(map[string]any{"jobid": 45})
				case "/job/status":
					if cause == "canceled" {
						cancel()
						_ = json.NewEncoder(w).Encode(JobStatus{ID: 45})
					} else {
						http.Error(w, "unavailable", http.StatusServiceUnavailable)
					}
				case "/job/stop":
					stops.Add(1)
					_, _ = io.WriteString(w, "{}")
				default:
					http.NotFound(w, r)
				}
			}))
			defer srv.Close()
			err := New(srv.URL, "", "").CopyFile(ctx, "source:", "a", "/tmp", "b")
			if err == nil || stops.Load() != 1 {
				t.Fatalf("error=%v stop calls=%d", err, stops.Load())
			}
			if cause == "canceled" && !errors.Is(err, context.Canceled) {
				t.Fatalf("error=%v, want context.Canceled", err)
			}
		})
	}
}

func TestUniqueJobByGroupRejectsMissingAndAmbiguous(t *testing.T) {
	for _, tc := range []struct {
		name     string
		statuses []JobStatus
		wantErr  error
	}{
		{name: "missing", wantErr: ErrJobGroupNotFound},
		{
			name: "ambiguous",
			statuses: []JobStatus{
				{ID: 1, Group: "attempt-a"},
				{ID: 2, Group: "attempt-a"},
			},
			wantErr: ErrJobGroupAmbiguous,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/job/list":
					ids := make([]int64, 0, len(tc.statuses))
					for _, status := range tc.statuses {
						ids = append(ids, status.ID)
					}
					_ = json.NewEncoder(w).Encode(JobList{JobIDs: ids})
				case "/job/status":
					var params struct {
						JobID int64 `json:"jobid"`
					}
					_ = json.NewDecoder(r.Body).Decode(&params)
					for _, status := range tc.statuses {
						if status.ID == params.JobID {
							_ = json.NewEncoder(w).Encode(status)
							return
						}
					}
					http.NotFound(w, r)
				default:
					http.NotFound(w, r)
				}
			}))
			defer srv.Close()

			_, err := New(srv.URL, "", "").UniqueJobByGroup(context.Background(), "attempt-a")
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("error = %v, want %v", err, tc.wantErr)
			}
		})
	}
}

func TestCopyFileTimesOutStuckJobAndStopsIt(t *testing.T) {
	var stops atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/operations/copyfile":
			_ = json.NewEncoder(w).Encode(map[string]any{"jobid": 46})
		case "/job/status":
			_ = json.NewEncoder(w).Encode(JobStatus{ID: 46})
		case "/job/stop":
			stops.Add(1)
			_, _ = io.WriteString(w, "{}")
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()
	c := New(srv.URL, "", "")
	c.CopyFileTimeout = 100 * time.Millisecond
	err := c.CopyFile(context.Background(), "source:", "a", "/tmp", "b")
	if !errors.Is(err, context.DeadlineExceeded) || stops.Load() != 1 {
		t.Fatalf("err=%v stops=%d", err, stops.Load())
	}
}

func TestCopyFileDoesNotResubmitAfterLostStartResponse(t *testing.T) {
	var group string
	var starts, stops atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/operations/copyfile":
			starts.Add(1)
			var params map[string]any
			_ = json.NewDecoder(r.Body).Decode(&params)
			group, _ = params["_group"].(string)
			http.Error(w, "response lost", http.StatusBadGateway)
		case "/job/list":
			_, _ = io.WriteString(w, `{"jobids":[47]}`)
		case "/job/status":
			_ = json.NewEncoder(w).Encode(JobStatus{ID: 47, Group: group})
		case "/job/stop":
			stops.Add(1)
			_, _ = io.WriteString(w, "{}")
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()
	err := New(srv.URL, "", "").CopyFile(context.Background(), "source:", "a", "/tmp", "b")
	if err == nil || starts.Load() != 1 || stops.Load() != 1 || group == "" {
		t.Fatalf("err=%v starts=%d stops=%d group=%q", err, starts.Load(), stops.Load(), group)
	}
}

func TestIsTransientConnErr(t *testing.T) {
	cases := []struct {
		name string
		err  error
		want bool
	}{
		{"nil", nil, false},
		{"eof", io.EOF, true},
		{"unexpected eof", io.ErrUnexpectedEOF, true},
		{"conn reset", syscall.ECONNRESET, true},
		{"broken pipe", syscall.EPIPE, true},
		{"wrapped eof message", &httpErr{"Post \"http://x/job/status\": EOF"}, true},
		{"conn reset message", &httpErr{"read tcp: connection reset by peer"}, true},
		{"non-transient", &httpErr{"rc call failed: status=400"}, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := isTransientConnErr(tc.err); got != tc.want {
				t.Fatalf("isTransientConnErr(%v) = %v, want %v", tc.err, got, tc.want)
			}
		})
	}
}

type httpErr struct{ msg string }

func (e *httpErr) Error() string { return e.msg }

// TestJobStatusRetriesOnEOF simulates the keep-alive reuse race: the first
// request's connection is hijacked and closed before a response, forcing an
// EOF on the client; the retry must succeed on a fresh connection.
// TestWithLoggerCapturesInjectedRecords proves the Client logs through the
// injected observer rather than the global logger. A transient connection error
// on an idempotent call emits one Warn; a Client built without WithLogger stays
// silent (zap.NewNop) and still completes the retry.
func TestWithLoggerCapturesInjectedRecords(t *testing.T) {
	var attempts int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if atomic.AddInt32(&attempts, 1) == 1 {
			hj, ok := w.(http.Hijacker)
			if !ok {
				t.Fatal("ResponseWriter is not a Hijacker")
			}
			conn, _, err := hj.Hijack()
			if err != nil {
				t.Fatalf("hijack: %v", err)
			}
			_ = conn.Close()
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"id":42,"finished":true,"success":true}`)
	}))
	defer srv.Close()

	core, observed := observer.New(zapcore.DebugLevel)
	c := New(srv.URL, "", "", WithLogger(zap.New(core)))
	if _, err := c.JobStatus(context.Background(), 42); err != nil {
		t.Fatalf("JobStatus: %v", err)
	}
	entries := observed.FilterMessage("rcloneclient: transient connection error; retrying the request").All()
	if len(entries) != 1 {
		t.Fatalf("injected logger captured %d retry warnings, want 1: %+v", len(entries), observed.All())
	}
	if entries[0].Level != zapcore.WarnLevel {
		t.Fatalf("retry log level = %s, want warn", entries[0].Level)
	}
}

func TestJobStatusRetriesOnEOF(t *testing.T) {
	var attempts int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if atomic.AddInt32(&attempts, 1) == 1 {
			// Abort the connection without writing a response → client sees EOF.
			hj, ok := w.(http.Hijacker)
			if !ok {
				t.Fatal("ResponseWriter is not a Hijacker")
			}
			conn, _, err := hj.Hijack()
			if err != nil {
				t.Fatalf("hijack: %v", err)
			}
			_ = conn.Close()
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"id":42,"finished":true,"success":true}`)
	}))
	defer srv.Close()

	c := New(srv.URL, "", "")
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	st, err := c.JobStatus(ctx, 42)
	if err != nil {
		t.Fatalf("JobStatus: %v", err)
	}
	if !st.Finished || !st.Success {
		t.Fatalf("unexpected status: %+v", st)
	}
	if got := atomic.LoadInt32(&attempts); got != 2 {
		t.Fatalf("expected 2 attempts (1 EOF + 1 success), got %d", got)
	}
}

func TestRelToFsRoot(t *testing.T) {
	cases := []struct {
		name   string
		fsRoot string
		path   string
		want   string
	}{
		{"absolute local path stripped", "/training-pfs/private/canzhu/", "/training-pfs/private/canzhu/down.sh", "/down.sh"},
		{"root without trailing slash", "/training-pfs/private/canzhu", "/training-pfs/private/canzhu/ws", "/ws"},
		{"already relative", "/data/root/", "dir/file.txt", "dir/file.txt"},
		{"idempotent on stripped path", "/data/root/", "/down.sh", "/down.sh"},
		{"root itself yields empty", "/data/root/", "/data/root/", ""},
		{"root itself without slash yields empty", "/data/root", "/data/root", ""},
		{"prefix must end on a path boundary", "/data/root", "/data/rootx/file", "/data/rootx/file"},
		{"remote form stripped", "s3box:bucket/zc/", "s3box:bucket/zc/a/b.txt", "/a/b.txt"},
		{"remote root colon only", "s3box:", "s3box:bucket/a.txt", "/bucket/a.txt"},
		{"unrelated remote kept", "s3box:bucket/zc/", "other:bucket/zc/a.txt", "other:bucket/zc/a.txt"},
		{"fs root is slash", "/", "/etc/hosts", "etc/hosts"},
		{"connection string root stripped", "s,disable_hashcheck=false:/data", "s:/data/a/b.txt", "/a/b.txt"},
		{"connection string root keeps relative paths", "s,disable_hashcheck=false:/data", "dir/a.txt", "dir/a.txt"},
		{"connection string with several options", "s,idle_timeout=0,disable_hashcheck=false:/data", "s:/data/a.txt", "/a.txt"},
		{"local path with comma and colon is not a connection string", "/a,b=c:d", "/a,b=c:d/file", "/file"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := RelToFsRoot(tc.fsRoot, tc.path); got != tc.want {
				t.Fatalf("RelToFsRoot(%q, %q) = %q, want %q", tc.fsRoot, tc.path, got, tc.want)
			}
		})
	}
}

func TestIncludeRulesRelativizesToFsRoot(t *testing.T) {
	cases := []struct {
		name   string
		fsRoot string
		dirs   []string
		files  []string
		prefix string
		want   []string
	}{
		{
			name:   "dirs become anchored prefix rules",
			fsRoot: "/training-pfs/private/canzhu/",
			dirs:   []string{"/training-pfs/private/canzhu/workspace", "datasets"},
			want:   []string{"/workspace/**", "datasets/**"},
		},
		{
			name:   "files are relativized verbatim",
			fsRoot: "/training-pfs/private/canzhu/",
			files:  []string{"/training-pfs/private/canzhu/down.sh", "rel/file.txt"},
			// each entry emits both "p" (file) and "p/**" (directory fallback)
			// with leading "/" for anchoring to prevent full tree walk
			want: []string{"/down.sh", "/down.sh/**", "/rel/file.txt", "/rel/file.txt/**"},
		},
		{
			name:   "directory entry in files list matches recursively",
			fsRoot: "/training-pfs/private/canzhu/",
			files:  []string{"/training-pfs/private/canzhu/workspace"},
			want:   []string{"/workspace", "/workspace/**"},
		},
		{
			name:   "entries equal to the root are dropped",
			fsRoot: "/data/root",
			dirs:   []string{"/data/root", "/data/root/a"},
			want:   []string{"/a/**"},
		},
		{
			name:   "all entries equal to the root means no filter",
			fsRoot: "/data/root",
			files:  []string{"/data/root"},
			want:   nil,
		},
		{
			name:   "filter prefix is relativized",
			fsRoot: "/data/root",
			prefix: "/data/root/sub",
			want:   []string{"/sub**"},
		},
		{
			name:   "remote form",
			fsRoot: "s3box:bucket/zc/",
			dirs:   []string{"s3box:bucket/zc/dir"},
			want:   []string{"/dir/**"},
		},
		{
			// The checksum override changes the spec text, not the root;
			// filter entries still carry the bare remote name.
			name:   "connection-string root",
			fsRoot: "s,disable_hashcheck=false:/data/root",
			files:  []string{"s:/data/root/down.sh"},
			want:   []string{"/down.sh", "/down.sh/**"},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := includeRules(tc.fsRoot, tc.dirs, tc.files, tc.prefix, false)
			if len(got) != len(tc.want) {
				t.Fatalf("includeRules = %v, want %v", got, tc.want)
			}
			for i := range got {
				if got[i] != tc.want[i] {
					t.Fatalf("includeRules = %v, want %v", got, tc.want)
				}
			}
		})
	}
}

// TestAsyncCopyRelativizesAbsoluteFilterPaths captures the actual sync/copy
// request body and asserts that manifest-supplied absolute paths reach rclone
// as transfer-root-relative IncludeRule entries (otherwise the job would
// silently match nothing).
func TestAsyncCopyRelativizesAbsoluteFilterPaths(t *testing.T) {
	var gotBody map[string]any
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewDecoder(r.Body).Decode(&gotBody)
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"jobid":7}`)
	}))
	defer srv.Close()

	c := New(srv.URL, "", "")
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	_, err := c.AsyncCopy(ctx, "/training-pfs/private/canzhu/", "s3box:bucket/zc/", "", "shard_x", JobConfig{
		Files: []string{"/training-pfs/private/canzhu/down.sh", "/training-pfs/private/canzhu/notes.md"},
	})
	if err != nil {
		t.Fatalf("AsyncCopy: %v", err)
	}
	filter, ok := gotBody["_filter"].(map[string]any)
	if !ok {
		t.Fatalf("request missing _filter: %v", gotBody)
	}
	rules, ok := filter["IncludeRule"].([]any)
	if !ok || len(rules) != 4 {
		t.Fatalf("unexpected IncludeRule (want 4 entries, 2 files × 2 rules each): %v", filter["IncludeRule"])
	}
	// each file produces "p" + "p/**"
	if rules[0] != "/down.sh" || rules[1] != "/down.sh/**" ||
		rules[2] != "/notes.md" || rules[3] != "/notes.md/**" {
		t.Fatalf("IncludeRule not relativized correctly: %v", rules)
	}
}

// TestAsyncCopySetsMultiThreadSet guards that whenever MultiThreadStreams is
// forwarded, MultiThreadSet is sent alongside it. Without the flag rclone
// silently disables multi-thread copy for local→local transfers, so large
// files run single-stream and far slower than a CLI copy.
func TestAsyncCopySetsMultiThreadSet(t *testing.T) {
	var gotBody map[string]any
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewDecoder(r.Body).Decode(&gotBody)
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"jobid":9}`)
	}))
	defer srv.Close()

	c := New(srv.URL, "", "")
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if _, err := c.AsyncCopy(ctx, "/src", "/dst", "", "shard_x", JobConfig{MultiThreadStreams: 16, DryRun: true}); err != nil {
		t.Fatalf("AsyncCopy: %v", err)
	}
	cfg, ok := gotBody["_config"].(map[string]any)
	if !ok {
		t.Fatalf("request missing _config: %v", gotBody)
	}
	if cfg["MultiThreadStreams"] != float64(16) {
		t.Fatalf("MultiThreadStreams = %v, want 16", cfg["MultiThreadStreams"])
	}
	if cfg["MultiThreadSet"] != true {
		t.Fatalf("MultiThreadSet = %v, want true (else local→local disables multi-thread)", cfg["MultiThreadSet"])
	}
	if cfg["DryRun"] != true {
		t.Fatalf("DryRun = %v, want true", cfg["DryRun"])
	}
}

func TestJoinFsPath(t *testing.T) {
	cases := []struct {
		name   string
		fsRoot string
		sub    string
		want   string
	}{
		{name: "local absolute", fsRoot: "/root", sub: "test", want: "/root/test"},
		{name: "local absolute trailing slash", fsRoot: "/root/", sub: "test", want: "/root/test"},
		{name: "local filesystem root", fsRoot: "/", sub: "test", want: "/test"},
		{name: "empty root", fsRoot: "", sub: "test", want: "/test"},
		{name: "remote with path", fsRoot: "r:bucket/p", sub: "dir", want: "r:bucket/p/dir/"},
		{name: "remote with path trailing slash", fsRoot: "r:bucket/p/", sub: "dir", want: "r:bucket/p/dir/"},
		{name: "remote bucket only", fsRoot: "r:bucket", sub: "dir", want: "r:bucket/dir/"},
		{name: "bare remote root", fsRoot: "r:", sub: "dir", want: "r:dir"},
		{name: "sftp absolute", fsRoot: "h:/home/u", sub: "sub", want: "h:/home/u/sub/"},
		{name: "sub carries local prefix", fsRoot: "/root", sub: "/root/test", want: "/root/test"},
		{name: "sub carries remote prefix", fsRoot: "r:bucket/p", sub: "r:bucket/p/dir", want: "r:bucket/p/dir/"},
		{name: "sub with surrounding slashes", fsRoot: "/root", sub: "/test/", want: "/root/test"},
		{name: "nested sub", fsRoot: "/root", sub: "a/b/c", want: "/root/a/b/c"},
		{name: "empty sub leaves root", fsRoot: "/root", sub: "", want: "/root"},
		{name: "sub equal to root leaves root", fsRoot: "/root", sub: "/root", want: "/root"},
		{name: "bare remote root with bucket path", fsRoot: "r:", sub: "bucket/dir", want: "r:bucket/dir/"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := JoinFsPath(tc.fsRoot, tc.sub); got != tc.want {
				t.Fatalf("JoinFsPath(%q, %q) = %q, want %q", tc.fsRoot, tc.sub, got, tc.want)
			}
		})
	}
}

func TestWithDirectoryMarker(t *testing.T) {
	cases := []struct {
		name, fs, want string
	}{
		{name: "remote bucket prefix", fs: "r:bucket/dir", want: "r:bucket/dir/"},
		{name: "sftp absolute directory", fs: "h:/home/u/sub", want: "h:/home/u/sub/"},
		{name: "remote bucket prefix already marked", fs: "r:bucket/dir/", want: "r:bucket/dir/"},
		{name: "remote connection options", fs: "r,links=true:bucket/dir", want: "r,links=true:bucket/dir/"},
		{name: "bare remote root", fs: "r:", want: "r:"},
		{name: "bucket-only remote path", fs: "r:bucket", want: "r:bucket"},
		{name: "local directory", fs: "/root/dir", want: "/root/dir"},
		{name: "slash-only root", fs: "/", want: "/"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := WithDirectoryMarker(tc.fs); got != tc.want {
				t.Fatalf("WithDirectoryMarker(%q) = %q, want %q", tc.fs, got, tc.want)
			}
		})
	}
}

// TestWithLinks checks that the local backend's links option lands in the fs
// connection string for every fs form the scan lists, and that a false flag
// leaves fs untouched.
func TestWithLinks(t *testing.T) {
	cases := []struct {
		name string
		fs   string
		on   bool
		want string
	}{
		{name: "off leaves local path", fs: "/mnt/a/src", want: "/mnt/a/src"},
		{name: "off leaves remote", fs: "e2e_fs_a:/mnt/a/src", want: "e2e_fs_a:/mnt/a/src"},
		{name: "local path becomes on-the-fly local fs", fs: "/mnt/a/src", on: true, want: ":local,links:/mnt/a/src"},
		{name: "named remote gains parameter", fs: "e2e_fs_a:/mnt/a/src", on: true, want: "e2e_fs_a,links=true:/mnt/a/src"},
		{name: "remote root", fs: "e2e_fs_a:", on: true, want: "e2e_fs_a,links=true:"},
		{name: "remote with parameters", fs: "e2e_fs_a,x=1:/mnt/a", on: true, want: "e2e_fs_a,x=1,links:/mnt/a"},
		{name: "on-the-fly fs appends parameter", fs: ":local,x:/mnt/a", on: true, want: ":local,x,links:/mnt/a"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := WithLinks(tc.fs, tc.on); got != tc.want {
				t.Fatalf("WithLinks(%q, %v) = %q, want %q", tc.fs, tc.on, got, tc.want)
			}
		})
	}
}

// captureCopyBody runs one AsyncCopy against a stub rcd and returns the decoded
// request body plus the destination fs rclone was told to use.
func captureCopyBody(t *testing.T, srcFs, dstFs string, cfg JobConfig) (body map[string]any) {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewDecoder(r.Body).Decode(&body)
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"jobid":1}`)
	}))
	defer srv.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := New(srv.URL, "", "").AsyncCopy(ctx, srcFs, dstFs, "", "shard_x", cfg); err != nil {
		t.Fatalf("AsyncCopy: %v", err)
	}
	return body
}

// TestAsyncCopySingleDirDescendsFs asserts that a shard scoped to exactly one
// directory is rewritten to a copy rooted inside that directory on BOTH sides,
// carrying no _filter, across every Fs form.
func TestAsyncCopySingleDirDescendsFs(t *testing.T) {
	cases := []struct {
		name         string
		srcFs, dstFs string
		dir          string
		wantSrc      string
		wantDst      string
	}{
		{name: "local to remote", srcFs: "/root/", dstFs: "r:bucket/zc/", dir: "test", wantSrc: "/root/test", wantDst: "r:bucket/zc/test/"},
		{name: "remote bucket to local", srcFs: "r:bucket", dstFs: "/dst", dir: "dir", wantSrc: "r:bucket/dir/", wantDst: "/dst/dir"},
		{name: "bare remote root", srcFs: "r:", dstFs: "s:", dir: "dir", wantSrc: "r:dir", wantDst: "s:dir"},
		{name: "sftp both sides", srcFs: "h:/home/u", dstFs: "g:/data", dir: "sub", wantSrc: "h:/home/u/sub/", wantDst: "g:/data/sub/"},
		{name: "dir carries src prefix", srcFs: "/root", dstFs: "r:b/p", dir: "/root/test", wantSrc: "/root/test", wantDst: "r:b/p/test/"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			body := captureCopyBody(t, tc.srcFs, tc.dstFs, JobConfig{Dirs: []string{tc.dir}})
			if body["srcFs"] != tc.wantSrc {
				t.Errorf("srcFs = %v, want %q", body["srcFs"], tc.wantSrc)
			}
			if body["dstFs"] != tc.wantDst {
				t.Errorf("dstFs = %v, want %q", body["dstFs"], tc.wantDst)
			}
			if _, ok := body["_filter"]; ok {
				t.Errorf("single-dir copy must carry no _filter, got %v", body["_filter"])
			}
		})
	}
}

// The move fast path shares JoinFsPath's descend; keep its explicit directory
// markers on both remote sides too.
func TestAsyncMoveSingleDirDescendsWithDirectoryMarkers(t *testing.T) {
	var body map[string]any
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewDecoder(r.Body).Decode(&body)
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"jobid":1}`)
	}))
	defer srv.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := New(srv.URL, "", "").AsyncMove(ctx, "s3src:test/usertmp/", "s3dst:test/out/", "", "group", JobConfig{Dirs: []string{"drs"}}); err != nil {
		t.Fatalf("AsyncMove: %v", err)
	}
	if body["srcFs"] != "s3src:test/usertmp/drs/" {
		t.Fatalf("srcFs = %v, want marked folded source dir", body["srcFs"])
	}
	if body["dstFs"] != "s3dst:test/out/drs/" {
		t.Fatalf("dstFs = %v, want marked folded destination dir", body["dstFs"])
	}
	if _, ok := body["_filter"]; ok {
		t.Fatalf("single-dir move must carry no _filter, got %v", body["_filter"])
	}
}

// TestAsyncCopyMultiDirKeepsIncludeRule guards the fast path's boundary: a shard
// with more than one directory, a file list, or a files-from manifest must NOT
// descend the Fs and must keep its IncludeRule / FilesFromRaw filter.
func TestAsyncCopyMultiDirKeepsIncludeRule(t *testing.T) {
	t.Run("multiple dirs keep IncludeRule", func(t *testing.T) {
		body := captureCopyBody(t, "/root", "r:b/p", JobConfig{Dirs: []string{"a", "b"}})
		if body["srcFs"] != "/root" || body["dstFs"] != "r:b/p" {
			t.Errorf("multi-dir must not descend fs: src=%v dst=%v", body["srcFs"], body["dstFs"])
		}
		filter, _ := body["_filter"].(map[string]any)
		rules, _ := filter["IncludeRule"].([]any)
		if len(rules) != 2 {
			t.Fatalf("want 2 IncludeRule entries, got %v", filter["IncludeRule"])
		}
	})
	t.Run("file list keeps IncludeRule", func(t *testing.T) {
		body := captureCopyBody(t, "/root", "r:b/p", JobConfig{Files: []string{"a.txt"}})
		if body["srcFs"] != "/root" {
			t.Errorf("file-list must not descend fs: src=%v", body["srcFs"])
		}
		if _, ok := body["_filter"]; !ok {
			t.Errorf("file-list must keep _filter")
		}
	})
	t.Run("files-from manifest keeps FilesFromRaw", func(t *testing.T) {
		body := captureCopyBody(t, "/root", "r:b/p", JobConfig{FilesFromRaw: "/tmp/list", Dirs: []string{"solo"}})
		if body["srcFs"] != "/root" {
			t.Errorf("manifest copy must not descend fs: src=%v", body["srcFs"])
		}
		filter, _ := body["_filter"].(map[string]any)
		if _, ok := filter["FilesFromRaw"]; !ok {
			t.Errorf("manifest copy must keep FilesFromRaw, got %v", filter)
		}
	})
}

func TestCatStreamStripsOnlyCoreCommandResponseTrailer(t *testing.T) {
	tests := []struct {
		name string
		body string
		want string
	}{
		{name: "newline terminated", body: "alpha\nbeta\n{}\n", want: "alpha\nbeta\n"},
		{name: "no final newline", body: "alpha{}\n", want: "alpha"},
		{name: "legitimate braces line", body: "{}\n{}\n", want: "{}\n"},
		{name: "empty command output", body: "{}\n", want: ""},
		{name: "larger than stream buffer", body: strings.Repeat("x", 100000) + "{}\n", want: strings.Repeat("x", 100000)},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != "/core/command" {
					http.NotFound(w, r)
					return
				}
				_, _ = io.WriteString(w, test.body)
			}))
			defer srv.Close()

			stream, err := New(srv.URL, "", "").CatStream(context.Background(), "remote:manifest.txt")
			if err != nil {
				t.Fatal(err)
			}
			defer stream.Close()
			got, err := io.ReadAll(stream)
			if err != nil {
				t.Fatal(err)
			}
			if string(got) != test.want {
				t.Fatalf("CatStream() = %q, want %q", got, test.want)
			}
		})
	}
}

func TestCatStreamRejectsMissingCoreCommandResponseTrailer(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, "manifest without trailer")
	}))
	defer srv.Close()

	stream, err := New(srv.URL, "", "").CatStream(context.Background(), "remote:manifest.txt")
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close()
	if _, err := io.ReadAll(stream); err == nil || !strings.Contains(err.Error(), "missing response trailer") {
		t.Fatalf("read error = %v, want missing trailer", err)
	}
}

// TestJobStatusGivesUpAfterRetries ensures a persistently failing connection
// stops after the bounded number of attempts rather than looping forever.
func TestJobStatusGivesUpAfterRetries(t *testing.T) {
	var attempts int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&attempts, 1)
		hj, _ := w.(http.Hijacker)
		conn, _, err := hj.Hijack()
		if err != nil {
			t.Fatalf("hijack: %v", err)
		}
		_ = conn.Close()
	}))
	defer srv.Close()

	c := New(srv.URL, "", "")
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if _, err := c.JobStatus(ctx, 1); err == nil {
		t.Fatal("expected error after exhausting retries")
	}
	if got := atomic.LoadInt32(&attempts); got != idempotentRetries+1 {
		t.Fatalf("expected %d attempts, got %d", idempotentRetries+1, got)
	}
}

func TestTransferredReturnsCompletedNamesFilteringChecksAndErrors(t *testing.T) {
	var gotGroup string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/core/transferred" {
			http.NotFound(w, r)
			return
		}
		var params map[string]any
		_ = json.NewDecoder(r.Body).Decode(&params)
		gotGroup, _ = params["group"].(string)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"transferred": []map[string]any{
				{"name": "dir/a.txt", "group": "attempt-x"},
				{"name": "dir/checked.txt", "group": "attempt-x", "checked": true},
				{"name": "dir/failed.txt", "group": "attempt-x", "error": "boom"},
				{"name": "dir/other.txt", "group": "attempt-y"},
				{"name": "dir/b.txt", "group": "attempt-x"},
			},
		})
	}))
	defer srv.Close()
	c := New(srv.URL, "", "")
	names, err := c.Transferred(context.Background(), "attempt-x")
	if err != nil {
		t.Fatalf("Transferred err=%v", err)
	}
	if gotGroup != "attempt-x" {
		t.Fatalf("group param = %q, want attempt-x", gotGroup)
	}
	if strings.Join(names, ",") != "dir/a.txt,dir/b.txt" {
		t.Fatalf("names = %v, want [dir/a.txt dir/b.txt]", names)
	}
}

// A move records a file under both its copy and delete passes, so core/transferred
// can return the same name twice in one group. The log should list each file once.
func TestTransferredDedupesRepeatedNames(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/core/transferred" {
			http.NotFound(w, r)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"transferred": []map[string]any{
				{"name": "test1.txt", "group": "attempt-x"},
				{"name": "test1.txt", "group": "attempt-x"},
			},
		})
	}))
	defer srv.Close()
	c := New(srv.URL, "", "")
	names, err := c.Transferred(context.Background(), "attempt-x")
	if err != nil {
		t.Fatalf("Transferred err=%v", err)
	}
	if strings.Join(names, ",") != "test1.txt" {
		t.Fatalf("names = %v, want [test1.txt] (duplicates collapsed)", names)
	}
}

// A single directory holding millions of entries takes far longer than the
// shared HTTP client's 30s timeout. Listing must be bounded by the caller's
// context instead, because the scan passes its own (much longer) budget: a
// client-level timeout would cut the call at 30s with "Client.Timeout
// exceeded while awaiting headers", which is exactly the failure reported on
// huge directories. A client timeout far shorter than the response delay
// proves which bound is in force.
func TestListCallsAreBoundedByContextNotClientTimeout(t *testing.T) {
	const delay = 80 * time.Millisecond
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(delay)
		switch r.URL.Path {
		case "/operations/list":
			_, _ = w.Write([]byte(`{"list":[{"Path":"a","Name":"a","IsDir":true},{"Path":"f","Name":"f"}]}`))
		case "/operations/stat":
			_, _ = w.Write([]byte(`{"item":{"Path":"a","Name":"a","IsDir":true}}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	calls := map[string]func(context.Context, *Client) error{
		"ListTopLevel": func(ctx context.Context, c *Client) error {
			_, err := c.ListTopLevel(ctx, "src:", "")
			return err
		},
		"Stat": func(ctx context.Context, c *Client) error {
			_, err := c.Stat(ctx, "src:", "a")
			return err
		},
	}
	for name, call := range calls {
		t.Run(name, func(t *testing.T) {
			c := New(srv.URL, "", "")
			c.HTTPClient.Timeout = 10 * time.Millisecond
			if err := call(context.Background(), c); err != nil {
				t.Fatalf("%s bounded by the client timeout: %v", name, err)
			}
		})
	}
}

// The caller's context must still be able to stop the same calls, so dropping
// the HTTP client timeout does not leave a slow listing unbounded.
func TestListCallsHonourContextDeadline(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(200 * time.Millisecond)
		_, _ = w.Write([]byte(`{"list":[]}`))
	}))
	defer srv.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	_, err := New(srv.URL, "", "").ListTopLevel(ctx, "src:", "")
	if err == nil {
		t.Fatal("ListTopLevel ignored the context deadline")
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("ListTopLevel error = %v, want context.DeadlineExceeded", err)
	}
}
