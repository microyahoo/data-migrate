package rcloneclient

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestAsyncCopyStopsOrphanJobWhenStartResponseIsUncertain(t *testing.T) {
	var stopped atomic.Bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/sync/copy":
			http.Error(w, "sync/copy exploded", http.StatusInternalServerError)
		case "/job/list":
			_, _ = io.WriteString(w, `{"jobids":[5],"runningIds":[5]}`)
		case "/job/status":
			_, _ = io.WriteString(w, `{"id":5,"group":"attempt-orphan","finished":false}`)
		case "/job/stop":
			stopped.Store(true)
			_, _ = io.WriteString(w, `{}`)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	c := New(srv.URL, "", "")
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	_, err := c.AsyncCopy(ctx, "/src", "/dst", "", "attempt-orphan", JobConfig{Files: []string{"a"}})
	if err == nil {
		t.Fatal("AsyncCopy returned nil error for a failed start response")
	}
	if !strings.Contains(err.Error(), "sync/copy") {
		t.Fatalf("AsyncCopy error = %v, want the original sync/copy failure", err)
	}
	if !stopped.Load() {
		t.Fatal("orphan job in the attempt group was not stopped")
	}
}

func TestIndependentStartsLeaveUncertainJobsForRecovery(t *testing.T) {
	for _, endpoint := range []string{"sync/copy", "sync/move", "operations/size"} {
		t.Run(endpoint, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != "/"+endpoint {
					t.Errorf("unexpected cleanup request %s", r.URL.Path)
				}
				http.Error(w, "start response lost", http.StatusInternalServerError)
			}))
			defer srv.Close()
			c := New(srv.URL, "", "")
			c.ExpectedExecuteID = "original-generation"
			var err error
			switch endpoint {
			case "sync/copy":
				_, err = c.AsyncCopy(t.Context(), "/src", "/dst", "", "attempt", JobConfig{})
			case "sync/move":
				_, err = c.AsyncMove(t.Context(), "/src", "/dst", "", "attempt", JobConfig{})
			case "operations/size":
				_, err = c.AsyncSize(t.Context(), "/src", "", "attempt", JobConfig{})
			}
			if err == nil || StartNotSubmitted(err) {
				t.Fatalf("expected uncertain submission, got %v", err)
			}
		})
	}
}

func TestAsyncCopyDoesNotStopAnythingWhenNoJobWasCreated(t *testing.T) {
	var stopped atomic.Bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/sync/copy":
			http.Error(w, "not created", http.StatusBadRequest)
		case "/job/list":
			_ = json.NewEncoder(w).Encode(JobList{JobIDs: nil})
		case "/job/stop":
			stopped.Store(true)
			_, _ = io.WriteString(w, `{}`)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	c := New(srv.URL, "", "")
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if _, err := c.AsyncCopy(ctx, "/src", "/dst", "", "attempt-no-job", JobConfig{Files: []string{"a"}}); err == nil {
		t.Fatal("AsyncCopy returned nil error for a failed start response")
	}
	if stopped.Load() {
		t.Fatal("job/stop must not be called when the group has no jobs")
	}
}

func TestJobsByGroupSkipsJobThatExpiredDuringTheScan(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/job/list":
			_, _ = io.WriteString(w, `{"jobids":[1,2]}`)
		case "/job/status":
			var params struct {
				JobID int64 `json:"jobid"`
			}
			_ = json.NewDecoder(r.Body).Decode(&params)
			if params.JobID == 1 {
				http.Error(w, "job not found", http.StatusInternalServerError)
				return
			}
			_, _ = io.WriteString(w, `{"id":2,"group":"attempt-race","finished":false}`)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	c := New(srv.URL, "", "")
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	jobs, err := c.JobsByGroup(ctx, "attempt-race")
	if err != nil {
		t.Fatalf("JobsByGroup aborted because one job expired: %v", err)
	}
	if len(jobs) != 1 || jobs[0].ID != 2 {
		t.Fatalf("JobsByGroup = %+v, want only job 2", jobs)
	}
}

func TestAsyncSizeStopsOrphanJobWhenStartResponseIsUncertain(t *testing.T) {
	var stopped atomic.Bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/operations/size":
			http.Error(w, "size exploded", http.StatusInternalServerError)
		case "/job/list":
			_, _ = io.WriteString(w, `{"jobids":[9],"runningIds":[9]}`)
		case "/job/status":
			_, _ = io.WriteString(w, `{"id":9,"group":"size-orphan","finished":false}`)
		case "/job/stop":
			stopped.Store(true)
			_, _ = io.WriteString(w, `{}`)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	c := New(srv.URL, "", "")
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if _, err := c.AsyncSize(ctx, "/src", "", "size-orphan", JobConfig{Files: []string{"a"}}); err == nil {
		t.Fatal("AsyncSize returned nil error for a failed start response")
	}
	if !stopped.Load() {
		t.Fatal("orphan operations/size job in the attempt group was not stopped")
	}
}

func TestStopUncertainJobGroupOnlyScansRunningJobs(t *testing.T) {
	var statusCalls atomic.Int32
	var stopped atomic.Bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/sync/copy":
			http.Error(w, "sync/copy exploded", http.StatusInternalServerError)
		case "/job/list":
			_, _ = io.WriteString(w, `{"jobids":[5,6],"runningIds":[6]}`)
		case "/job/status":
			statusCalls.Add(1)
			var params struct {
				JobID int64 `json:"jobid"`
			}
			_ = json.NewDecoder(r.Body).Decode(&params)
			if params.JobID == 6 {
				_, _ = io.WriteString(w, `{"id":6,"group":"attempt-running","finished":false}`)
				return
			}
			_, _ = io.WriteString(w, `{"id":5,"group":"other","finished":true}`)
		case "/job/stop":
			stopped.Store(true)
			_, _ = io.WriteString(w, `{}`)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	c := New(srv.URL, "", "")
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if _, err := c.AsyncCopy(ctx, "/src", "/dst", "", "attempt-running", JobConfig{Files: []string{"a"}}); err == nil {
		t.Fatal("AsyncCopy returned nil error for a failed start response")
	}
	if got := statusCalls.Load(); got != 1 {
		t.Fatalf("job/status probed %d jobs, want only the running one", got)
	}
	if !stopped.Load() {
		t.Fatal("running orphan job was not stopped")
	}
}
