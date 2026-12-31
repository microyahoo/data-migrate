package rcloneclient

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"
)

func TestAsyncCopyLogsRequestSummaryNotFullParams(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"jobid":7}`)
	}))
	defer srv.Close()

	core, logs := observer.New(zapcore.DebugLevel)
	c := New(srv.URL, "", "", WithLogger(zap.New(core)))

	files := make([]string, 10)
	for i := range files {
		files[i] = fmt.Sprintf("/training-pfs/private/data/f%d.pkl", i)
	}
	dirs := []string{"/training-pfs/private/data/d1", "/training-pfs/private/data/d2"}
	cfg := JobConfig{
		Files: files, Dirs: dirs,
		DryRun: true, Update: true, IgnoreExisting: true,
		Transfers: 4, BWLimit: "10M",
	}
	if _, err := c.AsyncCopy(context.Background(), "/training-pfs/private/data/", "dst:", "", "attempt-log", cfg); err != nil {
		t.Fatalf("AsyncCopy: %v", err)
	}

	entries := logs.FilterMessage("rcloneclient: sync/copy request").All()
	if len(entries) != 1 {
		t.Fatalf("sync/copy request log entries = %d, want 1", len(entries))
	}
	fields := entries[0].ContextMap()
	checks := map[string]string{
		"files": "10", "dirs": "2", "filter": "include",
		"src_fs": "/training-pfs/private/data/", "dst_fs": "dst:",
		"dry_run": "true", "update": "true", "ignore_existing": "true",
		"transfers": "4", "bw_limit": "10M",
	}
	for key, want := range checks {
		if got := fmt.Sprint(fields[key]); got != want {
			t.Fatalf("%s = %v, want %s", key, fields[key], want)
		}
	}
	sampleDirs, ok := fields["sample_dirs"].([]interface{})
	if !ok || len(sampleDirs) != 2 {
		t.Fatalf("sample_dirs = %v, want 2 entries", fields["sample_dirs"])
	}
	sampleFiles, ok := fields["sample_files"].([]interface{})
	if !ok || len(sampleFiles) != 3 {
		t.Fatalf("sample_files = %v, want 3 entries", fields["sample_files"])
	}
	for _, field := range entries[0].Context {
		if field.Key == "params" {
			t.Fatalf("full rclone params must not be logged: %v", field)
		}
	}
}

func TestAsyncCopyDoesNotEmitRequestLogWhenDebugDisabled(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"jobid":8}`)
	}))
	defer srv.Close()

	core, logs := observer.New(zapcore.InfoLevel)
	c := New(srv.URL, "", "", WithLogger(zap.New(core)))

	if _, err := c.AsyncCopy(context.Background(), "/src", "/dst", "", "attempt-log", JobConfig{Files: []string{"a", "b"}}); err != nil {
		t.Fatalf("AsyncCopy: %v", err)
	}
	if logs.Len() != 0 {
		t.Fatalf("info-level logger recorded %d entries, want 0: %v", logs.Len(), logs.All())
	}
}

func TestLogRequestSummaryUsesActualRequestFilter(t *testing.T) {
	core, logs := observer.New(zapcore.DebugLevel)
	c := New("http://unused", "", "", WithLogger(zap.New(core)))

	// AsyncSize never forwards FilesFromRaw; report the filter actually built.
	c.logRequestSummary(context.Background(), "operations/size", "fs:", "",
		JobConfig{FilesFromRaw: "/tmp/unused-list"},
		map[string]any{"IncludeRule": []string{"/a"}})

	entries := logs.FilterMessage("rcloneclient: operations/size request").All()
	if len(entries) != 1 {
		t.Fatalf("request log entries = %d, want 1", len(entries))
	}
	if got := fmt.Sprint(entries[0].ContextMap()["filter"]); got != "include" {
		t.Fatalf("filter = %v, want include (the request carried IncludeRule)", entries[0].ContextMap()["filter"])
	}
}
