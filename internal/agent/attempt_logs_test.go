package agent

import (
	"strings"
	"testing"
	"time"

	agentv1 "github.com/microyahoo/dataflux/gen/dataflux/agent/v1"
)

func TestAttemptLogsAreIsolatedIncrementalAndRedacted(t *testing.T) {
	logs, err := newAttemptLogStore(attemptLogConfig{Dir: t.TempDir(), MaxBytesPerLog: 16 << 10, MaxBytesTotal: 64 << 10})
	if err != nil {
		t.Fatal(err)
	}
	logs.append("attempt-a", "info", "copying", "password=super-secret", false)
	logs.append("attempt-a", "info", "copying", "second", false)
	logs.append("attempt-b", "info", "copying", "other-attempt", false)
	first, err := logs.query("attempt-a", "", 1, 16<<10)
	if err != nil {
		t.Fatal(err)
	}
	if len(first.Items) != 1 || strings.Contains(first.Items[0].Message, "super-secret") {
		t.Fatalf("first query = %#v", first.Items)
	}
	if !first.HasMore {
		t.Fatal("first page should have more")
	}
	second, err := logs.query("attempt-a", first.NextCursor, 10, 16<<10)
	if err != nil {
		t.Fatal(err)
	}
	if len(second.Items) != 1 || second.Items[0].Message != "second" {
		t.Fatalf("second query = %#v", second.Items)
	}
	if _, err := logs.query("../attempt-b", "", 10, 1024); err == nil {
		t.Fatal("path traversal attempt must fail")
	}
}

func TestAttemptLogMessagePreservesTerminalOutcomeWithProgress(t *testing.T) {
	progress := &agentv1.Progress{CompletedBytes: 42, CompletedFiles: 3}
	if got, want := attemptLogMessage("job_succeeded", progress, nil, nil), "job_succeeded; progress: bytes=42 files=3"; got != want {
		t.Fatalf("success message = %q, want %q", got, want)
	}
	detail := &agentv1.ErrorDetail{UserMessage: "工作节点操作失败。", TechnicalMessage: "permission denied"}
	if got, want := attemptLogMessage("job_failed", progress, detail, nil), "工作节点操作失败。: permission denied; progress: bytes=42 files=3"; got != want {
		t.Fatalf("failure message = %q, want %q", got, want)
	}
	if got, want := attemptLogMessage("job_running", progress, nil, nil), "progress: bytes=42 files=3"; got != want {
		t.Fatalf("running message = %q, want %q", got, want)
	}
	if got, want := attemptLogMessage("job_running", progress, nil, []string{"sub/a.txt", "sub/b.txt"}), "progress: bytes=42 files=3 current=[sub/a.txt, sub/b.txt]"; got != want {
		t.Fatalf("running message with files = %q, want %q", got, want)
	}
	if got, want := attemptLogMessage("job_succeeded", progress, nil, []string{"sub/a.txt", "sub/b.txt"}), "job_succeeded; progress: bytes=42 files=3 files=[sub/a.txt, sub/b.txt]"; got != want {
		t.Fatalf("success message with files = %q, want %q", got, want)
	}
}

func TestCapNamesTruncatesWithMoreMarker(t *testing.T) {
	if got := capNames([]string{"a", "b"}, 5); len(got) != 2 {
		t.Fatalf("short list should be unchanged: %v", got)
	}
	got := capNames([]string{"a", "b", "c", "d"}, 2)
	want := []string{"a", "b", "+2 more"}
	if strings.Join(got, ",") != strings.Join(want, ",") {
		t.Fatalf("capNames = %v, want %v", got, want)
	}
}

func TestAttemptLogsRetainActiveFilesAtWorkerCap(t *testing.T) {
	logs, err := newAttemptLogStore(attemptLogConfig{Dir: t.TempDir(), MaxBytesPerLog: 1024, MaxBytesTotal: 300, Retention: time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	logs.setActive("attempt-a", true)
	logs.append("attempt-a", "info", "copying", strings.Repeat("a", 40), false)
	logs.setActive("attempt-b", true)
	logs.append("attempt-b", "info", "copying", strings.Repeat("b", 40), false)
	result, err := logs.query("attempt-a", "", 10, 1024)
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Items) != 1 {
		t.Fatalf("active log was evicted at worker cap: %#v", result)
	}
	logs.append("attempt-b", "info", "copying", strings.Repeat("b", 900), false)
	truncated, err := logs.query("attempt-b", "", 10, 1024)
	if err != nil {
		t.Fatal(err)
	}
	if !truncated.Truncated {
		t.Fatal("capacity-limited attempt must report truncated")
	}
}
