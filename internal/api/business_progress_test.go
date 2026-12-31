package api

import "testing"

func TestObservedShardProgress(t *testing.T) {
	for _, test := range []struct {
		name, oldAttempt, attempt, oldState, state string
		oldBytes, bytes                            int64
		want                                       bool
	}{
		{"short first attempt", "", "first", "pending", "succeeded", 0, 100, true},
		{"retry succeeds", "first", "second", "failed", "succeeded", 100, 100, true},
		{"retry only", "first", "second", "failed", "running", 100, 120, false},
		{"retry fails", "first", "second", "failed", "failed", 100, 120, false},
		{"counter reset", "first", "first", "running", "running", 100, 0, false},
		{"bytes increase", "first", "first", "running", "running", 100, 120, true},
		{"repeated success", "first", "first", "succeeded", "succeeded", 100, 100, false},
		{"empty success", "", "first", "pending", "succeeded", 0, 0, true},
	} {
		t.Run(test.name, func(t *testing.T) {
			var zero int64
			shard := observedShard{attempt: test.attempt, state: test.state, bytes: test.bytes, oldAttempt: &test.oldAttempt, oldState: &test.oldState, oldBytes: &test.oldBytes, oldFiles: &zero, oldChecks: &zero}
			if got := shard.progressed(); got != test.want {
				t.Fatalf("progressed=%v want %v", got, test.want)
			}
		})
	}
	if !(observedShard{state: "succeeded", attempt: "new"}).progressed() {
		t.Fatal("new short shard completion ignored")
	}
	if (observedShard{state: "running", attempt: "new", bytes: 100}).progressed() {
		t.Fatal("new attempt baseline counted as progress")
	}
}
