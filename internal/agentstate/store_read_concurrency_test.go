package agentstate

import (
	"context"
	"path/filepath"
	"testing"
	"time"
)

// The heartbeat path runs on the dedicated read connection so a long write
// transaction on the single writer connection cannot block it. These cover
// every read used by the heartbeat's state/Degraded checks.
func TestHeartbeatReadsDoNotWaitForTheWriterConnection(t *testing.T) {
	tests := []struct {
		name string
		read func(context.Context, *Store) error
	}{
		{"EventSummary", func(ctx context.Context, st *Store) error {
			_, _, err := st.EventSummary(ctx, "epoch-read")
			return err
		}},
		{"StateSummary", func(ctx context.Context, st *Store) error {
			_, err := st.StateSummary(ctx, "epoch-summary")
			return err
		}},
		{"DurableUsage", func(ctx context.Context, st *Store) error {
			_, _, err := st.DurableUsage(ctx)
			return err
		}},
		{"ResultUsage", func(ctx context.Context, st *Store) error {
			_, _, err := st.ResultUsage(ctx)
			return err
		}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			st, err := Open(filepath.Join(t.TempDir(), "agent.db"))
			if err != nil {
				t.Fatal(err)
			}
			defer st.Close()

			// Hold the only writer connection for the duration of the assertion.
			tx, err := st.db.Begin()
			if err != nil {
				t.Fatal(err)
			}
			defer tx.Rollback()

			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()

			started := time.Now()
			if err := tc.read(ctx, st); err != nil {
				t.Fatalf("%s blocked behind the writer connection: %v", tc.name, err)
			}
			if elapsed := time.Since(started); elapsed > 300*time.Millisecond {
				t.Fatalf("%s took %s while the writer was busy", tc.name, elapsed)
			}
		})
	}
}
