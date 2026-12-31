package api

import (
	"testing"
	"time"

	"github.com/microyahoo/dataflux/internal/observability"
	"github.com/microyahoo/dataflux/internal/store"
)

func TestBusinessFailurePhase(t *testing.T) {
	now := time.Now()
	for _, scenario := range []struct {
		name, phase, checkpoint, want string
		started                       *time.Time
		evaluated                     time.Time
	}{
		{"importing checkpoint", "running", "importing", "transferring", &now, now},
		{"current verifying", "running", "verifying", "verifying", &now, now.Add(time.Second)},
		{"current transferring", "running", "transferring", "transferring", &now, now.Add(time.Second)},
		{"old running interval", "running", "verifying", "transferring", &now, now.Add(-time.Second)},
		{"missing checkpoint", "running", "", "transferring", &now, time.Time{}},
		{"unknown phase start", "running", "verifying", "transferring", nil, now},
		{"import failure", "importing", "verifying", "importing", &now, now},
		{"cancel failure", "canceling", "transferring", "canceling", &now, now},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			execution := store.BusinessObservation{Phase: scenario.phase, PhaseStartedAt: scenario.started, Checkpoint: observability.ExecutionCheckpoint{Phase: scenario.checkpoint, LastEvaluatedAt: scenario.evaluated}}
			if got := businessFailurePhase(execution); got != scenario.want {
				t.Fatalf("phase=%s, want %s", got, scenario.want)
			}
		})
	}
}
