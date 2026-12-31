package faultinject

import (
	"context"
	"errors"
	"testing"
)

func TestControllerInjectsConfiguredNumberOfFailures(t *testing.T) {
	controller := New()
	controller.Arm(AgentIntentBeforeCommit, 2, errors.New("disk unavailable"))
	for i := 0; i < 3; i++ {
		err := controller.Hit(context.Background(), AgentIntentBeforeCommit)
		if i < 2 && !errors.Is(err, ErrInjected) {
			t.Fatalf("hit %d error = %v, want injected fault", i, err)
		}
		if i == 2 && err != nil {
			t.Fatalf("hit %d error = %v, want nil", i, err)
		}
	}
	if got := controller.HitCount(AgentIntentBeforeCommit); got != 3 {
		t.Fatalf("hit count = %d, want 3", got)
	}
}

func TestNoopNeverFails(t *testing.T) {
	if err := (Noop{}).Hit(context.Background(), ServerLeaseAfterAcquire); err != nil {
		t.Fatalf("Noop.Hit: %v", err)
	}
}
