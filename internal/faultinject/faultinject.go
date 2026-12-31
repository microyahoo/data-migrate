// Package faultinject provides deterministic failure points for control-plane
// recovery tests. Production code uses Noop; tests explicitly arm a Controller.
package faultinject

import (
	"context"
	"errors"
	"fmt"
	"sync"
)

type Point string

const (
	AgentCommandReceiptBeforeCommit        Point = "agent.command_receipt.before_commit"
	AgentIntentBeforeCommit                Point = "agent.intent.before_commit"
	AgentRcloneAcceptedBeforeJobIDPersist  Point = "agent.rclone.accepted_before_job_id_persist"
	AgentJobIDBeforeCommit                 Point = "agent.job_id.before_commit"
	AgentDurableEventBeforeCommit          Point = "agent.durable_event.before_commit"
	ServerAssignmentBeforeCommit           Point = "server.assignment.before_commit"
	ServerDurableEventBeforeCommit         Point = "server.durable_event.before_commit"
	ServerDurableEventAfterCommitBeforeAck Point = "server.durable_event.after_commit_before_ack"
	ServerCommandAfterCommitBeforeSend     Point = "server.command.after_commit_before_send"
	ServerLeaseAfterAcquire                Point = "server.lease.after_acquire"
)

var ErrInjected = errors.New("injected fault")

type Injector interface {
	Hit(context.Context, Point) error
}

type Noop struct{}

func (Noop) Hit(context.Context, Point) error { return nil }

type plan struct {
	remaining int
	err       error
}

// Controller injects an error a fixed number of times and records hit counts.
// It is safe for concurrent test goroutines.
type Controller struct {
	mu    sync.Mutex
	plans map[Point]*plan
	hits  map[Point]int
}

func New() *Controller {
	return &Controller{
		plans: make(map[Point]*plan),
		hits:  make(map[Point]int),
	}
}

func (c *Controller) Arm(point Point, times int, err error) {
	if times < 1 {
		panic("fault injection count must be positive")
	}
	if err == nil {
		err = ErrInjected
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.plans[point] = &plan{remaining: times, err: err}
}

func (c *Controller) Hit(ctx context.Context, point Point) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.hits[point]++
	planned := c.plans[point]
	if planned == nil || planned.remaining == 0 {
		return nil
	}
	planned.remaining--
	return fmt.Errorf("%w at %s: %w", ErrInjected, point, planned.err)
}

func (c *Controller) HitCount(point Point) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.hits[point]
}
