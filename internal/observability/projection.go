package observability

import (
	"context"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

// ProjectionPollInterval is how often the leader polls the observation
// projector. The deferred-collection grace is derived from it so log-level
// policy cannot drift from the projector cadence.
const ProjectionPollInterval = time.Second

// ProjectionDeferredGrace is the oldest pending age a behind projection may
// have before it is reported as a failure rather than a deferred sample.
const ProjectionDeferredGrace = 10 * ProjectionPollInterval

type ProjectionStatus struct {
	Pending, Quarantined, OldestSeconds, LastSuccess float64
	Processed                                        int
}

type Projection struct {
	mu         sync.Mutex
	busy       sync.Mutex
	ctx        context.Context
	cancel     context.CancelFunc
	generation uint64
	status     ProjectionStatus
	errors     uint64
}

var projectionDescriptions = map[string]*prometheus.Desc{
	"enabled":      prometheus.NewDesc("dataflux_observation_projection_enabled", "Whether this leader runs the lifecycle projector.", nil, nil),
	"last_success": prometheus.NewDesc("dataflux_observation_projection_last_success_timestamp_seconds", "Last successfully committed projection batch, including empty batches.", nil, nil),
	"pending":      prometheus.NewDesc("dataflux_observation_events_pending", "Visible unprocessed lifecycle events, including blocked and quarantined events.", nil, nil),
	"oldest":       prometheus.NewDesc("dataflux_observation_events_oldest_pending_age_seconds", "Age of the oldest visible unprocessed lifecycle event.", nil, nil),
	"quarantined":  prometheus.NewDesc("dataflux_observation_events_quarantined", "Unprocessed lifecycle events requiring operator repair.", nil, nil),
	"errors":       prometheus.NewDesc("dataflux_observation_projection_errors_total", "Failed projection batches in this process.", nil, nil),
}

// Start runs source on every poll and records its outcome. busy, when not nil,
// reports whether an error means "another instance held the lock" rather than a
// failed batch: that is normal contention and is neither counted as a failure
// nor allowed to move the error gauge.
func (projection *Projection) Start(parent context.Context, source func(context.Context) (ProjectionStatus, error), busy func(error) bool) {
	projection.mu.Lock()
	projection.stopLocked()
	projection.ctx, projection.cancel = context.WithCancel(parent)
	active, generation := projection.ctx, projection.generation
	projection.mu.Unlock()
	go poll(active, ProjectionPollInterval, func() {
		if !projection.busy.TryLock() {
			return
		}
		defer projection.busy.Unlock()
		for batch := 0; batch < 10 && active.Err() == nil; batch++ {
			limited, cancel := context.WithTimeout(active, 2*time.Second)
			status, err := source(limited)
			cancel()
			// A busy return is not a failed batch, but it carries a zero status:
			// writing it would wipe the last real reading (pending=0,
			// last_success=0 disables the staleness alerts). Skip both.
			contended := err != nil && busy != nil && busy(err)
			projection.mu.Lock()
			if generation != projection.generation || active.Err() != nil {
				projection.mu.Unlock()
				return
			}
			switch {
			case contended:
			case err != nil:
				projection.errors++
			default:
				projection.status = status
			}
			projection.mu.Unlock()
			if err != nil || status.Pending == 0 || status.Processed == 0 {
				return
			}
		}
	})
}

func (projection *Projection) stopLocked() {
	if projection.cancel != nil {
		projection.cancel()
	}
	projection.generation++
	projection.status = ProjectionStatus{}
}

func (projection *Projection) Stop() {
	projection.mu.Lock()
	defer projection.mu.Unlock()
	projection.stopLocked()
}

func (projection *Projection) Describe(descriptions chan<- *prometheus.Desc) {
	for _, description := range projectionDescriptions {
		descriptions <- description
	}
}

func (projection *Projection) Collect(metrics chan<- prometheus.Metric) {
	projection.mu.Lock()
	status, errors := projection.status, projection.errors
	enabled := projection.ctx != nil && projection.ctx.Err() == nil
	projection.mu.Unlock()
	metrics <- prometheus.MustNewConstMetric(projectionDescriptions["enabled"], prometheus.GaugeValue, boolValue(enabled))
	metrics <- prometheus.MustNewConstMetric(projectionDescriptions["errors"], prometheus.CounterValue, float64(errors))
	if !enabled {
		status = ProjectionStatus{}
	}
	for name, value := range map[string]float64{"last_success": status.LastSuccess, "pending": status.Pending, "oldest": status.OldestSeconds, "quarantined": status.Quarantined} {
		metrics <- prometheus.MustNewConstMetric(projectionDescriptions[name], prometheus.GaugeValue, value)
	}
}
