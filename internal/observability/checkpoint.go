package observability

import "time"

type WorkObservation struct {
	Phase              string
	Observable         bool
	Progressed         bool
	DispatchWaiting    bool
	UnobservableReason string
}

type ExecutionCheckpoint struct {
	ManifestProduced    int
	ManifestLines       int
	ManifestVersion     string
	Phase               string
	Observable          bool
	NoProgressSeconds   float64
	UnobservableSeconds float64
	UnobservableReason  string
	LastEvaluatedAt     time.Time
	LeaseEpoch          uint64
}

func (previous ExecutionCheckpoint) Evaluate(now time.Time, leaseEpoch uint64, observation WorkObservation) ExecutionCheckpoint {
	next := previous
	next.Phase, next.Observable = observation.Phase, observation.Observable
	next.LastEvaluatedAt, next.LeaseEpoch = now, leaseEpoch
	interval := now.Sub(previous.LastEvaluatedAt)
	continuous := !previous.LastEvaluatedAt.IsZero() && previous.LeaseEpoch == leaseEpoch && interval > 0 && interval <= 30*time.Second
	if observation.Progressed {
		next.NoProgressSeconds = 0
	} else if continuous && previous.Observable && observation.Observable {
		next.NoProgressSeconds += interval.Seconds()
	}
	if observation.Observable || observation.DispatchWaiting || observation.UnobservableReason == "" {
		next.UnobservableReason, next.UnobservableSeconds = "", 0
	} else {
		next.UnobservableReason = observation.UnobservableReason
		if continuous && previous.UnobservableReason != "" {
			next.UnobservableSeconds += interval.Seconds()
		}
	}
	return next
}
