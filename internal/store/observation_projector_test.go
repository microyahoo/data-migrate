package store

import (
	"testing"
	"time"
)

func TestObservationBehindErrorCollectionDeferred(t *testing.T) {
	grace := 10 * time.Second
	cases := []struct {
		name string
		err  ObservationBehindError
		want bool
	}{
		{"fresh backlog", ObservationBehindError{Pending: 2, OldestSeconds: 0.5, Grace: grace}, true},
		{"waiting or transient error is still fresh", ObservationBehindError{Pending: 2, Waiting: 1, Errored: 1, OldestSeconds: 0.5, Grace: grace}, true},
		{"quarantined event", ObservationBehindError{Pending: 1, Quarantined: 1, OldestSeconds: 0.1, Grace: grace}, false},
		{"stuck backlog", ObservationBehindError{Pending: 1, OldestSeconds: 60, Grace: grace}, false},
		{"threshold boundary", ObservationBehindError{Pending: 1, OldestSeconds: grace.Seconds(), Grace: grace}, false},
		{"missing grace", ObservationBehindError{Pending: 1, OldestSeconds: 0.1}, false},
		{"empty", ObservationBehindError{Grace: grace}, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := tc.err.CollectionDeferred(); got != tc.want {
				t.Fatalf("CollectionDeferred() = %t, want %t (%+v)", got, tc.want, tc.err)
			}
		})
	}
}
