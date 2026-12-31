// Package diff defines the per-file Baseline snapshot used to record
// the last known-good state of a Task's files.
package diff

import "time"

// Baseline is the last known-good state of one file on both sides,
// recorded after a successful sync so future scans can tell which
// side (if any) changed since then.
type Baseline struct {
	Path         string
	SideASize    int64
	SideAModTime time.Time
	SideBSize    int64
	SideBModTime time.Time
}
