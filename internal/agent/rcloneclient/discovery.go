package rcloneclient

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"
)

// A missing start response is reconciled against one generation-wide list.
// Keep the cursor across attempts. A group is unique only after the whole
// captured list has been checked.
type groupDiscovery struct {
	mu         sync.Mutex
	ids        []int64
	cursor     int
	matches    map[string]jobGroupMatch
	groupBytes int
	complete   time.Time
	nextBatch  time.Time
}

type jobGroupMatch struct {
	id        int64
	executeID string
	ambiguous bool
}

const (
	maxDiscoveryJobIDs     = 512 << 10
	maxDiscoveryGroupBytes = 16 << 20
)

var ErrDiscoveryPending = errors.New("rclone job discovery in progress")
var errDiscoveryLimit = errors.New("rclone job discovery limit exceeded")

func (c *Client) discoverGroup(ctx context.Context, group string) (*JobStatus, error) {
	d := &c.discovery
	if group == "" {
		return nil, errors.New("empty job group")
	}
	if !d.mu.TryLock() {
		return nil, ErrDiscoveryPending
	}
	defer d.mu.Unlock()
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if !d.complete.IsZero() && time.Since(d.complete) < 5*time.Second {
		match, err := d.lookup(group)
		if err != nil {
			return nil, err
		}
		// A positive cached match can become stale when rcd restarts or
		// expires a job. Check the live identity before callers journal it.
		var identity jobIdentity
		job := (*JobStatus)(&identity)
		if err := c.readJobStatus(ctx, match.ID, job, &identity); err != nil {
			d.complete = time.Time{}
			return nil, err
		}
		if job.ExecuteID != match.ExecuteID || job.Group != group {
			d.complete = time.Time{}
			return nil, fmt.Errorf("cached rclone job %d no longer belongs to group %q on generation %q", match.ID, group, match.ExecuteID)
		}
		return job, nil
	}
	if time.Now().Before(d.nextBatch) {
		return nil, ErrDiscoveryPending
	}
	d.nextBatch = time.Now().Add(time.Second)
	if d.ids == nil {
		d.matches = nil
		d.groupBytes = 0
		d.complete = time.Time{}
		list, err := c.ListJobs(ctx)
		if err != nil {
			return nil, err
		}
		d.ids = list.JobIDs
		d.cursor = 0
		d.matches = make(map[string]jobGroupMatch)
	}
	end := min(d.cursor+64, len(d.ids))
	for d.cursor < end {
		var identity jobIdentity
		job := (*JobStatus)(&identity)
		err := c.readJobStatus(ctx, d.ids[d.cursor], job, &identity)
		if err != nil && !errors.Is(err, ErrJobNotFound) {
			return nil, err
		}
		d.cursor++
		if err != nil || job.Group == "" {
			continue
		}
		if err := d.addMatch(job); err != nil {
			// An incomplete index cannot establish absence or uniqueness.
			d.ids = nil
			d.matches = nil
			d.groupBytes = 0
			c.logJobDiscoveryLimit(err)
			return nil, err
		}
	}
	if d.cursor != len(d.ids) {
		return nil, ErrDiscoveryPending
	}
	// Recheck generation before publishing the index. Watches re-read all
	// observations including finished results directly by id.
	if _, err := c.observeJobList(ctx, false); err != nil {
		return nil, err
	}
	d.ids = nil
	d.complete = time.Now()
	return d.lookup(group)
}

func (d *groupDiscovery) addMatch(job *JobStatus) error {
	group := job.Group
	if match, found := d.matches[group]; found {
		match.ambiguous = true
		d.matches[group] = match
		return nil
	}
	if d.groupBytes+len(group) > maxDiscoveryGroupBytes {
		return fmt.Errorf("%w: group names exceed %d bytes", errDiscoveryLimit, maxDiscoveryGroupBytes)
	}
	d.matches[group] = jobGroupMatch{id: job.ID, executeID: job.ExecuteID}
	d.groupBytes += len(group)
	return nil
}

func (d *groupDiscovery) lookup(group string) (*JobStatus, error) {
	job, ok := d.matches[group]
	if !ok {
		return nil, fmt.Errorf("%w: %s", ErrJobGroupNotFound, group)
	}
	if job.ambiguous {
		return nil, fmt.Errorf("%w: %s", ErrJobGroupAmbiguous, group)
	}
	return &JobStatus{ID: job.id, ExecuteID: job.executeID, Group: group}, nil
}
