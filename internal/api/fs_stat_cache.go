package api

import (
	"context"
	"sync"
	"time"

	"golang.org/x/sync/singleflight"
)

// fsStatCacheTTL bounds how stale a cached path probe may be. The path picker
// is the root fix for the storm (in-flight dedupe + abort); this cache only
// exists so traffic that bypasses the picker (a second tab, a script, a direct
// curl) still collapses onto one Agent stat per path. Two seconds keeps a
// freshly created path from looking missing for long.
const fsStatCacheTTL = 2 * time.Second

// fsStatResult is a normalized probe outcome, independent of the route that
// produced it. A usable answer is either present (with IsDir) or absent; an
// unknown probe is returned as an error and never cached.
type fsStatResult struct {
	exists bool
	isDir  bool
}

// fsStatKey identifies a probe result. The selected worker is part of the
// identity: the same fs/path can route to another worker (region change) and
// answer differently, so a worker-less key could serve a stale miss.
type fsStatKey struct {
	workerID   string
	route      string // "local" | "rclone"
	statFS     string
	statRemote string
}

func (k fsStatKey) string() string {
	return k.workerID + "\x00" + k.route + "\x00" + k.statFS + "\x00" + k.statRemote
}

type fsStatCacheEntry struct {
	result  fsStatResult
	expires time.Time
}

// fsStatCache coalesces concurrent identical probes and serves repeats from a
// short TTL. It wraps only the post-routing probe; the route decision and the
// access checks still run on every request.
type fsStatCache struct {
	mu      sync.Mutex
	entries map[fsStatKey]fsStatCacheEntry
	group   singleflight.Group
	ttl     time.Duration
	now     func() time.Time // injectable for tests
}

func newFsStatCache() *fsStatCache {
	return &fsStatCache{ttl: fsStatCacheTTL, now: time.Now}
}

// load returns the cached result for key, or runs fetch once for all waiters.
// An error from fetch (an unknown probe) is returned but never cached, so a
// transient failure does not pin the path as missing until the TTL lapses.
func (c *fsStatCache) load(ctx context.Context, key fsStatKey, fetch func(context.Context) (fsStatResult, error)) (fsStatResult, error) {
	now := c.now()
	c.mu.Lock()
	if entry, ok := c.entries[key]; ok && now.Before(entry.expires) {
		result := entry.result
		c.mu.Unlock()
		return result, nil
	}
	c.mu.Unlock()

	result := c.group.DoChan(key.string(), func() (any, error) {
		// Another waiter may have filled the cache while this caller queued.
		c.mu.Lock()
		if entry, ok := c.entries[key]; ok && c.now().Before(entry.expires) {
			result := entry.result
			c.mu.Unlock()
			return result, nil
		}
		c.mu.Unlock()

		// The shared fetch must not inherit one caller's cancellation: a tab
		// closing would fail every coalesced waiter.
		probeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), fsStatProbeBudget)
		defer cancel()
		result, err := fetch(probeCtx)
		if err != nil {
			return nil, err
		}
		now := c.now()
		c.mu.Lock()
		if c.entries == nil {
			c.entries = make(map[fsStatKey]fsStatCacheEntry)
		}
		c.entries[key] = fsStatCacheEntry{result: result, expires: now.Add(c.ttl)}
		for k, entry := range c.entries {
			if !now.Before(entry.expires) {
				delete(c.entries, k)
			}
		}
		c.mu.Unlock()
		return result, nil
	})
	// DoChan lets a waiter leave when its own request is canceled; the shared
	// fetch keeps running with its own budget so the remaining waiters (and the
	// cache) still get an answer.
	select {
	case <-ctx.Done():
		return fsStatResult{}, ctx.Err()
	case outcome := <-result:
		if outcome.Err != nil {
			return fsStatResult{}, outcome.Err
		}
		return outcome.Val.(fsStatResult), nil
	}
}
