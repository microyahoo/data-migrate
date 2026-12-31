package api

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestFsStatCacheWaitersStopWhenTheirRequestIsCanceled(t *testing.T) {
	cache := newFsStatCache()
	key := fsStatKey{workerID: "w", route: "rclone", statFS: "fs:", statRemote: "/cancel"}
	release := make(chan struct{})
	defer close(release)
	started := make(chan struct{})
	var once sync.Once
	fetch := func(context.Context) (fsStatResult, error) {
		once.Do(func() { close(started) })
		<-release
		return fsStatResult{exists: true}, nil
	}

	// One caller starts the shared fetch.
	go func() {
		_, _ = cache.load(context.Background(), key, fetch)
	}()
	<-started

	// A second caller waits on the same probe but cancels its own request; it
	// must return promptly instead of blocking until the shared fetch finishes.
	waiting, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		_, err := cache.load(waiting, key, fetch)
		done <- err
	}()
	cancel()

	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("canceled waiter err = %v, want context.Canceled", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("waiter blocked after its request was canceled")
	}
}

// TestFsStatCacheKeepsANegativeResultForTheTTL pins the known cost of the TTL:
// a path created just after a miss is reported missing for up to ttl. The
// picker fix removes duplicate requests, so this window only affects traffic
// that still reaches the server; the test keeps that trade-off explicit.
func TestFsStatCacheKeepsANegativeResultForTheTTL(t *testing.T) {
	clock := time.Unix(1000, 0)
	cache := newFsStatCache()
	cache.now = func() time.Time { return clock }
	key := fsStatKey{workerID: "w", route: "local", statFS: "fs:", statRemote: "/new"}

	var calls int32
	fetch := func(context.Context) (fsStatResult, error) {
		if atomic.AddInt32(&calls, 1) == 1 {
			return fsStatResult{exists: false}, nil
		}
		return fsStatResult{exists: true, isDir: true}, nil
	}

	got, err := cache.load(context.Background(), key, fetch)
	if err != nil || got.exists {
		t.Fatalf("first load = %+v, %v; want a miss", got, err)
	}
	// The directory is created here; within the TTL the cache still answers the
	// stale miss and does not re-probe.
	got, err = cache.load(context.Background(), key, fetch)
	if err != nil || got.exists {
		t.Fatalf("load inside TTL = %+v, %v; want the cached miss", got, err)
	}
	if calls != 1 {
		t.Fatalf("fetch calls = %d, want 1 inside the TTL", calls)
	}
	clock = clock.Add(fsStatCacheTTL + time.Millisecond)
	got, err = cache.load(context.Background(), key, fetch)
	if err != nil || !got.exists || !got.isDir {
		t.Fatalf("load after TTL = %+v, %v; want the fresh present result", got, err)
	}
	if calls != 2 {
		t.Fatalf("fetch calls = %d, want 2 after the TTL", calls)
	}
}

func TestFsStatCacheServesRepeatsWithinTTL(t *testing.T) {
	clock := time.Unix(1000, 0)
	cache := newFsStatCache()
	cache.now = func() time.Time { return clock }
	key := fsStatKey{workerID: "w", route: "local", statFS: "fs:", statRemote: "/a"}
	var calls int32
	fetch := func(context.Context) (fsStatResult, error) {
		atomic.AddInt32(&calls, 1)
		return fsStatResult{exists: true, isDir: true}, nil
	}

	for i := 0; i < 3; i++ {
		got, err := cache.load(context.Background(), key, fetch)
		if err != nil || !got.exists || !got.isDir {
			t.Fatalf("load %d = %+v, %v", i, got, err)
		}
	}
	if calls != 1 {
		t.Fatalf("fetch calls = %d, want 1 within TTL", calls)
	}

	clock = clock.Add(fsStatCacheTTL + time.Millisecond)
	if _, err := cache.load(context.Background(), key, fetch); err != nil {
		t.Fatal(err)
	}
	if calls != 2 {
		t.Fatalf("fetch calls = %d, want 2 after TTL expiry", calls)
	}
}

func TestFsStatCacheCoalescesConcurrentFetch(t *testing.T) {
	cache := newFsStatCache()
	key := fsStatKey{workerID: "w", route: "rclone", statFS: "fs:", statRemote: "/b"}
	var calls int32
	release := make(chan struct{})
	fetch := func(context.Context) (fsStatResult, error) {
		atomic.AddInt32(&calls, 1)
		<-release
		return fsStatResult{exists: false}, nil
	}

	var wg sync.WaitGroup
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, err := cache.load(context.Background(), key, fetch); err != nil {
				t.Errorf("load: %v", err)
			}
		}()
	}
	// Let the goroutines pile onto the singleflight, then release.
	time.Sleep(20 * time.Millisecond)
	close(release)
	wg.Wait()
	if calls != 1 {
		t.Fatalf("fetch calls = %d, want 1 (singleflight)", calls)
	}
}

func TestFsStatCacheDoesNotCacheUnknown(t *testing.T) {
	cache := newFsStatCache()
	key := fsStatKey{workerID: "w", route: "local", statFS: "fs:", statRemote: "/c"}
	var calls int32
	unknown := errors.New("probe unknown")
	fetch := func(context.Context) (fsStatResult, error) {
		if atomic.AddInt32(&calls, 1) == 1 {
			return fsStatResult{}, unknown
		}
		return fsStatResult{exists: true, isDir: false}, nil
	}

	if _, err := cache.load(context.Background(), key, fetch); !errors.Is(err, unknown) {
		t.Fatalf("first load err = %v, want unknown", err)
	}
	// The unknown probe must not be cached: the next load re-fetches and now
	// observes the recovered present result.
	got, err := cache.load(context.Background(), key, fetch)
	if err != nil || !got.exists {
		t.Fatalf("second load = %+v, %v; want present", got, err)
	}
	if calls != 2 {
		t.Fatalf("fetch calls = %d, want 2 (unknown not cached)", calls)
	}
}

func TestFsStatCacheKeySeparatesWorkerAndRoute(t *testing.T) {
	cache := newFsStatCache()
	var calls int32
	fetch := func(context.Context) (fsStatResult, error) {
		atomic.AddInt32(&calls, 1)
		return fsStatResult{exists: true}, nil
	}
	base := fsStatKey{workerID: "w1", route: "local", statFS: "fs:", statRemote: "/x"}
	otherWorker := base
	otherWorker.workerID = "w2"
	otherRoute := base
	otherRoute.route = "rclone"
	for _, k := range []fsStatKey{base, otherWorker, otherRoute} {
		if _, err := cache.load(context.Background(), k, fetch); err != nil {
			t.Fatal(err)
		}
	}
	if calls != 3 {
		t.Fatalf("fetch calls = %d, want 3 (distinct worker/route keys)", calls)
	}
}
