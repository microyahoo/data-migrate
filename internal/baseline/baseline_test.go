package baseline

import (
	"context"
	"errors"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

func TestMemoryLockBusyWrapsErrLockBusy(t *testing.T) {
	m := NewMemory()
	unlock, err := m.Lock(context.Background(), "task-1", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := m.Lock(context.Background(), "task-1", time.Minute); !errors.Is(err, ErrLockBusy) {
		t.Fatalf("second Lock error = %v, want ErrLockBusy", err)
	}
	// A different key is independent.
	unlockOther, err := m.Lock(context.Background(), "task-2", time.Minute)
	if err != nil {
		t.Fatalf("unrelated lock failed: %v", err)
	}
	unlockOther()
	unlock()
	// Releasing twice is safe and does not affect another holder.
	if _, err := m.Lock(context.Background(), "task-1", time.Minute); err != nil {
		t.Fatalf("re-acquire after unlock: %v", err)
	}
	unlock()
}

func TestMemoryLeaseRenewKeepsOwnershipAndReleaseIsIdempotent(t *testing.T) {
	m := NewMemory()
	lease, err := m.LockLease(context.Background(), "task-1", 20*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := m.LockLease(context.Background(), "task-1", 20*time.Millisecond); !errors.Is(err, ErrLockBusy) {
		t.Fatalf("contending LockLease error = %v, want ErrLockBusy", err)
	}
	time.Sleep(30 * time.Millisecond)
	if err := lease.Renew(context.Background()); err != nil {
		t.Fatalf("memory lease must not expire: %v", err)
	}
	if err := lease.Release(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := lease.Release(context.Background()); err != nil {
		t.Fatalf("second Release should be a no-op: %v", err)
	}
	second, err := m.LockLease(context.Background(), "task-1", 20*time.Millisecond)
	if err != nil {
		t.Fatalf("re-acquire after release: %v", err)
	}
	_ = second.Release(context.Background())
}

// TestRedisLeaseOwnerChecked exercises the Redis compare-and-delete/renew
// scripts against a real Redis when DATAFLUX_TEST_REDIS_ADDR is set (for
// example 127.0.0.1:6379 from the local docker container).
func TestRedisLeaseOwnerChecked(t *testing.T) {
	addr := os.Getenv("DATAFLUX_TEST_REDIS_ADDR")
	if addr == "" {
		t.Skip("DATAFLUX_TEST_REDIS_ADDR is not set")
	}
	rdb := redis.NewClient(&redis.Options{Addr: addr})
	defer rdb.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	r := NewRedis(rdb)

	key := fmt.Sprintf("owner-check-%d", time.Now().UnixNano())
	defer rdb.Del(context.Background(), leaseLockKey(key))

	first, err := r.LockLease(ctx, key, 40*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	// Contention is classified as busy, not a backend failure.
	if _, err := r.LockLease(ctx, key, time.Second); !errors.Is(err, ErrLockBusy) {
		t.Fatalf("contending LockLease error = %v, want ErrLockBusy", err)
	}
	// Renewal extends this owner's TTL.
	tokenBefore, err := rdb.Get(ctx, leaseLockKey(key)).Result()
	if err != nil || tokenBefore == "" || tokenBefore == "1" {
		t.Fatalf("lock value = %q, err=%v; want a random owner token, not the legacy '1'", tokenBefore, err)
	}
	if err := first.Renew(ctx); err != nil {
		t.Fatalf("owner renew: %v", err)
	}
	if ttl := rdb.PTTL(ctx, leaseLockKey(key)).Val(); ttl <= 30*time.Millisecond {
		t.Fatalf("renew did not extend TTL: %v", ttl)
	}

	// Simulate a stalled holder whose lease expired and was re-acquired by
	// someone else: overwrite the key with a different owner.
	if err := rdb.Set(ctx, leaseLockKey(key), "new-owner", time.Minute).Err(); err != nil {
		t.Fatal(err)
	}
	if err := first.Renew(ctx); !errors.Is(err, ErrLockLost) {
		t.Fatalf("renew after takeover = %v, want ErrLockLost", err)
	}
	// The old holder must not delete the new owner's lock.
	if err := first.Release(ctx); err != nil {
		t.Fatalf("release after takeover: %v", err)
	}
	if got, err := rdb.Get(ctx, leaseLockKey(key)).Result(); err != nil || got != "new-owner" {
		t.Fatalf("old owner released a newer holder's lock: value=%q err=%v", got, err)
	}
	if err := rdb.Del(ctx, leaseLockKey(key)).Err(); err != nil {
		t.Fatal(err)
	}

	// A genuinely expired lease that nobody re-acquired must fail Renew with
	// ErrLockLost and Release must not resurrect or remove anything.
	expiring, err := r.LockLease(ctx, key, 30*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	time.Sleep(60 * time.Millisecond)
	if err := expiring.Renew(ctx); !errors.Is(err, ErrLockLost) {
		t.Fatalf("renew after expiry = %v, want ErrLockLost", err)
	}
	if err := expiring.Release(ctx); err != nil {
		t.Fatalf("release after expiry: %v", err)
	}
	if exists, err := rdb.Exists(ctx, leaseLockKey(key)).Result(); err != nil || exists != 0 {
		t.Fatalf("key after expired release exists=%d err=%v", exists, err)
	}
}

// TestRedisLeaseKeyNamespaceIsSeparateFromScanLocks pins the key layout: Lock
// (task scan) keeps dm:lock:scan:{taskID}, while LockLease (renewable named
// leases such as the API's remote-binding lock) uses dm:lock:lease:{name}. A
// lease named like a task ID must not look like a scan lock in Redis, and
// holding one must not block the other.
func TestRedisLeaseKeyNamespaceIsSeparateFromScanLocks(t *testing.T) {
	addr := os.Getenv("DATAFLUX_TEST_REDIS_ADDR")
	if addr == "" {
		t.Skip("DATAFLUX_TEST_REDIS_ADDR is not set")
	}
	rdb := redis.NewClient(&redis.Options{Addr: addr})
	defer rdb.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	r := NewRedis(rdb)

	name := fmt.Sprintf("remote-bindings-%d", time.Now().UnixNano())
	scanKey, leaseKey := scanLockKey(name), leaseLockKey(name)
	if scanKey != "dm:lock:scan:"+name || leaseKey != "dm:lock:lease:"+name {
		t.Fatalf("lock keys = %q, %q; want dm:lock:scan:/dm:lock:lease: prefixes", scanKey, leaseKey)
	}
	defer rdb.Del(context.Background(), scanKey, leaseKey)

	lease, err := r.LockLease(ctx, name, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if exists, err := rdb.Exists(ctx, leaseKey).Result(); err != nil || exists != 1 {
		t.Fatalf("lease key %s exists=%d err=%v", leaseKey, exists, err)
	}
	if exists, err := rdb.Exists(ctx, scanKey).Result(); err != nil || exists != 0 {
		t.Fatalf("LockLease created scan key %s: exists=%d err=%v", scanKey, exists, err)
	}
	// The same name under the other namespace is independent.
	scan, err := r.Lock(ctx, name, time.Minute)
	if err != nil {
		t.Fatalf("scan Lock with the same name was blocked by the lease: %v", err)
	}
	if exists, err := rdb.Exists(ctx, scanKey).Result(); err != nil || exists != 1 {
		t.Fatalf("scan key %s exists=%d err=%v", scanKey, exists, err)
	}
	if err := lease.Release(ctx); err != nil {
		t.Fatal(err)
	}
	if exists, err := rdb.Exists(ctx, scanKey).Result(); err != nil || exists != 1 {
		t.Fatalf("releasing the lease removed the scan lock: exists=%d err=%v", exists, err)
	}
	scan()
}

// TestRedisLockBackendFailureIsNotBusy ensures a dead Redis is reported as a
// backend failure, never as lock contention (API maps it to 503, not 409).
func TestRedisLockBackendFailureIsNotBusy(t *testing.T) {
	rdb := redis.NewClient(&redis.Options{Addr: "127.0.0.1:1", MaxRetries: -1, DialTimeout: 100 * time.Millisecond})
	defer rdb.Close()
	r := NewRedis(rdb)
	_, err := r.LockLease(context.Background(), "task-dead", time.Second)
	if err == nil || errors.Is(err, ErrLockBusy) {
		t.Fatalf("dead backend error = %v, want non-busy failure", err)
	}
}
