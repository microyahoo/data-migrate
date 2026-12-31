// Package baseline manages per-task file baselines used by the diff
// engine. In production, use NewRedis so baselines are shared across
// multiple control-plane instances and survive restarts. NewMemory is
// available for development / single-node deployments.
package baseline

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/microyahoo/dataflux/internal/diff"
)

// Store loads and saves the per-task baseline map.
type Store interface {
	Load(ctx context.Context, taskID string) (map[string]diff.Baseline, error)
	Save(ctx context.Context, taskID string, bs map[string]diff.Baseline) error
}

// Locker provides distributed scan-level mutual exclusion so that
// multiple control-plane instances cannot run overlapping scans for
// the same task at the same time.
type Locker interface {
	// Lock tries to acquire an exclusive scan lock for taskID with the
	// given TTL. On success it returns an unlock function. If the lock
	// is already held it returns a non-nil error immediately (no wait).
	Lock(ctx context.Context, taskID string, ttl time.Duration) (unlock func(), err error)
}

// ErrLockBusy reports that another holder currently owns the lock. Lockers
// wrap it so callers can tell contention (retryable) from a backend failure.
var ErrLockBusy = errors.New("lock is already held")

// ErrLockLost reports that a lease is no longer owned by the caller: it
// expired and the key may already belong to a newer holder.
var ErrLockLost = errors.New("lock lease is no longer held")

// Lease is an owned, renewable lock. Release only removes the key while this
// lease still owns it, so an expired holder cannot release a newer holder's
// lock.
type Lease interface {
	Renew(ctx context.Context) error
	Release(ctx context.Context) error
}

// LeaseLocker is an optional extension of Locker that exposes renewable,
// owner-checked named leases. Callers that hold a lock across long work should
// prefer it when implemented and fall back to Lock otherwise. key is a
// caller-chosen lease name (not a task ID): implementations namespace it
// separately from scan locks (Redis: "dm:lock:lease:{key}").
type LeaseLocker interface {
	LockLease(ctx context.Context, key string, ttl time.Duration) (Lease, error)
}

// ─────────────────────────── Memory ────────────────────────────────

// Memory is an in-process baseline store that also implements Locker
// via per-task TryLock (single-instance only).
type Memory struct {
	mu      sync.Mutex
	data    map[string]map[string]diff.Baseline
	locksMu sync.Mutex
	locks   map[string]*sync.Mutex
}

// NewMemory returns an empty in-memory baseline store.
func NewMemory() *Memory {
	return &Memory{
		data:  make(map[string]map[string]diff.Baseline),
		locks: make(map[string]*sync.Mutex),
	}
}

func (m *Memory) Load(_ context.Context, taskID string) (map[string]diff.Baseline, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	src := m.data[taskID]
	out := make(map[string]diff.Baseline, len(src))
	for k, v := range src {
		out[k] = v
	}
	return out, nil
}

func (m *Memory) Save(_ context.Context, taskID string, bs map[string]diff.Baseline) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.data[taskID] = bs
	return nil
}

// Lock acquires a per-task mutex non-blockingly; returns an error if
// the mutex is already locked (another goroutine is scanning the same
// task in this process).
func (m *Memory) Lock(_ context.Context, taskID string, _ time.Duration) (func(), error) {
	lease, err := m.LockLease(context.Background(), taskID, 0)
	if err != nil {
		return nil, err
	}
	return func() { _ = lease.Release(context.Background()) }, nil
}

// LockLease acquires a named in-process mutex non-blockingly. In-process locks
// never expire, so Renew is a no-op; Release only unlocks once.
func (m *Memory) LockLease(_ context.Context, taskID string, _ time.Duration) (Lease, error) {
	m.locksMu.Lock()
	mu, ok := m.locks[taskID]
	if !ok {
		mu = &sync.Mutex{}
		m.locks[taskID] = mu
	}
	m.locksMu.Unlock()
	if !mu.TryLock() {
		return nil, fmt.Errorf("scan for task %s is already running: %w", taskID, ErrLockBusy)
	}
	return &memoryLease{mu: mu}, nil
}

type memoryLease struct {
	mu   *sync.Mutex
	once sync.Once
}

func (l *memoryLease) Renew(context.Context) error { return nil }

func (l *memoryLease) Release(context.Context) error {
	l.once.Do(l.mu.Unlock)
	return nil
}

// ─────────────────────────── Redis ─────────────────────────────────

// Redis is a Redis-backed baseline store.
//
// Baselines are stored in a Redis hash at key "dm:baseline:{taskID}",
// with one field per file path. A full atomic replace is done via a
// pipeline (DEL + HSET) on every Save to keep the hash consistent.
//
// Scan locking (Lock) uses SET NX EX on "dm:lock:scan:{taskID}" with a
// per-acquisition random owner token. Callers that need a renewable lease for
// something other than a task scan (for example the API server's remote
// binding lock) use LockLease, whose key lives under a separate
// "dm:lock:lease:{name}" namespace so it is never mistaken for a task scan lock
// in Redis diagnostics. Unlock and renew are compare-and-* Lua scripts so a
// lease that expired can never delete or extend a newer holder's lock.
type Redis struct {
	rdb *redis.Client
}

// NewRedis creates a Redis-backed baseline store backed by rdb.
func NewRedis(rdb *redis.Client) *Redis {
	return &Redis{rdb: rdb}
}

func baselineKey(taskID string) string { return "dm:baseline:" + taskID }
func scanLockKey(taskID string) string { return "dm:lock:scan:" + taskID }
func leaseLockKey(name string) string  { return "dm:lock:lease:" + name }

func (r *Redis) Load(ctx context.Context, taskID string) (map[string]diff.Baseline, error) {
	fields, err := r.rdb.HGetAll(ctx, baselineKey(taskID)).Result()
	if err != nil {
		return nil, fmt.Errorf("redis HGetAll baselines %s: %w", taskID, err)
	}
	out := make(map[string]diff.Baseline, len(fields))
	for path, raw := range fields {
		var b diff.Baseline
		if err := json.Unmarshal([]byte(raw), &b); err != nil {
			return nil, fmt.Errorf("decode baseline %q: %w", path, err)
		}
		out[path] = b
	}
	return out, nil
}

func (r *Redis) Save(ctx context.Context, taskID string, bs map[string]diff.Baseline) error {
	key := baselineKey(taskID)
	pipe := r.rdb.Pipeline()
	pipe.Del(ctx, key)
	if len(bs) > 0 {
		args := make([]interface{}, 0, len(bs)*2)
		for path, b := range bs {
			raw, err := json.Marshal(b)
			if err != nil {
				return fmt.Errorf("encode baseline %q: %w", path, err)
			}
			args = append(args, path, string(raw))
		}
		pipe.HSet(ctx, key, args...)
	}
	if _, err := pipe.Exec(ctx); err != nil {
		return fmt.Errorf("redis pipeline save baselines %s: %w", taskID, err)
	}
	return nil
}

// Lock attempts to acquire a distributed scan lock for taskID using
// SET NX EX. Returns an unlock function on success or an error if the
// lock is already held by another instance.
func (r *Redis) Lock(ctx context.Context, taskID string, ttl time.Duration) (func(), error) {
	lease, err := r.acquireLease(ctx, taskID, scanLockKey(taskID), ttl)
	if err != nil {
		return nil, err
	}
	return func() { _ = lease.Release(context.Background()) }, nil
}

var (
	renewLockScript   = redis.NewScript(`if redis.call("GET", KEYS[1]) == ARGV[1] then return redis.call("PEXPIRE", KEYS[1], ARGV[2]) else return 0 end`)
	releaseLockScript = redis.NewScript(`if redis.call("GET", KEYS[1]) == ARGV[1] then return redis.call("DEL", KEYS[1]) else return 0 end`)
)

func newLockToken() (string, error) {
	b := make([]byte, 16)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	return hex.EncodeToString(b), nil
}

type redisLease struct {
	rdb   *redis.Client
	key   string
	token string
	ttl   time.Duration
}

func (l *redisLease) Renew(ctx context.Context) error {
	if l.ttl <= 0 {
		return nil
	}
	n, err := renewLockScript.Run(ctx, l.rdb, []string{l.key}, l.token, l.ttl.Milliseconds()).Int()
	if err != nil {
		return fmt.Errorf("redis renew lock %s: %w", l.key, err)
	}
	if n == 0 {
		return fmt.Errorf("redis renew lock %s: %w", l.key, ErrLockLost)
	}
	return nil
}

func (l *redisLease) Release(ctx context.Context) error {
	if _, err := releaseLockScript.Run(ctx, l.rdb, []string{l.key}, l.token).Result(); err != nil && !errors.Is(err, redis.Nil) {
		return fmt.Errorf("redis release lock %s: %w", l.key, err)
	}
	return nil
}

// LockLease acquires a named distributed lease with a random owner token and a
// TTL. It uses its own key namespace ("dm:lock:lease:{name}"), separate from
// task scan locks, so a non-scan lease (such as "remote-bindings") is not
// misread as a scan of a task named "remote-bindings". Renewal extends only
// this owner's key; Release deletes only this owner's key.
func (r *Redis) LockLease(ctx context.Context, name string, ttl time.Duration) (Lease, error) {
	return r.acquireLease(ctx, name, leaseLockKey(name), ttl)
}

func (r *Redis) acquireLease(ctx context.Context, name, key string, ttl time.Duration) (Lease, error) {
	token, err := newLockToken()
	if err != nil {
		return nil, fmt.Errorf("generate lock token: %w", err)
	}
	ok, err := r.rdb.SetNX(ctx, key, token, ttl).Result()
	if err != nil {
		return nil, fmt.Errorf("redis SetNX lock %s: %w", key, err)
	}
	if !ok {
		return nil, fmt.Errorf("lock %s is already held on another instance: %w", name, ErrLockBusy)
	}
	return &redisLease{rdb: r.rdb, key: key, token: token, ttl: ttl}, nil
}
