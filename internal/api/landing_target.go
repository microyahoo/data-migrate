package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"sort"
	"strings"
	"sync"
	"time"
	"unicode"

	"go.uber.org/zap"

	"github.com/microyahoo/dataflux/internal/baseline"
	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/store"
	"github.com/microyahoo/dataflux/internal/util"
)

// The default landing target is a binding from a source region to one S3
// remote and its archive bucket. A single S3 remote has one bucket and may be
// bound to several source regions; its own params.dm_region remains its
// storage/scheduling region.
const (
	dmLandingBucketParamKey        = "dm_landing_bucket"
	dmLandingSourceRegionsParamKey = "dm_landing_source_regions"
	remoteBindingsLockKey          = "remote-bindings"
)

// remoteBindingsLockTTL is the distributed lease TTL; the lease is renewed in
// the background every TTL/3 and re-verified immediately before each write. It
// is a variable so tests can shorten the interval.
var remoteBindingsLockTTL = 30 * time.Second

// errRemoteBindingsBusy is returned when another replica currently holds the
// cross-instance lock that serializes remote edits and landing target binding
// changes. Callers get a retryable 409 instead of a partial update.
var errRemoteBindingsBusy = errors.New("另一个请求正在修改远端或默认归档目标配置，请稍后重试")

// errRemoteBindingsUnavailable is returned when the distributed lock backend
// itself failed (connection error, timeout, …). It is NOT contention: callers
// get a 503 and may retry, while a 409 would wrongly blame a concurrent writer.
var errRemoteBindingsUnavailable = errors.New("远端配置锁服务暂不可用，请稍后重试")

// errRemoteBindingsLeaseLost is returned when the lease expired or was taken
// over before the store write. Nothing has been written yet; the caller can
// retry from a fresh read.
var errRemoteBindingsLeaseLost = errors.New("远端配置修改锁已失效，本次未写入更改，请重试")

type regionLandingTarget struct {
	RemoteID   string `json:"remote_id"`
	RemoteName string `json:"remote_name"`
	Bucket     string `json:"bucket"`
}

type setRegionLandingTargetRequest struct {
	RemoteID string `json:"remote_id"`
	Bucket   string `json:"bucket"`
}

type landingRemoteUpdate struct {
	after *model.Remote
}

// remoteBindingsGuard represents the right to perform one read-modify-write of
// remote configuration or landing target bindings. Release must be called
// once ownership of the guard is finished, either explicitly at the end of
// the critical section or deferred; it is idempotent so both can be combined
// (defer as a safety net, then an explicit Release right after the store
// write, before any Worker I/O). Verify must be called immediately before the
// store write: it extends the distributed lease only while this request still
// owns it and fails closed when ownership was lost, so a stalled replica cannot
// overwrite a change made after its lease expired.
type remoteBindingsGuard struct {
	verify  func(context.Context) error
	release func()
	once    sync.Once
}

func (g *remoteBindingsGuard) Release() {
	if g == nil || g.release == nil {
		return
	}
	g.once.Do(g.release)
}

func (g *remoteBindingsGuard) Verify(ctx context.Context) error {
	if g == nil || g.verify == nil {
		return nil
	}
	return g.verify(ctx)
}

// acquireRemoteBindingsLock serializes any read-modify-write of remote config
// or default landing target bindings. It always takes the in-process mutex
// first and then the optional distributed locker on the "remote-bindings"
// lease (Redis stores it as dm:lock:lease:remote-bindings, distinct from task
// scan locks), so replicas sharing Redis serialize too. A lease-capable locker
// (Redis, Memory) is renewed in the background while the guard is held and
// released only by its owner token; a lease lost after a stall makes Verify
// fail (503) before the write instead of overwriting a concurrent change. The
// caller must not perform Worker network I/O while holding it: release the
// guard immediately after the store write and before pushing to Workers.
func (s *Server) acquireRemoteBindingsLock(ctx context.Context) (*remoteBindingsGuard, error) {
	s.remoteBindingsMu.Lock()
	releaseMu := s.remoteBindingsMu.Unlock
	if s.Locker == nil {
		return &remoteBindingsGuard{release: releaseMu}, nil
	}
	if leaseLocker, ok := s.Locker.(baseline.LeaseLocker); ok {
		lease, err := leaseLocker.LockLease(ctx, remoteBindingsLockKey, remoteBindingsLockTTL)
		if err != nil {
			releaseMu()
			return nil, classifyRemoteBindingsLockError(err)
		}
		stop := make(chan struct{})
		done := make(chan struct{})
		go func() {
			defer close(done)
			ticker := time.NewTicker(remoteBindingsLockTTL / 3)
			defer ticker.Stop()
			for {
				select {
				case <-stop:
					return
				case <-ticker.C:
					renewCtx, cancel := context.WithTimeout(context.Background(), remoteBindingsLockTTL/3)
					err := lease.Renew(renewCtx)
					cancel()
					if err != nil {
						s.log().Warn("remote bindings lock renewal failed; lease may have been lost",
							zap.String("lock", remoteBindingsLockKey),
							zap.Error(err),
						)
						if errors.Is(err, baseline.ErrLockLost) {
							return
						}
					}
				}
			}
		}()
		return &remoteBindingsGuard{
			verify: func(ctx context.Context) error {
				if err := lease.Renew(ctx); err != nil {
					return classifyRemoteBindingsLeaseError(err)
				}
				return nil
			},
			release: func() {
				close(stop)
				<-done
				releaseCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
				defer cancel()
				if err := lease.Release(releaseCtx); err != nil {
					s.log().Warn("remote bindings lock release failed",
						zap.String("lock", remoteBindingsLockKey),
						zap.Error(err),
					)
				}
				releaseMu()
			},
		}, nil
	}
	unlock, err := s.Locker.Lock(ctx, remoteBindingsLockKey, remoteBindingsLockTTL)
	if err != nil {
		releaseMu()
		return nil, classifyRemoteBindingsLockError(err)
	}
	return &remoteBindingsGuard{release: func() {
		unlock()
		releaseMu()
	}}, nil
}

// classifyRemoteBindingsLockError separates lock contention (409, retry) from
// a failing lock backend (503). Anything that is not an explicit ErrLockBusy is
// treated as a backend failure so the caller never misreports it as contention.
func classifyRemoteBindingsLockError(err error) error {
	if errors.Is(err, baseline.ErrLockBusy) {
		return fmt.Errorf("%w: %v", errRemoteBindingsBusy, err)
	}
	return fmt.Errorf("%w: %v", errRemoteBindingsUnavailable, err)
}

func classifyRemoteBindingsLeaseError(err error) error {
	if errors.Is(err, baseline.ErrLockLost) {
		return fmt.Errorf("%w: %v", errRemoteBindingsLeaseLost, err)
	}
	return fmt.Errorf("%w: %v", errRemoteBindingsUnavailable, err)
}

func remoteBindingsLockAPIError(err error) *apiError {
	switch {
	case errors.Is(err, errRemoteBindingsBusy):
		return &apiError{status: http.StatusConflict, Message: err.Error()}
	case errors.Is(err, errRemoteBindingsUnavailable), errors.Is(err, errRemoteBindingsLeaseLost):
		return &apiError{status: http.StatusServiceUnavailable, Message: err.Error()}
	default:
		return &apiError{status: http.StatusInternalServerError, Message: err.Error()}
	}
}

func landingBucketOf(remote *model.Remote) string {
	if remote == nil || remote.Params == nil {
		return ""
	}
	return strings.TrimSpace(remote.Params[dmLandingBucketParamKey])
}

func landingSourceRegionsOf(remote *model.Remote) []string {
	if remote == nil || remote.Params == nil {
		return nil
	}
	raw := remote.Params[dmLandingSourceRegionsParamKey]
	if strings.TrimSpace(raw) == "" {
		return nil
	}
	seen := map[string]bool{}
	out := make([]string, 0, 4)
	for _, part := range strings.Split(raw, ",") {
		code := strings.ToLower(strings.TrimSpace(part))
		if code == "" || seen[code] {
			continue
		}
		seen[code] = true
		out = append(out, code)
	}
	sort.Strings(out)
	return out
}

func landingSourceRegionsContains(remote *model.Remote, code string) bool {
	code = strings.ToLower(strings.TrimSpace(code))
	for _, item := range landingSourceRegionsOf(remote) {
		if item == code {
			return true
		}
	}
	return false
}

func setLandingBucketParam(remote *model.Remote, bucket string) {
	if remote == nil {
		return
	}
	if remote.Params == nil {
		remote.Params = map[string]string{}
	}
	bucket = strings.TrimSpace(bucket)
	if bucket == "" {
		delete(remote.Params, dmLandingBucketParamKey)
		return
	}
	remote.Params[dmLandingBucketParamKey] = bucket
}

func setLandingSourceRegionsParam(remote *model.Remote, codes []string) {
	if remote == nil {
		return
	}
	if remote.Params == nil {
		remote.Params = map[string]string{}
	}
	seen := map[string]bool{}
	normalized := make([]string, 0, len(codes))
	for _, raw := range codes {
		code := strings.ToLower(strings.TrimSpace(raw))
		if code == "" || seen[code] {
			continue
		}
		seen[code] = true
		normalized = append(normalized, code)
	}
	sort.Strings(normalized)
	if len(normalized) == 0 {
		delete(remote.Params, dmLandingSourceRegionsParamKey)
		return
	}
	remote.Params[dmLandingSourceRegionsParamKey] = strings.Join(normalized, ",")
}

func removeLandingSourceRegion(remote *model.Remote, code string) {
	codes := landingSourceRegionsOf(remote)
	next := codes[:0]
	for _, item := range codes {
		if item != strings.ToLower(strings.TrimSpace(code)) {
			next = append(next, item)
		}
	}
	setLandingSourceRegionsParam(remote, next)
}

func addLandingSourceRegion(remote *model.Remote, code string) {
	codes := landingSourceRegionsOf(remote)
	codes = append(codes, strings.ToLower(strings.TrimSpace(code)))
	setLandingSourceRegionsParam(remote, codes)
}

// validateLandingBucketName validates only the fs-spec path segment. The
// server does not probe or create the bucket.
func validateLandingBucketName(bucket string) error {
	bucket = strings.TrimSpace(bucket)
	if bucket == "" {
		return fmt.Errorf("归档桶名不能为空")
	}
	if bucket == "." || bucket == ".." {
		return fmt.Errorf("归档桶名 %q 非法", bucket)
	}
	if strings.ContainsAny(bucket, `/\:`) {
		return fmt.Errorf("归档桶名必须是单个路径段，不能包含 /、\\ 或 :")
	}
	if strings.IndexFunc(bucket, func(r rune) bool { return unicode.IsSpace(r) || unicode.IsControl(r) }) >= 0 {
		return fmt.Errorf("归档桶名不能包含空白或控制字符")
	}
	return nil
}

// validateLandingTargetRemote enforces the simplified shape of a default
// landing target: a plain S3 remote addressed as <remote>:<bucket>/<region>/
// <task_id>. A remote-level root or path alias would change what the first
// generated path segment means, so such remotes are refused both when binding
// and when resolving an existing binding.
func validateLandingTargetRemote(remote *model.Remote) error {
	if remote == nil {
		return nil
	}
	if remote.Type != "s3" {
		return fmt.Errorf("默认归档目标端必须是 s3 类型的远端")
	}
	if remote.RootValue() != "" {
		return fmt.Errorf("远端 %s 配置了 root，不能作为默认归档目标端；请先清除该远端的 root 参数", remote.Name)
	}
	if remote.PathAliasEnabled() {
		return fmt.Errorf("远端 %s 配置了路径别名（%s/%s），不能作为默认归档目标端；请先清除别名的两个参数", remote.Name, model.PathDisplayParamKey, model.PathActualParamKey)
	}
	return nil
}

// landingDestinationFromDefault reports whether task.DestinationFS is exactly
// the path the server currently resolves for the source region's default
// landing target. It is evaluated on every read and is NOT persisted: the
// result is only a display hint for the console (mask default-resolved
// destinations until the user reveals them) and must never be used to exempt
// a re-run from destination access checks.
//
// Landing is a move workflow and removes source data on every run; a re-run
// may operate on different files than the first run. The explicit re-run
// endpoint (POST /api/tasks/{id}/scan) therefore always runs validateRemoteFS
// on destination_fs (remote allowed_users plus mount point) and returns 403
// when the caller may not use the archive remote, regardless of how the task
// was created. Shard retries and scheduled triggers deliberately do not
// re-check the destination allow-list (see those handlers). If the binding was
// changed or cleared, the stored destination stops matching and is displayed
// as an ordinary explicit destination.
func (s *Server) landingDestinationFromDefault(c *remoteCatalog, task *model.Task) bool {
	if task == nil || task.TaskType != model.TaskTypeLanding || task.DestinationFS == "" {
		return false
	}
	resolved, aerr := s.resolveLandingDefaultDestinationInCatalog(c, task.SourceFS, task.ID)
	return aerr == nil && resolved == task.DestinationFS
}

// applyLandingRemoteUpdates writes all remote changes from one binding
// operation atomically through the store. The caller must hold the binding
// guard and call Verify immediately before this write, so a lease lost during
// a stall fails closed (503) instead of persisting a stale snapshot. A stale
// rollback is never written because the store commits the whole batch or none.
func (s *Server) applyLandingRemoteUpdates(updates []landingRemoteUpdate) error {
	after := make([]*model.Remote, 0, len(updates))
	for _, update := range updates {
		after = append(after, update.after)
	}
	return s.Store.UpdateRemotes(after)
}

func (s *Server) landingRemoteUpdatesForSet(code string, target *model.Remote, bucket string) ([]landingRemoteUpdate, error) {
	now := time.Now()
	updates := make([]landingRemoteUpdate, 0, 2)
	remotes := s.Store.ListRemotes()
	for _, remote := range remotes {
		if remote.ID == target.ID || !landingSourceRegionsContains(remote, code) {
			continue
		}
		if remote.Sync.Running(now) {
			return nil, fmt.Errorf("远端 %s 正在同步，请稍后重试: %w", remote.Name, store.ErrRemoteSyncRunning)
		}
		after := util.MustDeepCopy(remote)
		removeLandingSourceRegion(after, code)
		after.UpdatedAt = now
		updates = append(updates, landingRemoteUpdate{after: after})
	}
	if target.Sync.Running(now) {
		return nil, fmt.Errorf("远端 %s 正在同步，请稍后重试: %w", target.Name, store.ErrRemoteSyncRunning)
	}
	after := util.MustDeepCopy(target)
	addLandingSourceRegion(after, code)
	setLandingBucketParam(after, bucket)
	after.UpdatedAt = now
	updates = append(updates, landingRemoteUpdate{after: after})
	return updates, nil
}

func writeLandingTargetMutationError(w http.ResponseWriter, err error) {
	status := http.StatusInternalServerError
	if errors.Is(err, store.ErrRemoteSyncRunning) || errors.Is(err, errRemoteBindingsBusy) {
		status = http.StatusConflict
	} else if errors.Is(err, errRemoteBindingsUnavailable) || errors.Is(err, errRemoteBindingsLeaseLost) {
		status = http.StatusServiceUnavailable
	}
	writeError(w, status, err)
}

func (s *Server) handleSetRegionLandingTarget(w http.ResponseWriter, r *http.Request) {
	if _, ok := requireAdmin(w, r); !ok {
		return
	}
	code := strings.ToLower(strings.TrimSpace(r.PathValue("code")))
	if code == "" || !s.regionExists(code) {
		writeError(w, http.StatusNotFound, fmt.Errorf("区域 %q 不存在", code))
		return
	}
	var req setRegionLandingTargetRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	remoteID := strings.TrimSpace(req.RemoteID)
	if remoteID == "" {
		writeError(w, http.StatusBadRequest, fmt.Errorf("remote_id 不能为空"))
		return
	}
	guard, err := s.acquireRemoteBindingsLock(r.Context())
	if err != nil {
		writeLandingTargetMutationError(w, err)
		return
	}
	defer guard.Release()
	if !s.regionExists(code) {
		writeError(w, http.StatusNotFound, fmt.Errorf("区域 %q 不存在", code))
		return
	}
	target, ok := s.Store.GetRemote(remoteID)
	if !ok {
		writeError(w, http.StatusNotFound, fmt.Errorf("远端 %s 不存在", remoteID))
		return
	}
	if err := validateLandingTargetRemote(target); err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	bucket := strings.TrimSpace(req.Bucket)
	if bucket == "" {
		bucket = landingBucketOf(target)
	}
	if err := validateLandingBucketName(bucket); err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	updates, err := s.landingRemoteUpdatesForSet(code, target, bucket)
	if err != nil {
		writeLandingTargetMutationError(w, err)
		return
	}
	if err := guard.Verify(r.Context()); err != nil {
		writeLandingTargetMutationError(w, err)
		return
	}
	if err := s.applyLandingRemoteUpdates(updates); err != nil {
		writeLandingTargetMutationError(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) landingRemoteUpdatesForClear(code string) ([]landingRemoteUpdate, error) {
	now := time.Now()
	updates := make([]landingRemoteUpdate, 0, 2)
	for _, remote := range s.Store.ListRemotes() {
		if !landingSourceRegionsContains(remote, code) {
			continue
		}
		if remote.Sync.Running(now) {
			return nil, fmt.Errorf("远端 %s 正在同步，请稍后重试: %w", remote.Name, store.ErrRemoteSyncRunning)
		}
		after := util.MustDeepCopy(remote)
		removeLandingSourceRegion(after, code)
		after.UpdatedAt = now
		updates = append(updates, landingRemoteUpdate{after: after})
	}
	return updates, nil
}

func (s *Server) handleClearRegionLandingTarget(w http.ResponseWriter, r *http.Request) {
	if _, ok := requireAdmin(w, r); !ok {
		return
	}
	code := strings.ToLower(strings.TrimSpace(r.PathValue("code")))
	if code == "" || !s.regionExists(code) {
		writeError(w, http.StatusNotFound, fmt.Errorf("区域 %q 不存在", code))
		return
	}
	guard, err := s.acquireRemoteBindingsLock(r.Context())
	if err != nil {
		writeLandingTargetMutationError(w, err)
		return
	}
	defer guard.Release()
	if !s.regionExists(code) {
		writeError(w, http.StatusNotFound, fmt.Errorf("区域 %q 不存在", code))
		return
	}
	updates, err := s.landingRemoteUpdatesForClear(code)
	if err != nil {
		writeLandingTargetMutationError(w, err)
		return
	}
	if err := guard.Verify(r.Context()); err != nil {
		writeLandingTargetMutationError(w, err)
		return
	}
	if err := s.applyLandingRemoteUpdates(updates); err != nil {
		writeLandingTargetMutationError(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

// clearRegionLandingBindingsLocked removes a deleted custom region from every
// remote's default landing binding for callers already holding the
// remote-binding guard (custom region deletion holds it across the in-use
// checks, the binding cleanup and the region row deletion so a concurrent
// binding request cannot re-create a binding for a deleted region).
func (s *Server) clearRegionLandingBindingsLocked(code string) error {
	updates, err := s.landingRemoteUpdatesForClear(code)
	if err != nil {
		return err
	}
	return s.applyLandingRemoteUpdates(updates)
}
