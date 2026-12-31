package api

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/store"
	"go.uber.org/zap"
)

type poolItem struct {
	ID        string    `json:"id" doc:"Resource pool ID. The built-in default pool uses builtin:default."`
	Code      string    `json:"code" doc:"Immutable pool code used by the Worker scheduling endpoint's pool field. The default pool uses default."`
	Name      string    `json:"name" doc:"Display name of the resource pool."`
	BuiltIn   bool      `json:"built_in" doc:"Whether this is the built-in default pool, which cannot be renamed, deleted, or have its members or Workers replaced."`
	Members   []string  `json:"members" doc:"Explicitly assigned usernames. Empty for the default pool, whose membership is implicit."`
	WorkerIDs []string  `json:"worker_ids" doc:"IDs of the Workers assigned to this pool."`
	CreatedAt time.Time `json:"created_at,omitzero" doc:"Creation time in RFC3339 format. Omitted for the built-in default pool."`
	UpdatedAt time.Time `json:"updated_at,omitzero" doc:"Last pool name update in RFC3339 format. Member and Worker assignments do not change this value. Omitted for the built-in default pool."`
}

type poolListResponse struct {
	Items []poolItem `json:"items" doc:"Resource pools, with the default pool first. This compatibility response is used when pagination parameters are omitted."`
}

type poolPageResponse struct {
	Items []poolItem `json:"items" doc:"One page of resource pools. The default pool is first in the overall list."`
	Page  int        `json:"page" doc:"Effective page number, starting from 1."`
	Size  int        `json:"size" doc:"Maximum items per page, from 1 to 100."`
	Total int        `json:"total" doc:"Total number of resource pools, including the built-in default pool."`
}

type poolRequest struct {
	Code string `json:"code" doc:"Pool code, up to 64 characters. Starts with a letter or digit and contains only lowercase letters, digits, dots, underscores, or hyphens. The code default is reserved."`
	Name string `json:"name" doc:"Non-empty display name, up to 64 characters."`
}

func validatePoolRequest(req poolRequest) (poolRequest, error) {
	req.Code = strings.ToLower(strings.TrimSpace(req.Code))
	req.Name = strings.TrimSpace(req.Name)
	if req.Code == "" {
		return req, fmt.Errorf("资源池标识不能为空")
	}
	if !model.RegionCodePattern.MatchString(req.Code) {
		return req, fmt.Errorf("资源池标识只能包含小写字母、数字、点、下划线和短横线，最长 64 位")
	}
	if req.Name == "" {
		return req, fmt.Errorf("资源池名称不能为空")
	}
	if len([]rune(req.Name)) > 64 {
		return req, fmt.Errorf("资源池名称最长 64 个字符")
	}
	return req, nil
}

func (s *Server) poolExists(code string) bool {
	if code == model.DefaultPool {
		return true
	}
	_, ok := s.Store.GetPoolByCode(code)
	return ok
}

func (s *Server) poolWorkerIDs() map[string][]string {
	out := make(map[string][]string)
	for _, worker := range s.Store.ListWorkers() {
		code := model.WorkerPoolOf(worker)
		out[code] = append(out[code], worker.ID)
	}
	for code := range out {
		sort.Strings(out[code])
	}
	return out
}

func newPoolItem(pl *model.Pool, workerIDs []string) poolItem {
	members := pl.Members
	if members == nil {
		members = []string{}
	}
	if workerIDs == nil {
		workerIDs = []string{}
	}
	return poolItem{
		ID: pl.ID, Code: pl.Code, Name: pl.Name, Members: members, WorkerIDs: workerIDs,
		CreatedAt: pl.CreatedAt, UpdatedAt: pl.UpdatedAt,
	}
}

// handleListPools returns the built-in default pool first, then dedicated pools.
func (s *Server) handleListPools(w http.ResponseWriter, r *http.Request) {
	// Empty values (?size=) mean "not provided"; only a value selects paging.
	if r.URL.Query().Get("page") != "" || r.URL.Query().Get("size") != "" {
		s.handlePoolPage(w, r)
		return
	}
	if _, ok := requireAdmin(w, r); !ok {
		return
	}
	workers := s.poolWorkerIDs()
	defaultWorkers := workers[model.DefaultPool]
	if defaultWorkers == nil {
		defaultWorkers = []string{}
	}
	items := []poolItem{{
		ID: "builtin:" + model.DefaultPool, Code: model.DefaultPool, Name: "默认资源池",
		BuiltIn: true, Members: []string{}, WorkerIDs: defaultWorkers,
	}}
	for _, pl := range s.Store.ListPools() {
		items = append(items, newPoolItem(pl, workers[pl.Code]))
	}
	writeJSON(w, http.StatusOK, poolListResponse{Items: items})
}

func defaultPool() *model.Pool {
	return &model.Pool{ID: "builtin:" + model.DefaultPool, Code: model.DefaultPool, Name: "默认资源池"}
}

func (s *Server) poolDetail(r *http.Request, pool *model.Pool) (poolItem, error) {
	ids, err := s.Store.ListPoolWorkerIDs(r.Context(), pool.Code)
	item := newPoolItem(pool, ids)
	item.BuiltIn = pool.ID == "builtin:"+model.DefaultPool
	return item, err
}

func (s *Server) handlePoolPage(w http.ResponseWriter, r *http.Request) {
	if _, ok := requireAdmin(w, r); !ok {
		return
	}
	page, size := 1, 10
	for key, target := range map[string]*int{"page": &page, "size": &size} {
		if raw := r.URL.Query().Get(key); raw != "" {
			value, err := strconv.Atoi(raw)
			if err != nil || value < 1 || key == "page" && value > 1000000 || key == "size" && value > 100 {
				writeError(w, http.StatusBadRequest, fmt.Errorf("page 需为 1–1000000，size 需为 1–100"))
				return
			}
			*target = value
		}
	}
	// The built-in default pool is not a worker_pools row (see migration
	// 000042) but is first in the overall list. Page 1 prepends it and therefore
	// takes one DB row less; every later page is shifted by that same one row.
	// If the default pool ever becomes a row, drop this shift together with the
	// prepend below and the "total + 1".
	offset, limit := (page-1)*size-1, size
	if offset < 0 {
		offset, limit = 0, size-1
	}
	pools, total, err := s.Store.ListPoolsPage(r.Context(), offset, limit)
	if err != nil {
		writeError(w, http.StatusInternalServerError, err)
		return
	}
	if page == 1 {
		pools = append([]*model.Pool{defaultPool()}, pools...)
	}
	// One worker query for the whole page; looping poolDetail here would cost
	// one query per pool. The batch applies the same deleted_at filter as the
	// other worker listings.
	codes := make([]string, 0, len(pools))
	for _, pool := range pools {
		codes = append(codes, pool.Code)
	}
	workers, err := s.Store.ListPoolWorkerIDsByCodes(r.Context(), codes)
	if err != nil {
		writeError(w, http.StatusInternalServerError, err)
		return
	}
	items := make([]poolItem, 0, len(pools))
	for _, pool := range pools {
		item := newPoolItem(pool, workers[pool.Code])
		item.BuiltIn = pool.ID == "builtin:"+model.DefaultPool
		items = append(items, item)
	}
	writeJSON(w, http.StatusOK, poolPageResponse{Items: items, Page: page, Size: size, Total: total + 1})
}

func (s *Server) handleGetPool(w http.ResponseWriter, r *http.Request) {
	if _, ok := requireAdmin(w, r); !ok {
		return
	}
	var pool *model.Pool
	if r.PathValue("id") == "builtin:"+model.DefaultPool {
		pool = defaultPool()
	} else {
		var ok bool
		pool, ok = s.Store.GetPool(r.PathValue("id"))
		if !ok {
			writeError(w, http.StatusNotFound, fmt.Errorf("资源池不存在"))
			return
		}
	}
	item, err := s.poolDetail(r, pool)
	if err != nil {
		writeError(w, http.StatusInternalServerError, err)
		return
	}
	writeJSON(w, http.StatusOK, item)
}

func (s *Server) handleCreatePool(w http.ResponseWriter, r *http.Request) {
	if _, ok := requireAdmin(w, r); !ok {
		return
	}
	var req poolRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	req, err := validatePoolRequest(req)
	if err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	if req.Code == model.DefaultPool {
		writeError(w, http.StatusConflict, fmt.Errorf("资源池标识 %q 是系统内置资源池", req.Code))
		return
	}
	if _, exists := s.Store.GetPoolByCode(req.Code); exists {
		writeError(w, http.StatusConflict, fmt.Errorf("资源池标识 %q 已存在", req.Code))
		return
	}
	now := time.Now()
	pl := &model.Pool{ID: newID("pool"), Code: req.Code, Name: req.Name, CreatedAt: now, UpdatedAt: now}
	if err := s.Store.CreatePool(pl); err != nil {
		writeError(w, http.StatusConflict, err)
		return
	}
	writeJSON(w, http.StatusCreated, newPoolItem(pl, nil))
}

func (s *Server) handleUpdatePool(w http.ResponseWriter, r *http.Request) {
	if _, ok := requireAdmin(w, r); !ok {
		return
	}
	pl, ok := s.Store.GetPool(r.PathValue("id"))
	if !ok {
		writeError(w, http.StatusNotFound, fmt.Errorf("资源池不存在"))
		return
	}
	var req poolRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	if req.Code != "" && strings.ToLower(strings.TrimSpace(req.Code)) != pl.Code {
		writeError(w, http.StatusBadRequest, fmt.Errorf("资源池标识创建后不能修改"))
		return
	}
	req.Code = pl.Code
	req, err := validatePoolRequest(req)
	if err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	pl.Name = req.Name
	pl.UpdatedAt = time.Now()
	if err := s.Store.UpdatePool(pl); err != nil {
		writeError(w, http.StatusInternalServerError, err)
		return
	}
	writeJSON(w, http.StatusOK, newPoolItem(pl, s.poolWorkerIDs()[pl.Code]))
}

func (s *Server) handleDeletePool(w http.ResponseWriter, r *http.Request) {
	if _, ok := requireAdmin(w, r); !ok {
		return
	}
	pl, ok := s.Store.GetPool(r.PathValue("id"))
	if !ok {
		writeError(w, http.StatusNotFound, fmt.Errorf("资源池不存在"))
		return
	}
	if err := s.Store.DeletePool(pl.ID); err != nil {
		var inUse *store.PoolInUseError
		switch {
		case errors.As(err, &inUse) && inUse.WorkerID != "":
			writeError(w, http.StatusConflict, fmt.Errorf("资源池仍有工作节点 %s，请先移出", inUse.WorkerID))
		case errors.As(err, &inUse):
			writeError(w, http.StatusConflict, fmt.Errorf("资源池仍有成员 %s，请先移出", inUse.Member))
		case errors.Is(err, store.ErrPoolNotFound):
			writeError(w, http.StatusNotFound, fmt.Errorf("资源池不存在"))
		default:
			writeError(w, http.StatusInternalServerError, err)
		}
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

// normalizePoolUsername matches how Task.OwnerUsername is recorded.
func normalizePoolUsername(username string) string {
	return strings.ToLower(strings.TrimSpace(username))
}

// handleSetPoolMembers replaces the pool's member usernames.
func (s *Server) handleSetPoolMembers(w http.ResponseWriter, r *http.Request) {
	if _, ok := requireAdmin(w, r); !ok {
		return
	}
	pl, ok := s.Store.GetPool(r.PathValue("id"))
	if !ok {
		writeError(w, http.StatusNotFound, fmt.Errorf("资源池不存在"))
		return
	}
	var req poolMembersRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, fmt.Errorf("invalid JSON body: %w", err))
		return
	}
	seen := make(map[string]bool, len(req.Usernames))
	usernames := make([]string, 0, len(req.Usernames))
	for _, raw := range req.Usernames {
		username := normalizePoolUsername(raw)
		if username == "" || seen[username] {
			continue
		}
		if len(username) > 128 {
			writeError(w, http.StatusBadRequest, fmt.Errorf("用户名 %q 过长", username))
			return
		}
		seen[username] = true
		usernames = append(usernames, username)
	}
	sort.Strings(usernames)
	memberships, err := s.Store.ListPoolMemberships()
	if err != nil {
		writeError(w, http.StatusInternalServerError, err)
		return
	}
	for _, username := range usernames {
		if code, ok := memberships[username]; ok && code != pl.Code {
			writeError(w, http.StatusConflict, fmt.Errorf("用户 %s 已属于资源池 %s，一个用户只能属于一个资源池", username, code))
			return
		}
	}
	if err := s.Store.SetPoolMembers(pl.ID, usernames); err != nil {
		if errors.Is(err, store.ErrPoolMemberTaken) {
			writeError(w, http.StatusConflict, fmt.Errorf("有用户已属于其他资源池，请刷新后重试"))
			return
		}
		if errors.Is(err, store.ErrPoolNotFound) {
			writeError(w, http.StatusConflict, errPoolDeleted)
			return
		}
		writeError(w, http.StatusInternalServerError, err)
		return
	}
	s.logCtx(r.Context()).Info("pool: members set",
		zap.String("pool", pl.Code),
		zap.Strings("members", usernames),
	)
	pl.Members = usernames
	s.requestPoolDispatch()
	writeJSON(w, http.StatusOK, newPoolItem(pl, s.poolWorkerIDs()[pl.Code]))
}

// handleSetPoolWorkers makes worker_ids the exact worker set of the pool.
// Workers removed from the list go back to the default pool.
func (s *Server) handleSetPoolWorkers(w http.ResponseWriter, r *http.Request) {
	if _, ok := requireAdmin(w, r); !ok {
		return
	}
	pl, ok := s.Store.GetPool(r.PathValue("id"))
	if !ok {
		writeError(w, http.StatusNotFound, fmt.Errorf("资源池不存在"))
		return
	}
	var req poolWorkersRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, fmt.Errorf("invalid JSON body: %w", err))
		return
	}
	want := make(map[string]bool, len(req.WorkerIDs))
	for _, id := range req.WorkerIDs {
		id = strings.TrimSpace(id)
		if id == "" {
			continue
		}
		if _, ok := s.Store.GetWorker(id); !ok {
			writeError(w, http.StatusBadRequest, fmt.Errorf("worker %s not found", id))
			return
		}
		want[id] = true
	}
	var changed []string
	for _, worker := range s.Store.ListWorkers() {
		current := model.WorkerPoolOf(worker)
		next := current
		switch {
		case want[worker.ID]:
			next = pl.Code
		case current == pl.Code:
			next = model.DefaultPool
		}
		if next == current {
			continue
		}
		if err := s.Store.SetWorkerPool(worker.ID, next); err != nil {
			s.publishPoolWorkerChanges(changed)
			if errors.Is(err, store.ErrPoolNotFound) {
				writeError(w, http.StatusConflict, errPoolDeleted)
				return
			}
			writeError(w, http.StatusInternalServerError, err)
			return
		}
		s.logCtx(r.Context()).Info("pool: worker assigned",
			zap.String("worker_id", worker.ID),
			zap.String("rc_addr", worker.RCAddr),
			zap.String("pool", next),
		)
		changed = append(changed, worker.ID)
	}
	s.publishPoolWorkerChanges(changed)
	writeJSON(w, http.StatusOK, newPoolItem(pl, s.poolWorkerIDs()[pl.Code]))
}

var errPoolDeleted = errors.New("资源池已被删除，请刷新后重试")

// publishPoolWorkerChanges announces workers whose pool already changed, also
// when a later write in the same request failed.
func (s *Server) publishPoolWorkerChanges(changed []string) {
	for _, id := range changed {
		s.PublishWorkerUpdated(id)
	}
	if len(changed) > 0 {
		s.requestPoolDispatch()
	}
}

func (s *Server) requestPoolDispatch() {
	if s.Scheduler != nil {
		s.Scheduler.RequestDispatch()
	}
}
