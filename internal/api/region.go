package api

import (
	"encoding/json"
	"fmt"
	"net/http"
	"path/filepath"
	"strings"
	"time"

	"github.com/microyahoo/dataflux/internal/auth"
	"github.com/microyahoo/dataflux/internal/model"
)

type regionItem struct {
	ID      string `json:"id"`
	Code    string `json:"code"`
	Name    string `json:"name"`
	BuiltIn bool   `json:"built_in"`
	// ManifestDir is the per-region shared directory manifest parts are split
	// into. Empty means manifests stay below worker_dir.
	ManifestDir string `json:"manifest_dir,omitempty"`
	// LandingTarget is the source region's default landing binding. It is only
	// populated for admins: the region list is readable by every authenticated
	// user, and the default bucket is an admin-only destination.
	LandingTarget *regionLandingTarget `json:"landing_target,omitempty"`
	// HasLandingTarget tells every authenticated reader whether this region has
	// a usable default landing target, without disclosing the remote name or
	// bucket. The task creation form uses it to decide whether destination_fs
	// may be omitted; admins additionally get the full LandingTarget above.
	HasLandingTarget bool      `json:"has_landing_target"`
	CreatedAt        time.Time `json:"created_at,omitempty"`
	UpdatedAt        time.Time `json:"updated_at,omitempty"`
	Warnings         []string  `json:"warnings,omitempty"`
}

type regionListResponse struct {
	Items []regionItem `json:"items"`
}

var builtInRegions = []regionItem{
	{ID: "builtin:idc", Code: "idc", Name: "自建 IDC", BuiltIn: true},
	{ID: "builtin:volcengine", Code: "volcengine", Name: "火山云", BuiltIn: true},
	{ID: "builtin:aliyun", Code: "aliyun", Name: "阿里云", BuiltIn: true},
	{ID: "builtin:tencent", Code: "tencent", Name: "腾讯云", BuiltIn: true},
}

var regionCodePattern = model.RegionCodePattern

type regionRequest struct {
	Code string `json:"code"`
	Name string `json:"name"`
	// ManifestDir is a pointer so a request that omits the field (for example
	// `dmctl regions update --name`) leaves the stored value untouched.
	ManifestDir *string `json:"manifest_dir"`
}

func isBuiltInRegion(code string) bool {
	for _, region := range builtInRegions {
		if region.Code == code {
			return true
		}
	}
	return false
}

func (s *Server) regionExists(code string) bool {
	code = strings.TrimSpace(code)
	if isBuiltInRegion(code) {
		return true
	}
	_, ok := s.Store.GetRegionByCode(code)
	return ok
}

// RegionExists reports whether code is a schedulable region definition on
// this Server (built-in or operator-created). It is exported so the Agent
// control server can enforce exactly the same region set when Agents
// register; a worker reporting an unknown region is forced unschedulable.
func (s *Server) RegionExists(code string) bool {
	return s.regionExists(code)
}

func validateRegionRequest(req regionRequest, requireCode bool) (regionRequest, error) {
	req.Code = strings.ToLower(strings.TrimSpace(req.Code))
	req.Name = strings.TrimSpace(req.Name)
	if req.ManifestDir != nil {
		trimmed := strings.TrimSpace(*req.ManifestDir)
		if trimmed != "" && (!filepath.IsAbs(trimmed) || filepath.Clean(trimmed) == string(filepath.Separator)) {
			return req, fmt.Errorf("manifest_dir 必须是绝对路径，且不能是文件系统根目录")
		}
		req.ManifestDir = &trimmed
	}
	if requireCode && req.Code == "" {
		return req, fmt.Errorf("区域标识不能为空")
	}
	if req.Code != "" && !regionCodePattern.MatchString(req.Code) {
		return req, fmt.Errorf("区域标识只能包含小写字母、数字、点、下划线和短横线，最长 64 位")
	}
	if req.Name == "" {
		return req, fmt.Errorf("区域名称不能为空")
	}
	if len([]rune(req.Name)) > 64 {
		return req, fmt.Errorf("区域名称最长 64 个字符")
	}
	return req, nil
}

// handleListRegions returns the four immutable built-ins followed by custom
// regions stored in the database. Referenced worker/remote strings are not
// treated as definitions, so selectors have one authoritative source.
func (s *Server) handleListRegions(w http.ResponseWriter, r *http.Request) {
	dirs, err := s.Store.ListRegionManifestDirs()
	if err != nil {
		writeError(w, http.StatusInternalServerError, fmt.Errorf("load region manifest_dir: %w", err))
		return
	}
	items := append([]regionItem(nil), builtInRegions...)
	for _, region := range s.Store.ListRegions() {
		item := regionItem{
			ID:        region.ID,
			Code:      region.Code,
			Name:      region.Name,
			CreatedAt: region.CreatedAt,
			UpdatedAt: region.UpdatedAt,
		}
		items = append(items, item)
	}
	for i := range items {
		items[i].ManifestDir = dirs[items[i].Code]
	}
	// One snapshot drives the warnings, the public availability flag and the
	// admin-only target details so they always agree for the same response.
	catalog := s.newRemoteCatalogBatch()
	for i := range items {
		items[i].Warnings = regionWarningsFrom(items[i].Code, catalog)
	}
	targets := landingTargetsInCatalog(catalog)
	isAdmin := false
	if u, ok := auth.FromContext(r.Context()); ok && u.IsAdmin {
		isAdmin = true
	}
	for i := range items {
		if _, hasTarget := targets[items[i].Code]; hasTarget {
			items[i].HasLandingTarget = true
		}
		if isAdmin {
			items[i].LandingTarget = targets[items[i].Code]
		}
	}
	writeJSON(w, http.StatusOK, regionListResponse{Items: items})
}

// regionWarningsFrom computes the SFTP warning against a remote snapshot, so
// the whole region list needs one ListRemotes instead of one per region.
func regionWarningsFrom(code string, c *remoteCatalog) []string {
	code = strings.TrimSpace(code)
	if code == "" {
		return nil
	}
	for _, remote := range c.allRemotes() {
		if remote.FileSystemSFTPEnabled() && strings.TrimSpace(remote.Params[dmRegionParamKey]) == code {
			return nil
		}
	}
	return []string{fmt.Sprintf("区域 %s 尚未配置开启 SFTP 的文件系统远端", code)}
}

func (s *Server) handleCreateRegion(w http.ResponseWriter, r *http.Request) {
	if _, ok := requireAdmin(w, r); !ok {
		return
	}
	var req regionRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	var err error
	req, err = validateRegionRequest(req, true)
	if err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	if isBuiltInRegion(req.Code) {
		writeError(w, http.StatusConflict, fmt.Errorf("区域标识 %q 是系统内置区域", req.Code))
		return
	}
	if _, exists := s.Store.GetRegionByCode(req.Code); exists {
		writeError(w, http.StatusConflict, fmt.Errorf("区域标识 %q 已存在", req.Code))
		return
	}
	now := time.Now()
	region := &model.Region{
		ID:        newID("region"),
		Code:      req.Code,
		Name:      req.Name,
		CreatedAt: now,
		UpdatedAt: now,
	}
	if err := s.Store.CreateRegion(region); err != nil {
		writeError(w, http.StatusConflict, err)
		return
	}
	manifestDir := ""
	if req.ManifestDir != nil {
		manifestDir = *req.ManifestDir
	}
	if manifestDir != "" {
		if err := s.Store.SetRegionManifestDir(region.Code, manifestDir); err != nil {
			writeError(w, http.StatusInternalServerError, err)
			return
		}
	}
	writeJSON(w, http.StatusCreated, regionItem{
		ID: region.ID, Code: region.Code, Name: region.Name, ManifestDir: manifestDir,
		CreatedAt: region.CreatedAt, UpdatedAt: region.UpdatedAt,
	})
}

func (s *Server) handleUpdateRegion(w http.ResponseWriter, r *http.Request) {
	if _, ok := requireAdmin(w, r); !ok {
		return
	}
	id := r.PathValue("id")
	var req regionRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	if code, ok := strings.CutPrefix(id, "builtin:"); ok {
		// Built-in regions are immutable except for their manifest_dir.
		var builtIn *regionItem
		for i := range builtInRegions {
			if builtInRegions[i].Code == code {
				builtIn = &builtInRegions[i]
				break
			}
		}
		if builtIn == nil {
			writeError(w, http.StatusNotFound, fmt.Errorf("内置区域不存在"))
			return
		}
		req.Code, req.Name = builtIn.Code, builtIn.Name
		var err error
		req, err = validateRegionRequest(req, true)
		if err != nil {
			writeError(w, http.StatusBadRequest, err)
			return
		}
		if req.ManifestDir != nil {
			if err := s.Store.SetRegionManifestDir(builtIn.Code, *req.ManifestDir); err != nil {
				writeError(w, http.StatusInternalServerError, err)
				return
			}
		}
		current, err := s.regionManifestDir(builtIn.Code)
		if err != nil {
			writeError(w, http.StatusInternalServerError, err)
			return
		}
		item := *builtIn
		item.ManifestDir = current
		item.Warnings = regionWarningsFrom(item.Code, s.newRemoteCatalog())
		writeJSON(w, http.StatusOK, item)
		return
	}
	region, ok := s.Store.GetRegion(id)
	if !ok {
		writeError(w, http.StatusNotFound, fmt.Errorf("自定义区域不存在"))
		return
	}
	if req.Code != "" && strings.TrimSpace(req.Code) != region.Code {
		writeError(w, http.StatusBadRequest, fmt.Errorf("区域标识创建后不能修改"))
		return
	}
	req.Code = region.Code
	var err error
	req, err = validateRegionRequest(req, true)
	if err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	region.Name = req.Name
	region.UpdatedAt = time.Now()
	if err := s.Store.UpdateRegion(region); err != nil {
		writeError(w, http.StatusInternalServerError, err)
		return
	}
	if req.ManifestDir != nil {
		if err := s.Store.SetRegionManifestDir(region.Code, *req.ManifestDir); err != nil {
			writeError(w, http.StatusInternalServerError, err)
			return
		}
	}
	current, err := s.regionManifestDir(region.Code)
	if err != nil {
		writeError(w, http.StatusInternalServerError, err)
		return
	}
	writeJSON(w, http.StatusOK, regionItem{
		ID: region.ID, Code: region.Code, Name: region.Name, ManifestDir: current,
		CreatedAt: region.CreatedAt, UpdatedAt: region.UpdatedAt,
	})
}

func (s *Server) handleDeleteRegion(w http.ResponseWriter, r *http.Request) {
	if _, ok := requireAdmin(w, r); !ok {
		return
	}
	// Hold the same lock as the landing-target/remote-edit endpoints across the
	// whole check-clear-delete sequence: otherwise a binding request that
	// passed regionExists before this handler clears bindings could re-add a
	// binding after the clear and leave it pointing at a deleted region.
	guard, err := s.acquireRemoteBindingsLock(r.Context())
	if err != nil {
		writeLandingTargetMutationError(w, err)
		return
	}
	defer guard.Release()
	region, ok := s.Store.GetRegion(r.PathValue("id"))
	if !ok {
		writeError(w, http.StatusNotFound, fmt.Errorf("自定义区域不存在"))
		return
	}
	for _, worker := range s.Store.ListWorkers() {
		if strings.TrimSpace(worker.Region) == region.Code {
			writeError(w, http.StatusConflict, fmt.Errorf("区域仍被工作节点 %s 使用", worker.ID))
			return
		}
	}
	for _, remote := range s.Store.ListRemotes() {
		if remote.Params != nil && strings.TrimSpace(remote.Params[dmRegionParamKey]) == region.Code {
			writeError(w, http.StatusConflict, fmt.Errorf("区域仍被远端 %s 使用", remote.Name))
			return
		}
	}
	if err := guard.Verify(r.Context()); err != nil {
		writeLandingTargetMutationError(w, err)
		return
	}
	if err := s.clearRegionLandingBindingsLocked(region.Code); err != nil {
		writeLandingTargetMutationError(w, err)
		return
	}
	if err := s.Store.DeleteRegion(region.ID); err != nil {
		writeError(w, http.StatusInternalServerError, err)
		return
	}
	if err := s.Store.SetRegionManifestDir(region.Code, ""); err != nil {
		writeError(w, http.StatusInternalServerError, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}
