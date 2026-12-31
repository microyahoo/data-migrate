package api

import (
	"fmt"
	"sort"
	"strings"
	"sync"

	"github.com/microyahoo/dataflux/internal/model"
)

// remoteCatalog is a per-request snapshot of the remote table (and, lazily,
// the region table). Task list/detail views used to issue several store
// lookups per task (remoteRefForFSFrom, alias resolution and the derived
// destination_from_default hint), which turned a page of N landing tasks into
// O(N) remote and region queries. Building one catalog per response collapses
// that to a single ListRemotes (plus one ListRegions when landing targets are
// actually evaluated): every lookup below reads this snapshot. The catalog is
// never persisted and is discarded when the request/event finishes; callers
// must not mutate the returned remotes.
type remoteCatalog struct {
	s *Server
	// full makes every lookup read the whole remote table once. Batch callers
	// (task lists, the region list) use it so N rows cost one ListRemotes;
	// single-task views keep it false and resolve only the names they touch via
	// GetRemoteByName, so an SSE event does not load the whole table.
	full bool

	mu      sync.Mutex
	loaded  bool
	remotes []*model.Remote // sorted by name, only when loaded from list
	byName  map[string]*model.Remote

	regionsOnce sync.Once
	regions     map[string]bool

	targetsOnce sync.Once
	targets     map[string]*regionLandingTarget
}

// newRemoteCatalog returns a catalog for one task/view lookup. It resolves
// individual remote names on demand and only lists the table when landing
// target resolution needs it.
func (s *Server) newRemoteCatalog() *remoteCatalog {
	return &remoteCatalog{s: s}
}

// newRemoteCatalogBatch returns a catalog that reads the remote table exactly
// once and serves every per-task lookup (aliases, endpoint refs, landing target
// resolution) from that snapshot. Use it for list responses and any loop over
// tasks.
func (s *Server) newRemoteCatalogBatch() *remoteCatalog {
	return &remoteCatalog{s: s, full: true}
}

func (c *remoteCatalog) loadAllLocked() {
	if c.loaded {
		return
	}
	c.loaded = true
	c.byName = map[string]*model.Remote{}
	if c.s == nil || c.s.Store == nil {
		return
	}
	for _, remote := range c.s.Store.ListRemotes() {
		if remote == nil {
			continue
		}
		c.remotes = append(c.remotes, remote)
		c.byName[remote.Name] = remote
	}
	sort.SliceStable(c.remotes, func(i, j int) bool { return c.remotes[i].Name < c.remotes[j].Name })
}

func (c *remoteCatalog) allRemotes() []*model.Remote {
	if c == nil {
		return nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.full = true
	c.loadAllLocked()
	return c.remotes
}

func (c *remoteCatalog) remoteByName(name string) (*model.Remote, bool) {
	if c == nil {
		return nil, false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.full {
		c.loadAllLocked()
		r, ok := c.byName[name]
		return r, ok
	}
	if c.byName == nil {
		c.byName = map[string]*model.Remote{}
	}
	if r, ok := c.byName[name]; ok {
		return r, ok
	}
	if c.s == nil || c.s.Store == nil {
		return nil, false
	}
	r, ok := c.s.Store.GetRemoteByName(name)
	if ok && r != nil {
		c.byName[name] = r
	}
	return r, ok
}

// lookupRemote resolves a remote name through the request catalog when one is
// supplied, or directly from the store for legacy single-shot callers.
func (s *Server) lookupRemote(c *remoteCatalog, name string) (*model.Remote, bool) {
	if c != nil {
		return c.remoteByName(name)
	}
	if s == nil || s.Store == nil {
		return nil, false
	}
	return s.Store.GetRemoteByName(name)
}

// regionExistsInCatalog reports whether code names a built-in or stored custom
// region, using the lazily-loaded one-shot snapshot for custom regions.
func (s *Server) regionExistsInCatalog(c *remoteCatalog, code string) bool {
	code = strings.TrimSpace(code)
	if isBuiltInRegion(code) {
		return true
	}
	if c == nil || !c.full {
		return s.regionExists(code)
	}
	c.regionsOnce.Do(func() {
		c.regions = map[string]bool{}
		if s == nil || s.Store == nil {
			return
		}
		for _, region := range s.Store.ListRegions() {
			if region != nil {
				c.regions[strings.ToLower(strings.TrimSpace(region.Code))] = true
			}
		}
	})
	return c.regions[code]
}

// landingTargetForRegionInCatalog resolves a source region's default landing
// target against the snapshot instead of re-reading the remote table for every
// bound region or task row. It returns the same errors as
// landingTargetForRegion.
func landingTargetForRegionInCatalog(c *remoteCatalog, code string) (*model.Remote, *regionLandingTarget, error) {
	code = strings.ToLower(strings.TrimSpace(code))
	var matches []*model.Remote
	if c != nil {
		for _, remote := range c.allRemotes() {
			if landingSourceRegionsContains(remote, code) {
				matches = append(matches, remote)
			}
		}
	}
	if len(matches) == 0 {
		return nil, nil, fmt.Errorf("区域 %s 未配置默认归档目标端，请填写 destination_fs", code)
	}
	if len(matches) > 1 {
		return nil, nil, fmt.Errorf("区域 %s 配置了多个默认归档目标端，无法确定目标", code)
	}
	target := matches[0]
	if err := validateLandingTargetRemote(target); err != nil {
		return nil, nil, fmt.Errorf("区域 %s 的默认归档目标端不可用: %v", code, err)
	}
	bucket := landingBucketOf(target)
	if err := validateLandingBucketName(bucket); err != nil {
		return nil, nil, fmt.Errorf("区域 %s 的默认归档目标端 %s 缺少有效归档桶: %v", code, target.Name, err)
	}
	return target, &regionLandingTarget{
		RemoteID:   target.ID,
		RemoteName: target.Name,
		Bucket:     bucket,
	}, nil
}

// landingTargetsInCatalog resolves every region that has at least one binding
// in the snapshot once, keyed by region code. A broken or ambiguous binding is
// omitted, matching the availability flag semantics.
func landingTargetsInCatalog(c *remoteCatalog) map[string]*regionLandingTarget {
	if c == nil {
		return map[string]*regionLandingTarget{}
	}
	c.targetsOnce.Do(func() {
		c.targets = map[string]*regionLandingTarget{}
		codes := map[string]bool{}
		for _, remote := range c.allRemotes() {
			for _, code := range landingSourceRegionsOf(remote) {
				codes[code] = true
			}
		}
		for code := range codes {
			if _, target, err := landingTargetForRegionInCatalog(c, code); err == nil && target != nil {
				c.targets[code] = target
			}
		}
	})
	return c.targets
}

// resolveLandingDefaultDestinationInCatalog resolves the path a landing task
// with an omitted destination_fs would get now, against the request snapshot.
// It returns the same errors as resolveLandingDefaultDestination.
func (s *Server) resolveLandingDefaultDestinationInCatalog(c *remoteCatalog, sourceFS, taskID string) (string, *apiError) {
	name := fsSpecRemoteName(sourceFS)
	if name == "" {
		return "", badRequest("landing 省略 destination_fs 时，source_fs 必须引用带区域信息的远端；请填写 destination_fs")
	}
	source, ok := c.remoteByName(name)
	if !ok {
		return "", badRequest(fmt.Sprintf("source_fs 引用的远端 %q 不存在", name))
	}
	region := strings.ToLower(strings.TrimSpace(source.Params[dmRegionParamKey]))
	if region == "" {
		return "", badRequest(fmt.Sprintf("源端远端 %q 未配置区域，无法解析默认归档目标端；请填写 destination_fs", name))
	}
	if !s.regionExistsInCatalog(c, region) {
		return "", badRequest(fmt.Sprintf("源端远端 %q 的区域 %q 不存在，无法解析默认归档目标端", name, region))
	}
	target, _, err := landingTargetForRegionInCatalog(c, region)
	if err != nil {
		return "", badRequest(err.Error())
	}
	bucket := landingBucketOf(target)
	return target.Name + ":" + bucket + "/" + region + "/" + taskID, nil
}
