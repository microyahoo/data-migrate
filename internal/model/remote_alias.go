package model

import (
	"sort"
	"strings"
)

// 控制面元数据键：远端 params 中所有 dm_ 前缀的键都属于控制面配置，
// 不是 rclone 连接参数，下发工作节点前统一剔除（见 api.remoteRCParams）。
//
// 注意这个前缀不是完整的控制面清单：sftp_enabled / local_root /
// dm_key_file 同样不是 rclone 参数，却用裸键混在 params 里，因此
// IsControlPlaneParam 只能识别其中一半，各处仍需另按名字剔除。
// 这是已知的结构问题——控制面元数据与 rclone 参数共用一个 map，导致
// 「这个键谁说了算」无法从数据形状判断，只能在每个入口手工区分
// （同一处 bug 已重复出现三次）。问题描述与拆分方案见
// docs/remote-params-control-plane-split.md，改动前请先读该文档。
const (
	// ControlPlaneParamPrefix 是控制面元数据键的保留前缀（dm_region 等）。
	ControlPlaneParamPrefix = "dm_"

	// PathDisplayParamKey / PathActualParamKey 是「路径前缀别名」的两个配置键：
	//   dm_path_display  用户可见、用于输入与展示的前缀，如 "/mnt/public-data/"；
	//   dm_path_actual   远端真实的物理前缀，如 "/mnt/public-data-a1/"。
	// 入口把 display 形态换成 actual 形态后执行，出口再把 actual 还原成 display。
	// 两者同现才生效（见 PathAliasEnabled）。这是本功能的**唯一配置来源**，
	// 不写入数据库列，也不进入 rclone 参数。
	PathDisplayParamKey = "dm_path_display"
	PathActualParamKey  = "dm_path_actual"
)

// IsControlPlaneParam 判断一个 params 键是否属于控制面元数据（dm_ 前缀）。
// api 层用它统一剥离工作节点配置、并决定非管理员可见的参数子集。
func IsControlPlaneParam(key string) bool {
	return strings.HasPrefix(key, ControlPlaneParamPrefix)
}

// PathDisplayValue 返回 trim 后的前端可见前缀；未配置时为空串。
func (r *Remote) PathDisplayValue() string {
	if r == nil {
		return ""
	}
	return strings.TrimSpace(r.Params[PathDisplayParamKey])
}

// PathActualValue 返回 trim 后的实际前缀；未配置时为空串。
func (r *Remote) PathActualValue() string {
	if r == nil {
		return ""
	}
	return strings.TrimSpace(r.Params[PathActualParamKey])
}

// PathAliasEnabled 返回远端是否启用了路径别名：两个键都非空且不相等。
// 这是所有入口/出口转换的总开关：未启用时全部转换函数都是恒等函数，
// 因此未配置别名的远端行为与历史版本逐字节一致。
func (r *Remote) PathAliasEnabled() bool {
	if r == nil {
		return false
	}
	display, actual := r.PathDisplayValue(), r.PathActualValue()
	return display != "" && actual != "" && display != actual
}

// aliasPrefixMatch 判断 path 是否以 prefix 开头，且按**路径段边界**命中：
// path 恰好等于 prefix，或 prefix 之后紧跟 "/"。
//
// 纯字符前缀匹配（strings.HasPrefix）会在 prefix 没有尾随 "/" 时误伤兄弟路径：
// display="/sharedfs" 会把 "/sharedfs-x" 当成命中，
// 改写后指向另一个桶/目录。按段判断则不会。prefix 自带尾随 "/" 时（目录型配置）
// 两种判定等价，因此两种写法都能正确工作。
func aliasPrefixMatch(path, prefix string) bool {
	if prefix == "" {
		return false
	}
	if !strings.HasPrefix(path, prefix) {
		return false
	}
	return len(path) == len(prefix) || strings.HasSuffix(prefix, "/") || path[len(prefix)] == '/'
}

// aliasJoin 把 prefix 与 tail 拼成一个路径，保证两者之间恰好一个 "/"。
//
// 拼接必须与配置里尾斜杠的写法无关，否则 display="/bucket/"、actual="bucket"
// 这样的组合在 tail="-x" 时会拼出 "bucket-x"，抹掉段边界并与兄弟桶同名，
// 出口也无法判断它到底是别名形态还是真实形态。normalize 后拼接消除了这种歧义：
// 两种写法都得到 "bucket/-x"。
func aliasJoin(prefix, tail string) string {
	if tail == "" {
		return prefix
	}
	return strings.TrimRight(prefix, "/") + "/" + strings.TrimLeft(tail, "/")
}

// aliasTail 返回 path 去掉 prefix 之后的部分（保留其前导 "/" 语义，交给
// aliasJoin 统一处理分隔符）；调用前须先通过 aliasPrefixMatch。
func aliasTail(path, prefix string) string {
	if len(path) <= len(prefix) {
		return ""
	}
	return path[len(prefix):]
}

// ApplyPathAlias 入口替换（纯函数）：p 为空 → (actual, true)（别名根）；
// p 按路径段命中 display → (actual 与 tail 拼接, true)；其它 → (p, false) 原样透传。
// 未启用别名时恒等返回。true 只表示「发生了替换」，调用方无需关心。
//
// 匹配按路径段边界进行（见 aliasPrefixMatch），拼接按 aliasJoin 归一，因此
// display / actual 带不带尾随 "/" 都能正确工作：
//
//	display="/sharedfs"
//	  /sharedfs      → actual          （别名根）
//	  /sharedfs/a    → actual/a
//	  /sharedfs-x    → 原样（兄弟路径，不误伤）
//
//	display="/sharedfs/"（带尾斜杠）
//	  行为相同；省略尾斜杠的 /sharedfs 也识别为别名根。
//
// 建议配置时让 display 与 actual 的尾随 "/" 风格一致（例如都写成目录形式
// "/a/" → "/b/"，或都写成前缀形式 "/a" → "b"）：语义最清晰、最容易核对。
// 不一致也不会出错，归一化拼接保证了正确性。
func (r *Remote) ApplyPathAlias(p string) (string, bool) {
	if !r.PathAliasEnabled() {
		return p, false
	}
	display, actual := r.PathDisplayValue(), r.PathActualValue()
	if p == "" {
		// 空路径在启用别名的远端上解释为别名根：直接替换为 actual。
		return actual, true
	}
	if aliasPrefixMatch(p, display) {
		return aliasJoin(actual, aliasTail(p, display)), true
	}
	// display 以 "/" 结尾但调用方省略了它：/tmp-alias 对应 display="/tmp-alias/"。
	trimmedDisplay := strings.TrimRight(display, "/")
	if trimmedDisplay != "" && aliasPrefixMatch(p, trimmedDisplay) {
		return aliasJoin(actual, aliasTail(p, trimmedDisplay)), true
	}
	return p, false
}

// RestorePathAlias 出口还原：p 为空、已处于 display 形态 → 原样（幂等）；
// p 按路径段命中 actual → display 与 tail 拼接；否则原样（actual 之外的历史路径
// 保持原形态）。未启用别名时恒等返回。
//
// 还原出的根路径保持配置里 display 的原样写法（含尾随 "/"），不从 actual 反推，
// 否则 display="/sharedfs/" 的远端会把根还原成缺少尾斜杠的形态，
// 与配置和前端展示不一致。
func (r *Remote) RestorePathAlias(p string) string {
	if !r.PathAliasEnabled() || p == "" {
		return p
	}
	display, actual := r.PathDisplayValue(), r.PathActualValue()
	// 已是 display 形态（含省略尾斜杠的写法）：原样返回，保持幂等。
	if aliasPrefixMatch(p, display) || strings.TrimRight(p, "/") == strings.TrimRight(display, "/") {
		return p
	}
	if !aliasPrefixMatch(p, actual) {
		return p
	}
	if tail := aliasTail(p, actual); tail != "" {
		return aliasJoin(display, tail)
	}
	return display // 根路径：保持配置形态
}

// ValidatePathActualWithinMountPoints 校验规范化（去尾部 "/"，"/" 保持）后的
// actual 是该 local 远端每个非空挂载点的**字符串前缀**（D5）。按 D2 的
// 逐字符语义：`/mn` 是 `/mnt/path1` 的前缀（允许），`/mntx` 不是（拒绝）。
// 该性质保证每个挂载点都能无损写成 display 形态
// （display + mount[len(actual):]），前端挂载点下拉与目录浏览才能来回切换。
// 未启用别名时返回 true；local 远端「至少一个挂载点」的校验由 validateRemote 负责。
func (r *Remote) ValidatePathActualWithinMountPoints() bool {
	if !r.PathAliasEnabled() {
		return true
	}
	actual := normalizeRemoteRoot(r.PathActualValue())
	if actual == "" {
		return false
	}
	if actual == "/" {
		return true
	}
	for _, mountPoint := range nonEmptyRemoteMountPoints(r.MountPoints) {
		mount := normalizeRemoteRoot(mountPoint)
		if mount == "" {
			continue
		}
		if !strings.HasPrefix(mount, actual) {
			return false
		}
	}
	return true
}

// nonEmptyRemoteMountPoints 返回 trim 后非空的挂载点切片（model 层副本，
// 避免 model→api 依赖）。
func nonEmptyRemoteMountPoints(mountPoints []string) []string {
	out := make([]string, 0, len(mountPoints))
	for _, mountPoint := range mountPoints {
		if mountPoint = strings.TrimSpace(mountPoint); mountPoint != "" {
			out = append(out, mountPoint)
		}
	}
	return out
}

// DefaultsDisabledParamKey is the control-plane key recording which offered
// remote-default parameters this remote's operator declined.
//
// It exists because a declined default and "the server default no longer offers
// that key" are otherwise indistinguishable in params: both simply lack the key.
// Recording the refusal lets the console show "已关闭" instead of "未设置", and
// keeps a later config change from silently re-enabling a setting the operator
// deliberately turned off.
//
// The value is a comma-separated sorted key list, so it stays readable in the
// params table and in diffs. It is control-plane metadata: the dm_ prefix keeps
// it out of the rclone config pushed to Workers.
const DefaultsDisabledParamKey = "dm_defaults_disabled"

// DefaultsDisabled returns the set of default keys the remote's operator turned
// off. Missing or malformed values yield an empty set.
func (r *Remote) DefaultsDisabled() map[string]bool {
	out := map[string]bool{}
	if r == nil {
		return out
	}
	for _, key := range strings.Split(r.Params[DefaultsDisabledParamKey], ",") {
		if key = strings.TrimSpace(key); key != "" {
			out[key] = true
		}
	}
	return out
}

// SetDefaultsDisabled records the declined default keys, dropping empty entries
// and duplicates while keeping a stable order so the stored value does not churn
// between saves. An empty set removes the key entirely, keeping params clean for
// the common case of a remote that accepts every default.
func (r *Remote) SetDefaultsDisabled(keys []string) {
	if r == nil {
		return
	}
	seen := map[string]bool{}
	unique := make([]string, 0, len(keys))
	for _, key := range keys {
		if key = strings.TrimSpace(key); key != "" && !seen[key] {
			seen[key] = true
			unique = append(unique, key)
		}
	}
	if r.Params == nil {
		r.Params = map[string]string{}
	}
	if len(unique) == 0 {
		delete(r.Params, DefaultsDisabledParamKey)
		return
	}
	sort.Strings(unique)
	r.Params[DefaultsDisabledParamKey] = strings.Join(unique, ",")
}
