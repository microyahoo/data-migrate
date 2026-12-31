package api

import (
	"fmt"
	"strings"

	"github.com/microyahoo/dataflux/internal/model"
)

// 本文件是「远端路径前缀别名（remote prefix alias）」的**唯一转换实现处**。
// 配置来自远端 params 的两个 dm_ 键（见 model.PathDisplayParamKey / PathActualParamKey）。
//
// 维护约定（新增入口/出口时照此接入，不要另写转换逻辑）：
//
//	入口（用户提交的路径 → 内部 actual 形态）：单个字段调用 aliasFSIn，批量字段用
//	aliasFSFieldsIn；list-dirs/list-files 用 aliasFSBrowse、stat 用 aliasFSStat 处理
//	「fs 根 + remote 子路径」两处；内联 filter_paths 用 aliasFilterPathsIn。校验函数
//	（validateFSMountPoint）内部也会调用一次，保证任何「路径可用性」判断都看到
//	actual 形态。
//
//	出口（内部 actual 形态 → 用户可见 display 形态）：任务视图调用 aliasTaskView；
//	洞察/差异清单视图调用 aliasDiffManifestView；单纯路径字符串用 aliasFSOut；
//	「fs + 相对前缀」拼出的完整路径用 aliasResolvedDisplay（分片全路径、CSV）。
//
//	未配置别名的远端、未命中前缀的路径：以上函数全部恒等，行为与历史版本一致。

// aliasRemote 解析 "remote:path" 并返回启用了别名的远端、远端名与路径部分。
// 不是 "remote:path" 形态、远端不存在或未配置别名 → ok=false。
func (s *Server) aliasRemote(fs string) (remote *model.Remote, name, path string, ok bool) {
	return s.aliasRemoteFrom(nil, fs)
}

// aliasRemoteFrom is aliasRemote against a request-scoped remote catalog, so
// task view construction does not re-read the remote table for every path.
func (s *Server) aliasRemoteFrom(c *remoteCatalog, fs string) (remote *model.Remote, name, path string, ok bool) {
	colon := strings.IndexByte(fs, ':')
	if colon <= 0 {
		return nil, "", fs, false
	}
	r, found := s.lookupRemote(c, fs[:colon])
	if !found || !r.PathAliasEnabled() {
		return nil, "", fs[colon+1:], false
	}
	return r, fs[:colon], fs[colon+1:], true
}

// aliasFSIn 入口替换：remote:path 的路径部分命中 display 前缀时换成 actual 前缀。
// 未配置别名或未命中 → 原样返回。
func (s *Server) aliasFSIn(fs string) string {
	r, name, path, ok := s.aliasRemote(fs)
	if !ok {
		return fs
	}
	converted, _ := r.ApplyPathAlias(path)
	return name + ":" + converted
}

// aliasFSFieldsIn 对一组 fs 字段依次做入口替换（nil 与空串跳过）。
func (s *Server) aliasFSFieldsIn(fs ...*string) {
	for _, f := range fs {
		if f == nil || *f == "" {
			continue
		}
		*f = s.aliasFSIn(*f)
	}
}

// aliasFSBrowse 归一化 fs 目录浏览端点（list-dirs / list-files）的两个入参。
//
// rclone 的语义是「fs = 根，remote = 相对子路径」，两者不能同时替换：
//   - remote 非空（目录浏览器逐级浏览）：只替换 remote 子路径；
//   - remote 为空（完整路径放在 fs 里，如 checkPath）：替换 fs 的路径部分；
//     空路径（name:）在已配置别名的远端上视为别名根。
//
// list 端点额外去掉 remote 的尾斜杠：rclone 的 operations/list 在 bucket 后端
// （Ceph/S3 实测）收到以 "/" 结尾的 remote 时会把该前缀当成不存在的对象，返回空
// 列表。同名对象/前缀目录的目录形态由 list 处理器按需重试，见
// listTopLevelForBrowse。
func (s *Server) aliasFSBrowse(fs, remote string) (string, string) {
	fs, converted := s.aliasFSBrowseParts(fs, remote)
	if converted == "" {
		return fs, ""
	}
	return fs, strings.TrimRight(converted, "/")
}

// aliasFSStat 归一化 /api/fs/stat 的两个入参：别名替换与 aliasFSBrowse 相同，
// 但只对 bucket 后端保留 remote 的尾斜杠。bucket 后端的 operations/stat 用尾斜杠
// 区分「同名对象」与「前缀目录」：split 形态 fs=remote:&remote=path/ 必须按目录
// 探测，若像 list 端点一样剪掉尾斜杠，就会与完整路径形态得到相反的 is_dir。
//
// 其它后端不能保留 remote 的尾斜杠：split 形态在本次改造前由 aliasFSBrowse 统一
// 裁掉，例如 fs=nas:&remote=/data/file.txt/ 实际探测的是文件本身；保留 "/" 会让
// localStatPathForWorker 把 file.txt/ 交给 os.Lstat，POSIX 返回 ENOTDIR，Agent 按
// 三态契约归为 UNKNOWN，接口从「文件存在」变成 502。这里只恢复 remote 的裁剪，
// 不改写完整路径形态 fs=nas:/data/file.txt/ 的 fs 字符串：该形态不走 remote，
// 改造前也会在 POSIX lstat 报 ENOTDIR（普通文件选择不会为本地路径补尾斜杠），本次
// 不为它放宽 POSIX 语义；bucket 的完整路径形态仍保留尾斜杠以区分目录。
func (s *Server) aliasFSStat(fs, remote string) (string, string) {
	if s.fsBucketAddressed(fs) {
		return s.aliasFSBrowseParts(fs, remote)
	}
	return s.aliasFSBrowse(fs, remote)
}

// aliasFSBrowseParts 只做别名替换，不改变路径本身的尾斜杠写法。
func (s *Server) aliasFSBrowseParts(fs, remote string) (string, string) {
	if remote == "" {
		return s.aliasFSIn(fs), ""
	}
	converted := remote
	if r, _, _, ok := s.aliasRemote(fs); ok {
		converted, _ = r.ApplyPathAlias(remote)
	}
	return fs, converted
}

// aliasFilterPathsIn 把入口 filter_paths 中「命中源远端 display 前缀」的绝对行
// 转换为真实形态，便于其后的 normalizeInlineFilterPaths 以真实源根做相对化；
// 相对行、其它远端行、空白行原样保留（D4 透传语义）。
func (s *Server) aliasFilterPathsIn(sourceFS string, paths []string) []string {
	if len(paths) == 0 {
		return paths
	}
	r, _, _, ok := s.aliasRemote(sourceFS)
	if !ok {
		return paths
	}
	display := strings.TrimPrefix(r.PathDisplayValue(), "/")
	actual := r.PathActualValue()
	out := make([]string, 0, len(paths))
	for _, p := range paths {
		trimmed := strings.TrimSpace(p)
		if trimmed == "" || !strings.HasPrefix(trimmed, "/") {
			out = append(out, p)
			continue
		}
		abs := trimmed[1:] // 去掉绝对路径前导 "/"，与展示前缀比较
		if abs != display && !strings.HasPrefix(abs, display) {
			out = append(out, p)
			continue
		}
		converted := actual
		if len(abs) > len(display) {
			converted += abs[len(display):]
		}
		out = append(out, "/"+converted)
	}
	return out
}

// aliasFSOut 出口还原：把 actual 形态的 "remote:path" 还原为 display 形态展示。
// 找不到远端、未配置别名、路径不在 actual 前缀下 → 原样返回。
func (s *Server) aliasFSOut(fs string) string {
	return s.aliasFSOutFrom(nil, fs)
}

// aliasFSOutFrom is aliasFSOut using the request catalog for remote lookup.
func (s *Server) aliasFSOutFrom(c *remoteCatalog, fs string) string {
	r, name, path, ok := s.aliasRemoteFrom(c, fs)
	if !ok {
		return fs
	}
	return name + ":" + r.RestorePathAlias(path)
}

// aliasResolvedDisplay 计算「fs + 相对子路径」的展示形态：先按别名配置还原，
// 再按既有规则解析为最终展示路径（local 远端解析为宿主机绝对路径）。
// 分片全路径与洞察 CSV 共用本函数，保证两处口径一致。
func (s *Server) aliasResolvedDisplay(fs, relativePrefix string) string {
	return s.ResolveFs(s.aliasFSOut(joinFsPath(fs, relativePrefix)))
}

// aliasTaskView 在**视图副本**上执行出口还原：SourceFS / DestinationFS /
// ManifestSource 从 actual 形态还原为 display 形态。绝不落库、绝不触碰执行对象。
//
// FilterPaths 不需要还原：内联条目在入库前已相对化到源根，别名只改变源根前缀，
// 相对部分不变。
func (s *Server) aliasTaskView(task *model.Task) {
	s.aliasTaskViewWithCatalog(nil, task)
}

// aliasTaskViewWithCatalog is aliasTaskView using the request catalog, so a
// list of tasks needs no per-task remote lookups.
func (s *Server) aliasTaskViewWithCatalog(c *remoteCatalog, task *model.Task) {
	if task == nil {
		return
	}
	task.SourceFS = s.aliasFSOutFrom(c, task.SourceFS)
	task.DestinationFS = s.aliasFSOutFrom(c, task.DestinationFS)
	task.ManifestSource = s.aliasFSOutFrom(c, task.ManifestSource)
}

// aliasDiffManifestView 在洞察/差异清单视图上执行出口还原，返回浅拷贝，
// 不修改 store 持有的对象。
func (s *Server) aliasDiffManifestView(t *model.DiffManifestTask) *model.DiffManifestTask {
	if t == nil {
		return nil
	}
	clone := *t
	clone.SourceFS = s.aliasFSOut(clone.SourceFS)
	clone.DestinationFS = s.aliasFSOut(clone.DestinationFS)
	clone.ManifestFS = s.aliasFSOut(clone.ManifestFS)
	return &clone
}

// validateRemoteAliasParams 从远端 params 读取并校验别名配置，校验通过后把
// TrimSpace 后的值写回 params（存储即规范值）；两个键都为空时删除它们。
//
// 规则（文档 §2.2）：
//  1. 同现：两个键同时为空，或同时非空；只给一个 → 400；
//  2. 都不含 ':'、不含空白字符；
//  3. 两者不相等；
//  4. 真实路径不能以展示路径开头：否则 actual 形态会再次命中 display，重复替换；
//  5. local 远端：真实路径必须是绝对路径，且是每个非空挂载点的字符串前缀（D5）；
//  6. s3 等其它远端：真实路径不要求以 "/" 开头。
func validateRemoteAliasParams(remote *model.Remote) error {
	if remote == nil {
		return nil
	}
	if remote.Params == nil {
		remote.Params = map[string]string{}
	}
	display := strings.TrimSpace(remote.Params[model.PathDisplayParamKey])
	actual := strings.TrimSpace(remote.Params[model.PathActualParamKey])
	if display == "" && actual == "" {
		delete(remote.Params, model.PathDisplayParamKey)
		delete(remote.Params, model.PathActualParamKey)
		return nil
	}
	if display == "" || actual == "" {
		return fmt.Errorf("%s 与 %s 必须同时填写，或同时留空", model.PathDisplayParamKey, model.PathActualParamKey)
	}
	for _, field := range []struct{ key, value string }{
		{model.PathDisplayParamKey, display},
		{model.PathActualParamKey, actual},
	} {
		if strings.Contains(field.value, ":") {
			return fmt.Errorf("%s 不能包含 \":\" 字符", field.key)
		}
		if strings.IndexFunc(field.value, isPathAliasWhitespace) >= 0 {
			return fmt.Errorf("%s 不能包含空白字符", field.key)
		}
	}
	if display == actual {
		return fmt.Errorf("%s 与 %s 不能相同（恒等映射无意义）", model.PathDisplayParamKey, model.PathActualParamKey)
	}
	// TODO(alias-trailing-slash): 目前只「强烈建议」两端都以 "/" 结尾，不做强制。
	//
	// 不强制时有一个已知坏形态：dm_path_actual 带尾斜杠、而调用方传入的实际根路径
	// 不带（例如配置 "/tmp/data/"、source_fs 写 "remote:/tmp/data"）。此时
	// RestorePathAlias 逐字符匹配失败，displayPathForResolved 返回空，Agent 拿不到
	// display 前缀，清单里所有「显示形态」的绝对行都会被判 outside_root（文件其实
	// 存在）。两端都不带斜杠、或两端都带斜杠时不受影响；带斜杠的 display + 不带斜杠
	// 的 actual 也不受影响（还原只比对 actual）。
	//
	// 改成强制会拒掉存量远端（保存时才校验），对外部自动化也是破坏性变更，所以需要
	// 单独一个 commit：先加校验 + 迁移说明，再改 UI。设计记录见
	// docs/remote-prefix-alias.md「尾斜杠约定」一节。
	if strings.HasPrefix(actual, display) {
		return fmt.Errorf("%s 不能以 %s 开头（否则真实路径会被重复替换）", model.PathActualParamKey, model.PathDisplayParamKey)
	}
	if remote.Type == "local" {
		if !strings.HasPrefix(actual, "/") {
			return fmt.Errorf("文件系统远端的 %s 必须是绝对路径（以 \"/\" 开头）", model.PathActualParamKey)
		}
		probe := &model.Remote{Type: "local", MountPoints: remote.MountPoints, Params: map[string]string{
			model.PathDisplayParamKey: display, model.PathActualParamKey: actual,
		}}
		if !probe.ValidatePathActualWithinMountPoints() {
			return fmt.Errorf("%s 必须是该远端每个挂载点的字符串前缀，例如 /mnt/、/mn 或 /", model.PathActualParamKey)
		}
	}
	remote.Params[model.PathDisplayParamKey] = display
	remote.Params[model.PathActualParamKey] = actual
	return nil
}

// isPathAliasWhitespace 判定路径配置字段内部的空白字符。
func isPathAliasWhitespace(r rune) bool {
	return r == ' ' || r == '\t' || r == '\n' || r == '\r'
}
