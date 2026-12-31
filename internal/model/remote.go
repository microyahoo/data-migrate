package model

import (
	"strings"
	"time"
)

// Remote stores credentials for an rclone backend (S3, local, etc.).
// Tasks reference a remote by its Name in source_fs / destination_fs using the
// "remoteName:path" syntax; the control plane resolves this to an rclone
// inline connection string before any rclone RC call.
type Remote struct {
	ID     string            `json:"id" doc:"Remote identifier; use it with the update and delete endpoints."`
	Name   string            `json:"name" doc:"User-chosen label, unique across remotes. Tasks reference the remote by this name, as name:path."`                                                             // user-chosen label, e.g. "my-s3"
	Type   string            `json:"type" doc:"Backend type: local, s3, sftp and other rclone backends."`                                                                                                     // rclone backend type: "s3", "local", "smb", …
	Params map[string]string `json:"params" doc:"Backend configuration. Keys prefixed dm_ are control-plane metadata (for example dm_region), not rclone settings; credentials are stripped for non-admins."` // rclone backend config params, e.g. {"access_key_id": "…"}
	// MountPoints lists preset absolute root paths that share this remote's
	// single connection/credentials (e.g. one SFTP server exposing several
	// mount points). When set, a task picks one mount point as its root at
	// creation time instead of the remote carrying a single fixed Params["root"].
	// For sftp/local these are absolute server-side paths, e.g.
	// ["/sharedfs-a1/share", "/sharedfs-a1/private"].
	MountPoints []string `json:"mount_points,omitempty" doc:"Preset absolute roots served by this remote. When set, a task chooses one as its root and its path must fall under one of them. Empty for network backends addressed by path alone."`
	// AllowedUsers 限制可使用该远端的认证用户名（IAM 登录名，已 ToLower 规范化）。
	// 空表示全部认证用户可用；仅对非管理员生效，管理员不受限制。
	// omitzero 而非 omitempty：nil 表示「该字段对此调用方无意义」（非管理员，
	// 字段整体省略），空切片 [] 表示「白名单为空 = 全部用户可用」，必须原样
	// 下发供前端区分展示。omitempty 会把两者都吞掉。
	AllowedUsers []string    `json:"allowed_users,omitzero" doc:"Usernames allowed to use this remote. Empty means every authenticated user; admins are never restricted. Omitted for non-admins, who cannot see the list."`
	CreatedAt    time.Time   `json:"created_at" doc:"When the remote was created."`
	UpdatedAt    time.Time   `json:"updated_at" doc:"Last time the remote was changed."`
	Sync         *RemoteSync `json:"sync,omitempty" doc:"Progress of the most recent push of this remote's config to Workers. Absent for remotes with no push in flight or recorded."`
}

type RemoteSyncStatus string

const (
	RemoteSyncRunning   RemoteSyncStatus = "running"
	RemoteSyncSucceeded RemoteSyncStatus = "succeeded"
	RemoteSyncFailed    RemoteSyncStatus = "failed"
	RemoteSyncTimedOut  RemoteSyncStatus = "timed_out"
	RemoteSyncSkipped   RemoteSyncStatus = "skipped"
)

type RemoteSyncWorker struct {
	WorkerID string           `json:"worker_id" doc:"Worker the config was pushed to."`
	Status   RemoteSyncStatus `json:"status" enum:"running,succeeded,failed,timed_out,skipped" doc:"Per-worker push result. skipped means the Worker was offline or not connected."`
	Error    string           `json:"error,omitempty" doc:"Why this Worker's push failed or timed out."`
}

// Deadline bounds the UI lock even if the Server restarts during delivery.
type RemoteSync struct {
	ID         string             `json:"id" doc:"Identifier of this sync attempt."`
	Status     RemoteSyncStatus   `json:"status" enum:"running,succeeded,failed,timed_out,skipped" doc:"Overall push status. running means at least one Worker has not reported; timed_out means the deadline passed without a result."`
	StartedAt  time.Time          `json:"started_at" doc:"When the push started."`
	Deadline   time.Time          `json:"deadline" doc:"When the push gives up waiting. A running sync past its deadline is reported as timed_out."`
	FinishedAt *time.Time         `json:"finished_at,omitempty" doc:"When the push reached a terminal state. Absent while running."`
	Workers    []RemoteSyncWorker `json:"workers" doc:"Per-Worker push results."`
}

func (s *RemoteSync) Running(now time.Time) bool {
	return s != nil && s.Status == RemoteSyncRunning && now.Before(s.Deadline)
}

// PublicStatus derives timeout after a crash without relying on a live goroutine.
func (s *RemoteSync) PublicStatus(now time.Time) {
	if s == nil || s.Status != RemoteSyncRunning || now.Before(s.Deadline) {
		return
	}
	s.Status = RemoteSyncTimedOut
	finished := s.Deadline
	s.FinishedAt = &finished
	for i := range s.Workers {
		if s.Workers[i].Status == RemoteSyncRunning {
			s.Workers[i].Status = RemoteSyncTimedOut
			s.Workers[i].Error = "同步超过截止时间，可能因服务重启或工作节点未响应；可重新保存远端重试"
		}
	}
}

// SFTPEnabledParamKey marks a filesystem ("local") remote that also exposes its
// data over SFTP for cross-region access. When "true", the remote is a single
// logical storage carrying both a worker-local mount and an SFTP access method;
// the SFTP connection settings live under the sftp_* Params keys. The SFTP
// server exposes each mount point at the same absolute path, so there is no
// separate server/local root — a cross-region worker reaches the data over SFTP
// at the same path a same-region worker mounts locally.
const SFTPEnabledParamKey = "sftp_enabled"

// FileSystemSFTPEnabled reports whether this is a filesystem remote (Type
// "local") with SFTP access turned on. Such a remote is network-reachable
// (an SFTP endpoint named after the remote is pushed to workers) in addition to
// being locally accessible on same-region workers.
func (r *Remote) FileSystemSFTPEnabled() bool {
	return r != nil && r.Type == "local" && strings.TrimSpace(r.Params[SFTPEnabledParamKey]) == "true"
}

// ResolveTaskPath expands a task's remote-relative path using Params["root"].
// An absolute path already covered by a configured mount point or root is
// preserved, which prevents root from being prefixed twice. An absolute path
// that falls outside every mount point and root is also preserved as-is: for
// a mount-point-less local/SFTP remote the UI lets the user browse to any
// absolute filesystem path (RemotePathPicker's absolutePaths mode), so such a
// path is already the real filesystem path, not something relative to root.
func (r *Remote) ResolveTaskPath(taskPath string) string {
	for _, mountPoint := range r.MountPoints {
		mountPoint = normalizeRemoteRoot(mountPoint)
		if pathWithinRemoteRoot(taskPath, mountPoint) {
			return taskPath
		}
	}
	root := ""
	if r.Params != nil {
		root = normalizeRemoteRoot(r.Params["root"])
	}
	if root == "" {
		if r.Type == "local" {
			if taskPath == "" {
				return "/"
			}
			return "/" + strings.TrimLeft(taskPath, "/")
		}
		return taskPath
	}
	if taskPath == "" {
		return root
	}
	if pathWithinRemoteRoot(taskPath, root) {
		return taskPath
	}
	if strings.HasPrefix(taskPath, "/") {
		return taskPath
	}
	if root == "/" {
		return "/" + taskPath
	}
	return root + "/" + taskPath
}

// rootParam returns the remote's configured root, trimmed. Empty when unset.
func (r *Remote) rootParam() string {
	if r == nil || r.Params == nil {
		return ""
	}
	return normalizeRemoteRoot(r.Params["root"])
}

// RootValue exposes rootParam as-is, so callers outside this package can name the
// configured root in a message instead of re-implementing the trimming rules.
func (r *Remote) RootValue() string {
	return r.rootParam()
}

func normalizeRemoteRoot(root string) string {
	root = strings.TrimSpace(root)
	if root == "" {
		return ""
	}
	if root == "/" {
		return root
	}
	return strings.TrimRight(root, "/")
}

func pathWithinRemoteRoot(path, root string) bool {
	if path == "" || root == "" {
		return false
	}
	if root == "/" {
		return strings.HasPrefix(path, "/")
	}
	return path == root || path == root+"/" || strings.HasPrefix(path, root+"/")
}

// isRootOnlyPath reports whether p denotes "no subdirectory": empty, "/", ".", or
// any run of those ("./", "//", "/./", …). Such spellings are one and the same
// selection, so they must not reach different verdicts.
func IsRootOnlyPath(p string) bool {
	for _, segment := range strings.Split(strings.TrimSpace(p), "/") {
		if segment != "" && segment != "." {
			return false
		}
	}
	return true
}

// equalRemotePath reports whether two remote paths name the same location,
// ignoring "." segments, repeated slashes and trailing slashes. Used to compare a
// user-supplied path against params.root, which is a bare bucket name for S3.
func equalRemotePath(a, b string) bool {
	return cleanSegments(a) == cleanSegments(b)
}

// cleanSegments drops "." and empty segments and joins the rest with "/", so
// "bucket", "bucket/", "bucket/." and "bucket//" all become "bucket".
func cleanSegments(p string) string {
	parts := make([]string, 0, 8)
	for _, seg := range strings.Split(strings.TrimSpace(p), "/") {
		if seg == "" || seg == "." {
			continue
		}
		parts = append(parts, seg)
	}
	return strings.Join(parts, "/")
}

// RootScope describes which root a task path resolved to, so callers can say what
// the user actually selected instead of a generic "the remote root".
type RootScope string

const (
	// RootNone means the path is a real subdirectory: it selects a dataset.
	RootNone RootScope = ""
	// RootFilesystem is the host's own "/" (a local remote with no root config).
	RootFilesystem RootScope = "filesystem"
	// RootMountPoint is a mount point itself, normally a cluster root.
	RootMountPoint RootScope = "mount_point"
	// RootRemoteRoot is the remote's configured params.root — a bucket for object
	// storage, a directory for a filesystem remote.
	RootRemoteRoot RootScope = "remote_root"
	// RootBucket is a whole bucket on a bucket-addressed backend, named by the
	// first path segment rather than by params.root.
	RootBucket RootScope = "bucket"
	// RootService is everything an object-storage remote can see, i.e. all its
	// buckets at once. Strictly larger than any single bucket.
	RootService RootScope = "service"
	// RootEmpty is a remote with a root configured but no path given.
	RootEmpty RootScope = "empty"
)

// RootScopeOf reports which root taskPath selects, or RootNone when it selects a
// dataset below one. The bool is false when the path cannot be normalised (for
// example it tries to escape the root); callers should leave that to the existing
// mount-point validation rather than reporting it here.
//
// 判定在归一化后进行（消解 "." 与重复斜杠），因此 remote:/、remote:/./、remote://
// 与空路径等价。以下都算根：
//
//   - 恰好等于某个挂载点（挂载点通常就是集群根）；
//   - 恰好等于 params.root；
//   - 对象存储上只有桶名、没有桶内前缀的路径；
//   - 归一化后为 "/"。
//
// 空路径的含义取决于这个远端有没有可被整体拷走的根：配了挂载点或 root 时那个根
// 就是范围；local 两者都没配时 ResolveTaskPath 展开成真实的 "/"，即整机根目录；
// 对象存储两者都没配时，远端根是整个服务——列出来的是所有桶，比单个桶还大。
//
// 空路径不能先交给 ResolveTaskPath：cleanRemotePath 只接受以 "/" 开头的路径，而
// 对象存储的 root 是桶名，空路径会被展开成桶名后归一化失败。
func (r *Remote) RootScopeOf(taskPath string) (RootScope, bool) {
	if r == nil {
		return RootNone, false
	}
	if IsRootOnlyPath(taskPath) {
		switch {
		case r.Type == "local" && len(r.MountPoints) == 0 && r.rootParam() == "":
			return RootFilesystem, true
		case len(r.MountPoints) > 0:
			return RootEmpty, true
		case r.rootParam() != "":
			return RootEmpty, true
		case r.BucketAddressed():
			return RootService, true
		}
		return RootNone, true
	}
	resolved := r.ResolveTaskPath(taskPath)
	// 桶最先判定：对象存储按 "bucket[/prefix]" 寻址且不带前导 "/"，cleanRemotePath
	// 会把每个桶名都判成无法归一化，所以桶必须在归一化失败之前用路径段识别。root
	// 是桶名时两者同义；root 是桶内前缀时 ResolveTaskPath 已把相对路径拼到 root 下，
	// 裸桶名不再命中，只有整桶形态（无 root 或 root 即桶名）才走到这里。
	if r.BucketAddressed() && r.BucketOf(resolved) != "" {
		return RootBucket, true
	}
	cleaned, cleanedOK := cleanRemotePath(resolved)
	// 挂载点先于 root 判定：它是比 params.root 更具体的范围，而文件系统远端的这两
	// 个值常常相同，先问 root 会把「挂载点根目录」误报成「配置的根目录」。
	if cleanedOK && r.mountPointFor(cleaned) != "" {
		return RootMountPoint, true
	}
	// 展开后恰好等于 root 也说明用户选的是根：例如只手写了桶名而没有下钻到桶内的
	// 前缀。比较前消解 "." 段与重复斜杠，否则 "bucket/." 会绕过这项检查。
	if root := r.rootParam(); root != "" && equalRemotePath(resolved, root) {
		return RootRemoteRoot, true
	}
	if cleanedOK && cleaned == "/" {
		return RootFilesystem, true
	}
	if !cleanedOK {
		return RootNone, false
	}
	return RootNone, true
}

// BucketAddressed reports whether the backend locates data as "bucket[/prefix]"
// rather than by absolute path, so that the first path segment is the bucket.
// Such a remote can be scoped by a bare bucket name that never appears in
// params.root, and root detection has to read the path to see it.
//
// Filesystem backends (local, sftp) are addressed by absolute path and never have
// this shape. Only backends this control plane actually serves are listed; add one
// here before accepting tasks against a new bucket-addressed type, otherwise its
// bare buckets slip past the scope guard.
func (r *Remote) BucketAddressed() bool {
	if r == nil {
		return false
	}
	switch strings.ToLower(strings.TrimSpace(r.Type)) {
	case "s3":
		return true
	}
	return false
}

// BucketOf returns the bucket a path addresses in full on a bucket-addressed
// backend, or "" when the path names a prefix inside a bucket. Paths are
// "bucket[/prefix]", so exactly one leading segment is the bucket itself; every
// spelling of that segment (trailing slash, "." segments, repeated slashes) is
// recognised.
func (r *Remote) BucketOf(taskPath string) string {
	if !r.BucketAddressed() {
		return ""
	}
	segments := strings.Split(cleanSegments(taskPath), "/")
	if len(segments) == 1 && segments[0] != "" {
		return segments[0]
	}
	return ""
}

// MountPointOf returns the configured mount point taskPath selects exactly, or ""
// when it selects a path below one. Comparison ignores "." segments, repeated
// slashes and trailing slashes.
func (r *Remote) MountPointOf(taskPath string) string {
	if r == nil {
		return ""
	}
	cleaned, ok := cleanRemotePath(r.ResolveTaskPath(taskPath))
	if !ok {
		return ""
	}
	return r.mountPointFor(cleaned)
}

// mountPointFor returns the mount point equal to an already-normalised path.
func (r *Remote) mountPointFor(cleaned string) string {
	for _, mountPoint := range r.MountPoints {
		mount := normalizeRemoteRoot(mountPoint)
		if mount == "" {
			continue
		}
		if cleanedMount, ok := cleanRemotePath(mount); ok && cleaned == cleanedMount {
			return mount
		}
	}
	return ""
}

// IsRemoteRootPath reports whether taskPath selects the remote's own root rather
// than a dataset below it. See RootScopeOf for the distinction.
func (r *Remote) IsRemoteRootPath(taskPath string) (root bool, ok bool) {
	scope, ok := r.RootScopeOf(taskPath)
	return scope != RootNone, ok
}

// TaskPathWithinMountPoints 判断一个 task 路径是否落在该 remote 当前某个挂载点内。
//
// 规则：
//   - remote 没有配置挂载点：返回 true。无挂载点的 local/SFTP remote 允许浏览任意
//     绝对路径（见 ResolveTaskPath 的说明），不施加挂载点约束。
//   - remote 配置了挂载点：路径必须落在其中某个挂载点内才返回 true。
//
// 校验在**归一化后**的路径上做：`..` 与重复斜杠先消解，再与归一化后的挂载点
// 比较。否则 `/mnt/allowed/../../etc/passwd` 的字面前缀仍是 `/mnt/allowed/`，
// 会通过前缀判定却在工作节点上实际读到 `/etc/passwd`。
//
// 相对路径返回 false：配置了挂载点的远端的挂载点是绝对路径，相对路径无法证明
// 落在其中。调用方若确有相对路径语义，应先经 ResolveTaskPath 解析成绝对路径
// 再校验。
//
// 这用于拦截“挂载点被改掉后，仍引用旧挂载点路径的任务”——例如挂载点从
// /mnt/sharedfs01/public-data 改成 /mnt/public-data 后，源/目标路径仍指向旧前缀。
func (r *Remote) TaskPathWithinMountPoints(taskPath string) bool {
	if r == nil || len(r.MountPoints) == 0 {
		return true
	}
	cleaned, ok := cleanRemotePath(taskPath)
	if !ok {
		return false
	}
	for _, mountPoint := range r.MountPoints {
		mount := normalizeRemoteRoot(mountPoint)
		if mount == "" {
			continue
		}
		cleanedMount, mountOK := cleanRemotePath(mount)
		if !mountOK {
			continue
		}
		if pathWithinRemoteRoot(cleaned, cleanedMount) {
			return true
		}
	}
	return false
}

// cleanRemotePath 归一化一个远端路径用于挂载点比较：去掉重复与尾部的 "/"，
// 消解 "." 与 ".."，并拒绝逃出根目录的路径。
//
// 返回 ok=false 表示该路径不能用于挂载点判定：空路径、相对路径（不以 "/" 开头），
// 或 ".." 越过了根（如 "/../etc"）。拒绝而不是尽力归一化，避免把一个越权路径
// 悄悄折叠成合法路径后继续执行。
func cleanRemotePath(p string) (string, bool) {
	p = strings.TrimSpace(p)
	if p == "" || !strings.HasPrefix(p, "/") {
		return "", false
	}
	segments := make([]string, 0, strings.Count(p, "/")+1)
	for _, segment := range strings.Split(p, "/") {
		switch segment {
		case "", ".":
			continue
		case "..":
			if len(segments) == 0 {
				// 试图越过根目录：无法用挂载点约束，直接拒绝。
				return "", false
			}
			segments = segments[:len(segments)-1]
		default:
			segments = append(segments, segment)
		}
	}
	if len(segments) == 0 {
		return "/", true
	}
	return "/" + strings.Join(segments, "/"), true
}
