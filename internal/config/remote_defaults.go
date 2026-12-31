package config

import (
	"fmt"
	"sort"
	"strings"

	"github.com/microyahoo/dataflux/internal/rclonemodel"
)

// RemoteDefaultsConfig holds the per-backend rclone parameter defaults that the
// console offers when a remote is created or edited.
//
// The values are *candidates*, not forced settings. A remote records which of
// them it accepted in params, and which it explicitly declined in
// model.DefaultsDisabledParamKey, so an operator can see and change the decision
// per remote instead of inheriting an invisible, code-level default.
//
// Leaving a section out keeps the built-in defaults below, so an existing
// deployment behaves exactly as before this became configurable.
type RemoteDefaultsConfig struct {
	S3   map[string]string `toml:"s3"`
	SFTP map[string]string `toml:"sftp"`
}

// Built-in defaults. env_auth, no_check_bucket and the four sftp values were
// previously hard-coded in internal/api (applySFTPDefaults and remoteRCParams)
// and remain here as the fallback, so a server that writes no
// [remote_defaults.*] section keeps the values it had before this became
// configurable.
//
// disable_checksum is the exception: it is a deliberate behaviour change, not a
// preserved one. It is sent as a fallback to s3 remotes whose params lack the
// key, so an existing remote also stops pre-hashing uploads — the storage of a
// remote is never rewritten, but its upload behaviour does change.
//
// That trade-off is unresolved rather than settled: skipping the pre-pass avoids
// a large upload looking stalled, but it also means the object carries no MD5, so
// a verify-by-checksum conflict policy has nothing to compare against on s3. The
// value here is a default, not a hard-coded decision, and an operator who needs
// the hash back can set it to "false" in [remote_defaults.s3] or decline it per
// remote. Deciding the hash policy itself is separate work.
//
// chunk_size is also sent as a fallback: existing s3 remotes that never set it
// start using 64Mi chunks on the next push, while their stored params stay as
// they are. An operator can decline it per remote or remove it from the config.
var (
	builtinS3RemoteDefaults = map[string]string{
		// 不开环境凭证探测：工作节点上通常没有 AWS_* 环境变量，探测会报错。
		"env_auth": "false",
		// 上传前不再对目标桶发 CreateBucket/HeadBucket。files-from 传输带
		// --no-traverse，rclone 拿不到"桶已存在"的缓存，会对每个对象发一次
		// CreateBucket；部分网关（Ceph RGW）即使桶已存在也按配额校验，直接
		// 回 TooManyBuckets，导致整个任务上传失败。
		"no_check_bucket": "true",
		// 上传前不预先计算整个文件的 MD5。rclone 默认要先读完整个文件算出 MD5
		// 才发出第一个字节，大文件因此长时间"看起来没开始传"；关掉后按流式上传，
		// 代价是该对象不再带 MD5 元数据（ETag 在多段上传场景本来也不是 MD5）。
		"disable_checksum": "true",
		// 多段上传分片大小。rclone 默认 5Mi，大文件会产生大量分片请求；
		// 64Mi 在默认 upload_concurrency=4 时每个文件最多缓冲 256Mi。
		rclonemodel.S3ChunkSizeParam: rclonemodel.DefaultS3ChunkSize,
	}
	builtinSFTPRemoteDefaults = map[string]string{
		// 关闭 SFTP 侧 hash 能力探测：一次 SSH exec 加一次整文件重读，小文件
		// 场景下是主要性能瓶颈。代价是 --checksum 失去可比 hash。
		"disable_hashcheck": "true",
		"idle_timeout":      "0",
		"connections":       "90",
		"set_modtime":       "false",
	}
)

// keys whose value is a credential; never echoed back in the candidate list.
var remoteDefaultSecretKeys = map[string]struct{}{
	"secret_access_key": {},
	"pass":              {},
	"key_pem":           {},
	"key_file_pass":     {},
}

// Resolved returns the effective defaults per backend: the compiled-in values
// overlaid with whatever the config file specifies. A key present in the file
// wins even when it is set to the empty string, so a deployment can drop a
// default by assigning it an empty value.
//
// Resolved only merges maps and returns values as stored. Validation and
// canonicalization (for example s3 chunk_size "32M" -> "32Mi") happen once in
// Normalize; callers should hold a normalized config rather than re-parse here.
func (c RemoteDefaultsConfig) Resolved() map[string]map[string]string {
	return map[string]map[string]string{
		"s3":   mergeParams(builtinS3RemoteDefaults, c.S3),
		"sftp": mergeParams(builtinSFTPRemoteDefaults, c.SFTP),
	}
}

// ForType returns the defaults for one backend type. The result is always a
// non-nil map, empty when the type has no defaults section; callers should test
// len() rather than compare against nil.
//
// Empty values are dropped here, not just in Candidates and DefaultsForApply:
// setting a key to "" is the documented way to remove a default, and the values
// returned by this method go straight into the rclone config. Passing "" through
// would send an empty value for a boolean option instead of omitting it — a
// different thing to every backend, and the exact opposite of what the operator
// asked for.
func (c RemoteDefaultsConfig) ForType(backendType string) map[string]string {
	resolved := c.Resolved()[normalizeDefaultType(backendType)]
	out := make(map[string]string, len(resolved))
	for key, value := range resolved {
		if strings.TrimSpace(value) == "" {
			continue
		}
		out[key] = value
	}
	return out
}

// Normalize validates the configured sections and returns a copy with editable
// values in canonical form. Most values are passed to rclone verbatim; the
// exception is s3 chunk_size, which the console edits as an integer number of
// Mi and which the Worker would otherwise reject at push time. Invalid keys or
// values are reported here rather than dropped, so no later reader has to guess
// whether an earlier validation already saw the same value.
func (c RemoteDefaultsConfig) Normalize() (RemoteDefaultsConfig, error) {
	normalized := RemoteDefaultsConfig{
		S3:   copyParams(c.S3),
		SFTP: copyParams(c.SFTP),
	}
	for _, backendType := range []string{"s3", "sftp"} {
		for key, value := range normalized.raw(backendType) {
			if strings.TrimSpace(key) == "" {
				return RemoteDefaultsConfig{}, fmt.Errorf("remote_defaults.%s contains an empty key", backendType)
			}
			if !rclonemodel.RemoteParameterAllowed(backendType, key) {
				return RemoteDefaultsConfig{}, fmt.Errorf("remote_defaults.%s.%s is not an rclone parameter for %s", backendType, key, backendType)
			}
			// A credential has no business being a default: DefaultsForApply would
			// copy it into every new remote's params, and rcParams forwards params
			// to every Worker untouched — so one line here would hand the same
			// secret to every remote and every Worker, invisibly. Reject it at
			// startup instead of filtering it later, because silently ignoring a
			// key an operator wrote is its own kind of wrong.
			if _, secret := remoteDefaultSecretKeys[key]; secret {
				return RemoteDefaultsConfig{}, fmt.Errorf("remote_defaults.%s.%s is a credential; defaults are for tuning, not for distributing secrets", backendType, key)
			}
			if backendType == "s3" && key == rclonemodel.S3ChunkSizeParam && strings.TrimSpace(value) != "" {
				mi, err := rclonemodel.ParseS3ChunkSizeMi(value)
				if err != nil {
					return RemoteDefaultsConfig{}, fmt.Errorf("remote_defaults.%s.%s: %w", backendType, key, err)
				}
				normalized.S3[key] = fmt.Sprintf("%dMi", mi)
			}
		}
	}
	return normalized, nil
}

// Validate rejects keys that cannot be offered as candidates and values the
// console cannot safely edit. Use Normalize when the canonical result is needed.
func (c RemoteDefaultsConfig) Validate() error {
	_, err := c.Normalize()
	return err
}

// Candidate is one default offered to the console, with everything the form
// needs to render it without hard-coding knowledge of rclone.
type Candidate struct {
	Key   string `json:"key"`
	Value string `json:"value"`
	// Label is a short Chinese description shown beside the switch.
	Label string `json:"label"`
	// Description explains the trade-off of accepting the default.
	Description string `json:"description,omitempty"`
}

// Candidates returns the offerable defaults for a backend type, sorted by key.
// Empty values are skipped: assigning "" would send an empty rclone setting
// rather than omit it, which is a different thing on several backends.
func (c RemoteDefaultsConfig) Candidates(backendType string) []Candidate {
	resolved := c.Resolved()[normalizeDefaultType(backendType)]
	out := make([]Candidate, 0, len(resolved))
	for key, value := range resolved {
		if strings.TrimSpace(value) == "" {
			continue
		}
		if _, secret := remoteDefaultSecretKeys[key]; secret {
			continue
		}
		label := remoteDefaultLabels[key]
		if label == "" {
			label = key
		}
		out = append(out, Candidate{
			Key:         key,
			Value:       value,
			Label:       label,
			Description: remoteDefaultDescriptions[key],
		})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Key < out[j].Key })
	return out
}

// DefaultsForApply returns the defaults to write into a brand-new remote of the
// given backend type, honouring the caller's per-key opt-out. Disabled keys are
// omitted from the result; the caller records them separately so the console can
// show "declined" instead of "not configured".
func (c RemoteDefaultsConfig) DefaultsForApply(backendType string, disabled map[string]bool) map[string]string {
	out := map[string]string{}
	for key, value := range c.Resolved()[normalizeDefaultType(backendType)] {
		if strings.TrimSpace(value) == "" || disabled[key] {
			continue
		}
		out[key] = value
	}
	return out
}

// raw returns the section as written in the config file (no built-ins).
func (c RemoteDefaultsConfig) raw(backendType string) map[string]string {
	if backendType == "s3" {
		return c.S3
	}
	return c.SFTP
}

// normalizeDefaultType maps an rclone backend type to a defaults section. A
// filesystem remote with SFTP enabled is pushed as an sftp backend, and that is
// the caller's responsibility to resolve before asking for defaults; unknown
// types simply have no section.
func normalizeDefaultType(backendType string) string {
	switch strings.ToLower(strings.TrimSpace(backendType)) {
	case "s3":
		return "s3"
	case "sftp":
		return "sftp"
	}
	return ""
}

func copyParams(in map[string]string) map[string]string {
	out := make(map[string]string, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}

func mergeParams(builtin, override map[string]string) map[string]string {
	out := copyParams(builtin)
	for k, v := range override {
		out[k] = v
	}
	return out
}

// remoteDefaultLabels and remoteDefaultDescriptions carry the console wording for
// the keys this server knows how to explain. A key configured by an operator but
// missing here still shows up as a candidate, labelled with its rclone key, so
// adding a default never requires a code change just to make it visible.
var remoteDefaultLabels = map[string]string{
	"env_auth":          "禁用环境凭证探测",
	"disable_checksum":  "上传前不预计算 MD5",
	"no_check_bucket":   "跳过目标桶存在性检查",
	"chunk_size":        "S3 上传分片大小",
	"disable_hashcheck": "关闭 SFTP hash 能力探测",
	"idle_timeout":      "SFTP 空闲超时",
	"connections":       "SFTP 并发连接数",
	"set_modtime":       "不同步目标文件修改时间",
}

var remoteDefaultDescriptions = map[string]string{
	"env_auth":          "工作节点上通常没有 AWS_* 环境变量，开启探测会直接报错。使用显式 access_key_id / secret_access_key 时应保持关闭。",
	"disable_checksum":  "rclone 默认先读完整个文件算出 MD5 才发出第一个字节，大文件因此长时间看起来没开始传；关闭后改为流式上传。代价是该对象不再带 MD5 元数据——多段上传的 ETag 本来也不是 MD5，因此「MD5 校验覆盖」对这类对象本就不适用。",
	"no_check_bucket":   "files-from 传输不遍历目标，rclone 会为每个对象发一次 CreateBucket；部分网关（如 Ceph RGW）即使桶已存在也按配额校验，直接报 TooManyBuckets 导致任务全部失败。桶由使用方预先建好时可关闭此项检查。",
	"chunk_size":        "多段上传时每个分片的大小，范围 5–5120 Mi（S3 单分片上限 5 GiB）。增大可减少大文件的分片请求数；每个并发传输会按该大小缓冲内存。",
	"disable_hashcheck": "一次 SSH exec 加一次整文件重读，十万小文件就是十万次进程创建。代价是该远端的 --checksum 失去可比 hash，冲突策略为「MD5 校验覆盖」时会退化为按大小比较。",
	"idle_timeout":      "0 表示不主动断开，避免长任务中途连接被回收。",
	"connections":       "单个工作节点上该远端可并发使用的 SFTP 连接数上限。",
	"set_modtime":       "关闭后目标文件 mtime 变成上传时间，「保持最新」策略比较的是源 mtime 与上传时间；源端被原地改写且 mtime 回退的场景会漏传。",
}
