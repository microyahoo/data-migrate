package rclonemodel

import (
	"fmt"
	"regexp"
	"strconv"
	"strings"
)

// RemoteParameterAllowlist is the single source of truth for the rclone config
// keys each backend type accepts. The Worker Agent enforces it before it applies
// a pushed remote snapshot, and the Server consults the same table so a mistake
// is reported while the operator is still on the form instead of silently
// failing the next config push for every remote on that Worker.
//
// Only backends this control plane actually pushes appear here. A type without
// an entry cannot be configured at all, which is why validateRemoteConfig
// rejects an unknown type rather than passing its parameters through.
var RemoteParameterAllowlist = map[string]map[string]struct{}{
	"s3": fieldSet(
		"provider", "env_auth", "access_key_id", "secret_access_key", "region", "endpoint",
		"location_constraint", "acl", "server_side_encryption", "sse_kms_key_id", "storage_class",
		"no_check_bucket", "force_path_style", "chunk_size", "upload_cutoff", "disable_checksum",
		"use_multipart_uploads", "v2_auth",
	),
	"sftp": fieldSet(
		"host", "user", "port", "pass", "key_file", "key_pem", "key_file_pass", "use_agent",
		"ask_password", "key_use_fips", "md5sum_command", "sha1sum_command", "shell_type",
		"disable_hashcheck", "known_hosts_file", "idle_timeout", "connections", "set_modtime",
	),
}

const (
	// S3ChunkSizeParam is the rclone s3 backend option controlling the
	// multipart upload chunk size.
	S3ChunkSizeParam = "chunk_size"
	// DefaultS3ChunkSize is the default DataFlux offers for S3 remotes. It is
	// larger than rclone's 5Mi default to reduce multipart request count,
	// while keeping the per-file buffering at upload_concurrency (4) * 64Mi.
	DefaultS3ChunkSize = "64Mi"
	// S3 multipart requires every non-final part to be at least 5 MiB and
	// allows at most 5 GiB per part. The console edits chunk_size in whole Mi.
	MinS3ChunkSizeMi = 5
	MaxS3ChunkSizeMi = 5120
)

var s3ChunkSizePattern = regexp.MustCompile(`(?i)^([0-9]+)(m|mi|mib)$`)

var errInvalidS3ChunkSize = fmt.Errorf("chunk_size 必须是 %d 到 %d 之间的整数 Mi（例如 64Mi、200Mi）", MinS3ChunkSizeMi, MaxS3ChunkSizeMi)

// ParseS3ChunkSizeMi parses an S3 chunk_size value expressed in Mi. rclone
// accepts binary suffixes M/Mi/MiB for the same unit; all three are accepted
// here so existing rclone spellings keep working, while the console always
// writes the canonical "<N>Mi" form.
func ParseS3ChunkSizeMi(raw string) (int, error) {
	matches := s3ChunkSizePattern.FindStringSubmatch(strings.TrimSpace(raw))
	if matches == nil {
		return 0, errInvalidS3ChunkSize
	}
	value, err := strconv.Atoi(matches[1])
	if err != nil || value < MinS3ChunkSizeMi || value > MaxS3ChunkSizeMi {
		return 0, errInvalidS3ChunkSize
	}
	return value, nil
}

// RemoteParameterKeys returns the allowed keys for a backend type. The second
// return value is false when the type has no allowlist, i.e. cannot be pushed to
// a Worker at all.
func RemoteParameterKeys(backendType string) (map[string]struct{}, bool) {
	keys, ok := RemoteParameterAllowlist[backendType]
	return keys, ok
}

// RemoteParameterAllowed reports whether key is a valid rclone parameter for the
// given backend type.
func RemoteParameterAllowed(backendType, key string) bool {
	keys, ok := RemoteParameterAllowlist[backendType]
	if !ok {
		return false
	}
	_, allowed := keys[key]
	return allowed
}

func fieldSet(fields ...string) map[string]struct{} {
	result := make(map[string]struct{}, len(fields))
	for _, field := range fields {
		result[field] = struct{}{}
	}
	return result
}
