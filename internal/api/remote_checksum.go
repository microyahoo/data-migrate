package api

import (
	"strconv"
	"strings"

	"go.uber.org/zap"
)

// RestoreChecksumCapability adds a per-job "disable_hashcheck=false" override
// to any endpoint whose remote is an SFTP backend that turned hash support off.
//
// rclone's --checksum compares the intersection of the two backends' Hashes().
// For an sftp remote configured with disable_hashcheck=true that intersection
// is empty, so rclone falls back to --size-only and reports a same-size,
// same-mtime file as "Unchanged skipping" even when its content differs. The
// remote-level switch is a throughput default — every hash costs an SSH exec
// plus a full server-side read — not an operator's statement about one task,
// so a task that explicitly asks for checksum comparison gets the capability
// back for its own copy.
//
// The override is a connection-string option on the fs spec this job sends,
// not a change to the pushed remote: the remote and every other task using it
// keep the fast default, and no shared rclone.conf section is rewritten.
//
// Caveat: this restores the option, not the capability. rclone also advertises
// no hashes when the SFTP server cannot run shell commands (for example an
// sshd with ForceCommand internal-sftp, or an account without exec rights),
// and no server-side check can see that. rclone then logs
// "no hashes in common ... falling back to --size-only" at NOTICE level; that
// Worker log line is the only way to tell this case from an override that
// worked, which is why the override itself is logged below.
func (s *Server) RestoreChecksumCapability(srcFs, dstFs string) (string, string) {
	return s.restoreSftpHashes(srcFs), s.restoreSftpHashes(dstFs)
}

func (s *Server) restoreSftpHashes(fs string) string {
	name := fsSpecRemoteName(fs)
	if name == "" {
		return fs
	}
	remote, ok := s.Store.GetRemoteByName(name)
	if !ok || effectiveRemoteBackendType(remote) != "sftp" {
		return fs
	}
	// rclone parses the option with strconv.ParseBool, so "1" or "TRUE" count
	// as enabled just like "true"; compare the same way instead of guessing.
	disabled, err := strconv.ParseBool(strings.TrimSpace(remote.Params["disable_hashcheck"]))
	if err != nil || !disabled {
		return fs
	}
	colon := strings.IndexByte(fs, ':')
	if colon <= 0 {
		return fs
	}

	spec := fs[:colon]
	if value, present := fsSpecOption(spec, "disable_hashcheck"); present {
		if enabled, err := strconv.ParseBool(value); err == nil && !enabled {
			// Already restored (idempotent).
			return fs
		}
		// The spec itself asks for hashing off; this job needs it on, so
		// replace the option rather than relying on duplicate-key handling.
		spec = setFsSpecOption(spec, "disable_hashcheck", "false")
	} else {
		spec += ",disable_hashcheck=false"
	}
	s.log().Debug("checksum: restored sftp hash capability for this job",
		zap.String("remote", name),
		zap.String("fs", fs))
	return spec + fs[colon:]
}

// fsSpecRemoteName returns the remote name of "name:path" or
// "name,option=value:path", or "" for a bare local path. Connection-string
// options are dropped so the lookup uses the configured remote name.
func fsSpecRemoteName(fs string) string {
	colon := strings.IndexByte(fs, ':')
	if colon <= 0 {
		return ""
	}
	name := fs[:colon]
	if comma := strings.IndexByte(name, ','); comma > 0 {
		name = name[:comma]
	}
	return name
}

// fsSpecOption returns the value of one connection-string option in the remote
// part of an fs spec ("name,key=value:path") and whether it is present. A bare
// option ("name,key:path") means rclone's implicit true.
//
// The specs this platform builds carry only unquoted, comma-free option
// values, so splitting on commas is enough here. If an fs from another source
// contains a quoted comma the option is not recognized; the caller then
// appends its own value and rclone resolves the duplicate key by the last
// occurrence.
func fsSpecOption(spec, key string) (string, bool) {
	parts := strings.Split(spec, ",")
	for _, part := range parts[1:] {
		name, value, hasValue := strings.Cut(part, "=")
		if name != key {
			continue
		}
		if !hasValue {
			return "true", true
		}
		return strings.Trim(value, `"'`), true
	}
	return "", false
}

// setFsSpecOption replaces an existing option in place, or appends it when
// absent, so the override never depends on how rclone handles duplicate keys.
func setFsSpecOption(spec, key, value string) string {
	parts := strings.Split(spec, ",")
	for i, part := range parts[1:] {
		if name, _, _ := strings.Cut(part, "="); name == key {
			parts[i+1] = key + "=" + value
			return strings.Join(parts, ",")
		}
	}
	return spec + "," + key + "=" + value
}
