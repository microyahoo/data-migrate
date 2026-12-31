//go:build !linux

package agent

import "os"

// fillPlatformMeta is a compile-only stub for non-Linux development hosts.
//
// It is NOT platform support: production Agents are built with GOOS=linux
// (Dockerfile and Makefile both pin it), and the Server never probes the
// platform. This file exists solely so `go build ./...` and `go test ./...`
// work on a macOS developer machine for the cases that do not assert on
// atime/ctime.
//
// Returning zero times is intentional rather than an error: the writer turns a
// zero time into an empty TSV cell, which is exactly the shape a filesystem
// that does not provide the timestamp would produce.
func fillPlatformMeta(path string, meta *fileMeta) error {
	info, err := os.Lstat(path)
	if err != nil {
		return err
	}
	meta.Size = info.Size()
	meta.Mode = info.Mode()
	meta.Type = fileKind(info.Mode())
	return nil
}
