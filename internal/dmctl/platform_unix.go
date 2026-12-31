//go:build linux || darwin

package dmctl

import (
	"context"
	"errors"
	"os"
	"syscall"
	"time"

	"golang.org/x/sys/unix"
)

func privatePath(path string, directory bool) error {
	info, err := os.Lstat(path)
	if err != nil {
		return err
	}
	stat, ok := info.Sys().(*syscall.Stat_t)
	if !ok || int(stat.Uid) != os.Getuid() {
		return failure(6, "unsafe_config_owner")
	}
	if directory && info.IsDir() && info.Mode().Perm() == 0700 {
		return nil
	}
	if !directory && info.Mode().IsRegular() && info.Mode().Perm() == 0600 && stat.Nlink == 1 {
		return nil
	}
	return failure(6, "unsafe_config_permissions")
}
func makePrivateDir(dir string) error     { return os.Mkdir(dir, 0700) }
func replaceConfig(from, to string) error { return os.Rename(from, to) }
func openInputFile(path string) (*os.File, error) {
	return os.OpenFile(path, os.O_RDONLY|unix.O_NONBLOCK, 0)
}
func syncConfigDir(dir string) error {
	file, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer file.Close()
	return file.Sync()
}
func lockFile(ctx context.Context, file *os.File) error {
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	for {
		err := unix.Flock(int(file.Fd()), unix.LOCK_EX|unix.LOCK_NB)
		if !errors.Is(err, unix.EWOULDBLOCK) {
			return err
		}
		select {
		case <-ctx.Done():
			return failure(6, "config_lock_timeout")
		case <-time.After(25 * time.Millisecond):
		}
	}
}
func disableEcho(file *os.File) (func(), error) {
	fd := int(file.Fd())
	old, err := unix.IoctlGetTermios(fd, termGet)
	if err != nil {
		return nil, err
	}
	next := *old
	next.Lflag &^= unix.ECHO
	if err = unix.IoctlSetTermios(fd, termSet, &next); err != nil {
		return nil, err
	}
	return func() { _ = unix.IoctlSetTermios(fd, termSet, old) }, nil
}
