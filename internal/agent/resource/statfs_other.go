//go:build !linux

package resource

import "errors"

func statfs(string) (StatfsInfo, error) {
	return StatfsInfo{}, errors.New("statfs is not supported on this platform")
}
