package filesystem

import "strings"

func IsPseudoType(filesystemType string) bool {
	switch strings.ToLower(strings.TrimSpace(filesystemType)) {
	case "proc", "sysfs", "devpts", "devtmpfs", "cgroup", "cgroup2", "securityfs", "pstore",
		"debugfs", "tracefs", "configfs", "fusectl", "mqueue", "hugetlbfs", "binfmt_misc",
		"autofs", "nsfs", "rpc_pipefs", "nfsd", "bpf", "efivarfs":
		return true
	default:
		return false
	}
}
