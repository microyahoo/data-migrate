package resource

import "testing"

func TestLinuxFilesystemTypeVFAT(t *testing.T) {
	if filesystemType := linuxFilesystemType(0x4d44); filesystemType != "vfat" {
		t.Fatalf("filesystem type=%q, want vfat", filesystemType)
	}
}
