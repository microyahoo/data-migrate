package rclonemodel

import "testing"

func TestParseS3ChunkSizeMi(t *testing.T) {
	tests := []struct {
		in      string
		want    int
		wantErr bool
	}{
		{"5Mi", 5, false},
		{"64Mi", 64, false},
		{" 64Mi ", 64, false},
		{"64M", 64, false},
		{"64MiB", 64, false},
		{"64m", 64, false},
		{"64mib", 64, false},
		{"5120Mi", 5120, false},
		{"4Mi", 0, true},
		{"0", 0, true},
		{"0Mi", 0, true},
		{"5121Mi", 0, true},
		{"-1Mi", 0, true},
		{"64", 0, true},
		{"64Gi", 0, true},
		{"64Ki", 0, true},
		{"64.5Mi", 0, true},
		{"64MiB extra", 0, true},
		{"abc", 0, true},
		{"", 0, true},
		{"   ", 0, true},
		{"999999999999999999999999Mi", 0, true},
	}
	for _, tc := range tests {
		got, err := ParseS3ChunkSizeMi(tc.in)
		if tc.wantErr {
			if err == nil {
				t.Errorf("ParseS3ChunkSizeMi(%q) = %d, want error", tc.in, got)
			}
			continue
		}
		if err != nil {
			t.Errorf("ParseS3ChunkSizeMi(%q) error: %v", tc.in, err)
			continue
		}
		if got != tc.want {
			t.Errorf("ParseS3ChunkSizeMi(%q) = %d, want %d", tc.in, got, tc.want)
		}
	}
}
