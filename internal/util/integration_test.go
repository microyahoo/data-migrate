package util_test

import (
	"testing"

	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/util"
)

// TestDeepCopyRemote tests deep copying of model.Remote using the real type
func TestDeepCopyRemote(t *testing.T) {
	original := &model.Remote{
		ID:   "remote-1",
		Name: "test-remote",
		Type: "sftp",
		Params: map[string]string{
			"host":     "example.com",
			"user":     "testuser",
			"key_pem":  "secret-key-data",
			"password": "secret-password",
		},
		MountPoints: []string{"/mnt/data", "/mnt/backup"},
	}

	// Test MustDeepCopy
	copied := util.MustDeepCopy(original)

	// Verify it's a different pointer
	if copied == original {
		t.Error("MustDeepCopy returned same pointer")
	}

	// Verify all fields are copied correctly
	if copied.ID != original.ID {
		t.Errorf("ID mismatch: got %s, want %s", copied.ID, original.ID)
	}
	if copied.Name != original.Name {
		t.Errorf("Name mismatch: got %s, want %s", copied.Name, original.Name)
	}
	if copied.Type != original.Type {
		t.Errorf("Type mismatch: got %s, want %s", copied.Type, original.Type)
	}

	// Verify Params map is deep copied
	if len(copied.Params) != len(original.Params) {
		t.Errorf("Params length mismatch: got %d, want %d", len(copied.Params), len(original.Params))
	}
	for key, value := range original.Params {
		if copied.Params[key] != value {
			t.Errorf("Params[%s] mismatch: got %s, want %s", key, copied.Params[key], value)
		}
	}

	// Verify MountPoints slice is deep copied
	if len(copied.MountPoints) != len(original.MountPoints) {
		t.Errorf("MountPoints length mismatch: got %d, want %d", len(copied.MountPoints), len(original.MountPoints))
	}
	for i, mp := range original.MountPoints {
		if copied.MountPoints[i] != mp {
			t.Errorf("MountPoints[%d] mismatch: got %s, want %s", i, copied.MountPoints[i], mp)
		}
	}

	// Verify independence - modifying copy doesn't affect original
	copied.Name = "modified-remote"
	copied.Params["new_key"] = "new_value"
	copied.MountPoints = append(copied.MountPoints, "/mnt/new")

	if original.Name == "modified-remote" {
		t.Error("Modifying copy affected original Name")
	}
	if _, exists := original.Params["new_key"]; exists {
		t.Error("Modifying copy affected original Params")
	}
	if len(original.MountPoints) == 3 {
		t.Error("Modifying copy affected original MountPoints")
	}
}

// TestDeepCopyRemoteNil tests nil handling with model.Remote
func TestDeepCopyRemoteNil(t *testing.T) {
	var original *model.Remote
	copied := util.MustDeepCopy(original)
	if copied != nil {
		t.Error("MustDeepCopy of nil Remote should return nil")
	}
}

// TestDeepCopyRemoteParams tests the specialized map copy function
func TestDeepCopyRemoteParams(t *testing.T) {
	original := map[string]string{
		"host":     "example.com",
		"user":     "testuser",
		"password": "secret",
	}

	copied := util.MustDeepCopy(original)

	// Verify independence
	copied["new_key"] = "new_value"
	delete(copied, "password")

	if _, exists := original["new_key"]; exists {
		t.Error("Modifying copy affected original map")
	}
	if _, exists := original["password"]; !exists {
		t.Error("Deleting from copy affected original map")
	}
}

// TestRemoteForResponsePattern tests the common pattern of cloning and sanitizing
func TestRemoteForResponsePattern(t *testing.T) {
	original := &model.Remote{
		ID:   "remote-1",
		Name: "test-remote",
		Params: map[string]string{
			"host":    "example.com",
			"key_pem": "SENSITIVE-DATA",
		},
	}

	// Simulate remoteForResponse pattern: clone and delete sensitive data
	response := util.MustDeepCopy(original)
	delete(response.Params, "key_pem")

	// Original should still have sensitive data
	if _, exists := original.Params["key_pem"]; !exists {
		t.Error("Deleting from response copy affected original")
	}

	// Response should not have sensitive data
	if _, exists := response.Params["key_pem"]; exists {
		t.Error("Response copy still contains sensitive data")
	}
}

// TestDeepCopyTask tests deep copying of model.Task
func TestDeepCopyTask(t *testing.T) {
	original := &model.Task{
		ID:            "task-1",
		Name:          "test-task",
		FilterPaths:   []string{"/path1", "/path2", "/path3"},
		PinnedWorkers: []string{"worker1", "worker2"},
	}

	copied := util.MustDeepCopy(original)

	// Verify basic fields
	if copied.ID != original.ID {
		t.Errorf("ID mismatch: got %s, want %s", copied.ID, original.ID)
	}
	if copied.Name != original.Name {
		t.Errorf("Name mismatch: got %s, want %s", copied.Name, original.Name)
	}

	// Verify slice independence
	copied.FilterPaths = append(copied.FilterPaths, "/path4")
	if len(original.FilterPaths) == 4 {
		t.Error("Modifying copy affected original FilterPaths")
	}

	copied.PinnedWorkers = append(copied.PinnedWorkers, "worker3")
	if len(original.PinnedWorkers) == 3 {
		t.Error("Modifying copy affected original PinnedWorkers")
	}
}

// BenchmarkDeepCopyRemote benchmarks copying a model.Remote
func BenchmarkDeepCopyRemote(b *testing.B) {
	remote := &model.Remote{
		ID:   "remote-1",
		Name: "benchmark-remote",
		Type: "sftp",
		Params: map[string]string{
			"host":     "example.com",
			"user":     "testuser",
			"password": "secret",
			"port":     "22",
		},
		MountPoints: []string{"/mnt/a", "/mnt/b", "/mnt/c"},
	}

	for b.Loop() {
		_ = util.MustDeepCopy(remote)
	}
}

// BenchmarkDeepCopyRemoteParams benchmarks copying remote params
func BenchmarkDeepCopyRemoteParams(b *testing.B) {
	params := map[string]string{
		"host":     "example.com",
		"user":     "testuser",
		"password": "secret",
		"port":     "22",
	}

	for b.Loop() {
		_ = util.MustDeepCopy(params)
	}
}
