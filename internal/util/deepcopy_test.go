package util

import (
	"testing"
)

type testStruct struct {
	Name   string            `json:"name"`
	Age    int               `json:"age"`
	Tags   []string          `json:"tags"`
	Params map[string]string `json:"params"`
	Nested *nestedStruct     `json:"nested,omitempty"`
}

type nestedStruct struct {
	Value string `json:"value"`
}

func TestDeepCopyStruct(t *testing.T) {
	original := &testStruct{
		Name: "test",
		Age:  30,
		Tags: []string{"tag1", "tag2"},
		Params: map[string]string{
			"key1": "value1",
			"key2": "value2",
		},
		Nested: &nestedStruct{Value: "nested"},
	}

	copied := DeepCopy(original).(*testStruct)

	// Verify deep copy
	if copied == original {
		t.Error("DeepCopy returned same pointer")
	}
	if copied.Name != original.Name {
		t.Errorf("Name mismatch: got %s, want %s", copied.Name, original.Name)
	}
	if copied.Age != original.Age {
		t.Errorf("Age mismatch: got %d, want %d", copied.Age, original.Age)
	}

	// Verify slice is deep copied
	if &copied.Tags[0] == &original.Tags[0] {
		t.Error("Slice was not deep copied")
	}
	if len(copied.Tags) != len(original.Tags) || copied.Tags[0] != original.Tags[0] {
		t.Error("Slice content mismatch")
	}

	// Verify map is deep copied
	if &copied.Params == &original.Params {
		t.Error("Map was not deep copied")
	}
	if copied.Params["key1"] != original.Params["key1"] {
		t.Error("Map content mismatch")
	}

	// Verify nested struct is deep copied
	if copied.Nested == original.Nested {
		t.Error("Nested struct was not deep copied")
	}
	if copied.Nested.Value != original.Nested.Value {
		t.Error("Nested struct content mismatch")
	}

	// Verify independence - modifying copy doesn't affect original
	copied.Name = "modified"
	copied.Tags = append(copied.Tags, "tag3")
	copied.Params["key3"] = "value3"
	copied.Nested.Value = "modified"

	if original.Name == "modified" {
		t.Error("Modifying copy affected original Name")
	}
	if len(original.Tags) == 3 {
		t.Error("Modifying copy affected original Tags")
	}
	if _, exists := original.Params["key3"]; exists {
		t.Error("Modifying copy affected original Params")
	}
	if original.Nested.Value == "modified" {
		t.Error("Modifying copy affected original Nested")
	}
}

func TestDeepCopyNil(t *testing.T) {
	var original *testStruct
	copied := DeepCopy(original)
	if copied != nil {
		t.Error("DeepCopy of nil should return nil")
	}
}

// TestDeepCopyMapAutoFastPath tests that DeepCopy automatically uses fast path for map[string]string
func TestDeepCopyMapAutoFastPath(t *testing.T) {
	original := map[string]string{
		"key1": "value1",
		"key2": "value2",
	}

	// DeepCopy should automatically use fast path
	copied := DeepCopy(original).(map[string]string)

	// Verify independence
	copied["key3"] = "value3"
	if _, exists := original["key3"]; exists {
		t.Error("Modifying copy affected original map")
	}
}

// TestDeepCopySliceAutoFastPath tests that DeepCopy automatically uses fast path for []string
func TestDeepCopySliceAutoFastPath(t *testing.T) {
	original := []string{"a", "b", "c"}

	// DeepCopy should automatically use fast path
	copied := DeepCopy(original).([]string)

	// Verify independence
	copied[0] = "modified"
	if original[0] == "modified" {
		t.Error("Modifying copy affected original slice")
	}
}

func TestDeepCopyMapNil(t *testing.T) {
	var original map[string]string
	copied := DeepCopy(original)
	if copied != nil {
		t.Error("DeepCopy of nil map should return nil")
	}
}

func TestDeepCopySliceNil(t *testing.T) {
	var original []string
	copied := DeepCopy(original)
	if copied != nil {
		t.Error("DeepCopy of nil slice should return nil")
	}
}

func TestMustDeepCopy(t *testing.T) {
	original := &testStruct{
		Name:   "test",
		Params: map[string]string{"key": "value"},
	}

	// Using generic version
	copied := MustDeepCopy(original)

	if copied == original {
		t.Error("MustDeepCopy returned same pointer")
	}
	if copied.Name != original.Name {
		t.Error("MustDeepCopy content mismatch")
	}

	// Verify independence
	copied.Name = "modified"
	if original.Name == "modified" {
		t.Error("Modifying copy affected original")
	}
}

func TestMustDeepCopyWithFastPath(t *testing.T) {
	// Test that MustDeepCopy also uses fast path
	originalMap := map[string]string{"key": "value"}
	copiedMap := MustDeepCopy(originalMap)

	copiedMap["new"] = "added"
	if _, exists := originalMap["new"]; exists {
		t.Error("Fast path didn't work in MustDeepCopy")
	}

	originalSlice := []string{"a", "b"}
	copiedSlice := MustDeepCopy(originalSlice)

	copiedSlice[0] = "modified"
	if originalSlice[0] == "modified" {
		t.Error("Fast path didn't work in MustDeepCopy for slice")
	}
}

func TestMustDeepCopyNil(t *testing.T) {
	var original *testStruct
	copied := MustDeepCopy(original)
	if copied != nil {
		t.Error("MustDeepCopy of nil should return nil")
	}
}

func BenchmarkDeepCopyStruct(b *testing.B) {
	original := &testStruct{
		Name: "benchmark",
		Age:  42,
		Tags: []string{"tag1", "tag2", "tag3"},
		Params: map[string]string{
			"key1": "value1",
			"key2": "value2",
			"key3": "value3",
		},
		Nested: &nestedStruct{Value: "nested"},
	}

	for b.Loop() {
		_ = DeepCopy(original).(*testStruct)
	}
}

func BenchmarkDeepCopyMapFastPath(b *testing.B) {
	original := map[string]string{
		"key1": "value1",
		"key2": "value2",
		"key3": "value3",
	}

	for b.Loop() {
		_ = DeepCopy(original).(map[string]string)
	}
}

func BenchmarkDeepCopySliceFastPath(b *testing.B) {
	original := []string{"a", "b", "c", "d", "e"}

	for b.Loop() {
		_ = DeepCopy(original).([]string)
	}
}
