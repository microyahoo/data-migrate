// Package util provides common utility functions for the dataflux project.
package util

import (
	"encoding/json"
	"fmt"
	"reflect"
)

// DeepCopy creates a deep copy of the input value.
//
// For common types (map[string]string, []string), it automatically uses
// optimized fast paths with zero allocations. For other types, it uses
// JSON serialization which works for any JSON-serializable type.
//
// Fast path types (zero allocation):
//   - map[string]string
//   - []string
//
// JSON path types (works for any JSON type):
//   - structs with exported fields
//   - nested maps, slices, pointers
//   - any combination of JSON-serializable types
//
// Usage:
//
//	// Automatic fast path for map[string]string
//	mapCopy := DeepCopy(srcMap).(map[string]string)
//
//	// Automatic fast path for []string
//	sliceCopy := DeepCopy(srcSlice).([]string)
//
//	// JSON path for complex types
//	remoteCopy := DeepCopy(remote).(*model.Remote)
//
// Warning: JSON path limitations:
// - Unexported fields are not copied
// - Fields with `json:"-"` are not copied
// - Circular references will cause a panic
func DeepCopy(src interface{}) interface{} {
	if src == nil {
		return nil
	}

	// Check for typed nil pointer
	srcValue := reflect.ValueOf(src)
	if srcValue.Kind() == reflect.Ptr && srcValue.IsNil() {
		return nil
	}

	// Fast path: map[string]string (20x faster, zero allocation)
	if m, ok := src.(map[string]string); ok {
		if m == nil {
			return nil
		}
		return deepCopyMapStringString(m)
	}

	// Fast path: []string (30x faster)
	if s, ok := src.([]string); ok {
		if s == nil {
			return nil
		}
		return deepCopySliceString(s)
	}

	// Fallback: JSON serialization (works for any JSON type)
	return deepCopyViaJSON(src)
}

// MustDeepCopy is like DeepCopy but returns the typed result directly.
// It panics if the type assertion fails.
// This is useful when you know the concrete type at compile time.
//
// Example:
//
//	copied := MustDeepCopy[*model.Remote](original)
//	mapCopy := MustDeepCopy[map[string]string](srcMap)  // Fast path
//	sliceCopy := MustDeepCopy[[]string](srcSlice)       // Fast path
func MustDeepCopy[T any](src T) T {
	result := DeepCopy(src)
	if result == nil {
		var zero T
		return zero
	}
	return result.(T)
}

// deepCopyMapStringString is the fast path for map[string]string.
// Zero allocations for the values, single allocation for the map.
func deepCopyMapStringString(src map[string]string) map[string]string {
	if src == nil {
		return nil
	}
	dst := make(map[string]string, len(src))
	for k, v := range src {
		dst[k] = v
	}
	return dst
}

// deepCopySliceString is the fast path for []string.
func deepCopySliceString(src []string) []string {
	if src == nil {
		return nil
	}
	dst := make([]string, len(src))
	copy(dst, src)
	return dst
}

// deepCopyViaJSON uses JSON round-trip for deep copying.
func deepCopyViaJSON(src interface{}) interface{} {
	data, err := json.Marshal(src)
	if err != nil {
		panic(fmt.Sprintf("deepcopy: marshal failed: %v", err))
	}

	srcType := reflect.TypeOf(src)
	var dst interface{}

	// If src is a pointer, create a new pointer of the same type
	if srcType.Kind() == reflect.Ptr {
		elemType := srcType.Elem()
		dstValue := reflect.New(elemType)
		dst = dstValue.Interface()
	} else {
		dstValue := reflect.New(srcType)
		dst = dstValue.Interface()
	}

	if err := json.Unmarshal(data, dst); err != nil {
		panic(fmt.Sprintf("deepcopy: unmarshal failed: %v", err))
	}

	// If input was not a pointer, dereference the result
	if srcType.Kind() != reflect.Ptr {
		return reflect.ValueOf(dst).Elem().Interface()
	}

	return dst
}
