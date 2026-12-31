package loglevel

import (
	"reflect"
	"testing"
)

func TestOperationalReturnsCopy(t *testing.T) {
	levels := Operational()
	if !reflect.DeepEqual(levels, []string{"debug", "info", "warn", "error"}) {
		t.Fatalf("levels = %v", levels)
	}
	levels[0] = "changed"
	if Operational()[0] != "debug" {
		t.Fatal("Operational returned the internal slice")
	}
}

func TestNormalize(t *testing.T) {
	for _, testCase := range []struct {
		value string
		want  string
		ok    bool
	}{
		{"debug", "debug", true},
		{" INFO ", "info", true},
		{"Warn", "warn", true},
		{"error", "error", true},
		{"dpanic", "", false},
		{"panic", "", false},
		{"fatal", "", false},
		{"bogus", "", false},
		{"", "", false},
	} {
		got, ok := Normalize(testCase.value)
		if got != testCase.want || ok != testCase.ok {
			t.Errorf("Normalize(%q) = %q,%v; want %q,%v", testCase.value, got, ok, testCase.want, testCase.ok)
		}
	}
}
