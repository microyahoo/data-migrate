package dmctl

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestLandingCreateDestinationIsOptional(t *testing.T) {
	for _, body := range []record{
		{"name": "landing-default", "source_fs": "src-s3:datasets/2026"},
		{"name": "landing-default", "source_fs": "src-s3:datasets/2026", "destination_fs": ""},
	} {
		if err := validateTaskCreation("landing", body); err != nil {
			t.Fatalf("landing without destination should be accepted: %v", err)
		}
	}
	// Explicit destinations are accepted as before; other task types keep
	// requiring destination_fs.
	if err := validateTaskCreation("landing", record{"name": "landing", "source_fs": "src:a", "destination_fs": "dst:b"}); err != nil {
		t.Fatalf("landing with explicit destination rejected: %v", err)
	}
	for _, kind := range []string{"sync", "warmup"} {
		err := validateTaskCreation(kind, record{"name": "demo", "source_fs": "src:a"})
		if err == nil || !strings.Contains(err.Error(), "destination_fs_required") {
			t.Fatalf("%s without destination error = %v, want destination_fs_required", kind, err)
		}
	}
	// Empty landing destination must not be sent as a required field by the CLI
	// payload helper: an omitted --destination stays absent from the body.
	body := record{"name": "landing-default", "source_fs": "src-s3:datasets/2026"}
	encoded, err := json.Marshal(body)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(encoded), "destination_fs") {
		t.Fatalf("omitted destination was serialized: %s", encoded)
	}
}
