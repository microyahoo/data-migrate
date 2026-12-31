package store

import (
	"fmt"
	"testing"
	"time"
)

func TestPostgresRegionConfigRoundTrip(t *testing.T) {
	pg := openIntegrationPG(t)
	code := fmt.Sprintf("region-config-%d", time.Now().UnixNano())
	t.Cleanup(func() { _ = pg.SetRegionManifestDir(code, "") })

	if dir, err := pg.GetRegionManifestDir(code); err != nil || dir != "" {
		t.Fatalf("unexpected existing region config: %q, %v", dir, err)
	}
	if err := pg.SetRegionManifestDir(code, "/mnt/manifests"); err != nil {
		t.Fatal(err)
	}
	dir, err := pg.GetRegionManifestDir(code)
	if err != nil || dir != "/mnt/manifests" {
		t.Fatalf("get = %q, %v", dir, err)
	}
	dirs, err := pg.ListRegionManifestDirs()
	if err != nil || dirs[code] != "/mnt/manifests" {
		t.Fatalf("list = %q, %v", dirs[code], err)
	}

	// A second write updates the same row.
	if err := pg.SetRegionManifestDir(code, "/mnt/manifests-v2"); err != nil {
		t.Fatal(err)
	}
	if dir, err := pg.GetRegionManifestDir(code); err != nil || dir != "/mnt/manifests-v2" {
		t.Fatalf("updated dir = %q, %v", dir, err)
	}
}
