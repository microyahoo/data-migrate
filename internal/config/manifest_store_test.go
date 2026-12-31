package config

import (
	"os"
	"testing"
)

// clearManifestStoreEnv unsets every DATAFLUX_MANIFEST_S3_* variable for the
// duration of the test and restores the ambient values on cleanup, so a
// deployment environment exported in the developer's shell cannot leak in.
// t.Setenv is unusable here: making DATAFLUX_MANIFEST_S3_ACL present-but-empty
// is different from unsetting it and would defeat the public-read default.
func clearManifestStoreEnv(t *testing.T) {
	t.Helper()
	for _, name := range []string{
		"DATAFLUX_MANIFEST_S3_ENDPOINT",
		"DATAFLUX_MANIFEST_S3_REGION",
		"DATAFLUX_MANIFEST_S3_BUCKET",
		"DATAFLUX_MANIFEST_S3_ACCESS_KEY",
		"DATAFLUX_MANIFEST_S3_SECRET_KEY",
		"DATAFLUX_MANIFEST_S3_PREFIX",
		"DATAFLUX_MANIFEST_S3_PUBLIC_BASE_URL",
		"DATAFLUX_MANIFEST_S3_ACL",
		"DATAFLUX_MANIFEST_S3_FORCE_PATH_STYLE",
	} {
		if value, ok := os.LookupEnv(name); ok {
			t.Cleanup(func() { os.Setenv(name, value) })
		} else {
			t.Cleanup(func() { os.Unsetenv(name) })
		}
		os.Unsetenv(name)
	}
}

func TestManifestStoreFromEnvDisabledWithoutBucket(t *testing.T) {
	clearManifestStoreEnv(t)
	t.Setenv("DATAFLUX_MANIFEST_S3_BUCKET", "")
	cfg, err := ManifestStoreFromEnv()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Enabled() {
		t.Fatal("store must be disabled without a bucket")
	}
	if cfg.Prefix != "dataflux/manifests" || cfg.ACL != "public-read" || !cfg.ForcePathStyle {
		t.Fatalf("defaults = %+v", cfg)
	}
}

func TestManifestStoreFromEnvReadsAllValues(t *testing.T) {
	clearManifestStoreEnv(t)
	t.Setenv("DATAFLUX_MANIFEST_S3_ENDPOINT", "https://s3.example.com")
	t.Setenv("DATAFLUX_MANIFEST_S3_REGION", "cn-north-1")
	t.Setenv("DATAFLUX_MANIFEST_S3_BUCKET", "dataflux-manifests")
	t.Setenv("DATAFLUX_MANIFEST_S3_ACCESS_KEY", "ak")
	t.Setenv("DATAFLUX_MANIFEST_S3_SECRET_KEY", "sk")
	t.Setenv("DATAFLUX_MANIFEST_S3_PREFIX", "/custom/prefix/")
	t.Setenv("DATAFLUX_MANIFEST_S3_PUBLIC_BASE_URL", "https://cdn.example.com/manifests")
	t.Setenv("DATAFLUX_MANIFEST_S3_ACL", "")
	t.Setenv("DATAFLUX_MANIFEST_S3_FORCE_PATH_STYLE", "false")

	cfg, err := ManifestStoreFromEnv()
	if err != nil {
		t.Fatal(err)
	}
	if !cfg.Enabled() {
		t.Fatal("store must be enabled")
	}
	if cfg.Prefix != "custom/prefix" {
		t.Fatalf("prefix = %q", cfg.Prefix)
	}
	if cfg.ACL != "" {
		t.Fatalf("acl = %q, want empty (explicitly disabled)", cfg.ACL)
	}
	if cfg.ForcePathStyle {
		t.Fatal("force path style must be false")
	}
	if cfg.Region != "cn-north-1" || cfg.Bucket != "dataflux-manifests" {
		t.Fatalf("cfg = %+v", cfg)
	}
}

func TestManifestStoreFromEnvTrimsPrefixWhitespace(t *testing.T) {
	clearManifestStoreEnv(t)
	t.Setenv("DATAFLUX_MANIFEST_S3_BUCKET", "")
	t.Setenv("DATAFLUX_MANIFEST_S3_PREFIX", " /custom/prefix/ ")

	cfg, err := ManifestStoreFromEnv()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Prefix != "custom/prefix" {
		t.Fatalf("prefix = %q, want %q", cfg.Prefix, "custom/prefix")
	}
}

func TestManifestStoreFromEnvRejectsInvalidForcePathStyle(t *testing.T) {
	clearManifestStoreEnv(t)
	t.Setenv("DATAFLUX_MANIFEST_S3_BUCKET", "bucket")
	t.Setenv("DATAFLUX_MANIFEST_S3_ENDPOINT", "https://s3.example.com")
	t.Setenv("DATAFLUX_MANIFEST_S3_PUBLIC_BASE_URL", "https://cdn.example.com")
	t.Setenv("DATAFLUX_MANIFEST_S3_FORCE_PATH_STYLE", "not-a-bool")
	if _, err := ManifestStoreFromEnv(); err == nil {
		t.Fatal("want invalid force path style error")
	}
}

func TestManifestStoreFromEnvIgnoresInvalidForcePathStyleWhenDisabled(t *testing.T) {
	clearManifestStoreEnv(t)
	t.Setenv("DATAFLUX_MANIFEST_S3_BUCKET", "")
	t.Setenv("DATAFLUX_MANIFEST_S3_FORCE_PATH_STYLE", "not-a-bool")
	cfg, err := ManifestStoreFromEnv()
	if err != nil {
		t.Fatalf("disabled feature must not fail startup: %v", err)
	}
	if cfg.Enabled() {
		t.Fatal("store must be disabled without a bucket")
	}
	if !cfg.ForcePathStyle {
		t.Fatal("force path style must default to true")
	}
}

func TestManifestStoreFromEnvAllowsEmptyEndpoint(t *testing.T) {
	clearManifestStoreEnv(t)
	t.Setenv("DATAFLUX_MANIFEST_S3_BUCKET", "bucket")
	t.Setenv("DATAFLUX_MANIFEST_S3_ENDPOINT", "")
	t.Setenv("DATAFLUX_MANIFEST_S3_PUBLIC_BASE_URL", "https://bucket.s3.amazonaws.com")
	cfg, err := ManifestStoreFromEnv()
	if err != nil {
		t.Fatalf("empty endpoint must use the AWS default: %v", err)
	}
	if cfg.Endpoint != "" {
		t.Fatalf("endpoint = %q, want empty", cfg.Endpoint)
	}
}

func TestManifestStoreFromEnvRejectsIncompleteConfig(t *testing.T) {
	clearManifestStoreEnv(t)
	t.Setenv("DATAFLUX_MANIFEST_S3_BUCKET", "bucket")
	t.Setenv("DATAFLUX_MANIFEST_S3_ENDPOINT", "not-a-url")
	t.Setenv("DATAFLUX_MANIFEST_S3_PUBLIC_BASE_URL", "https://cdn.example.com")
	if _, err := ManifestStoreFromEnv(); err == nil {
		t.Fatal("want invalid endpoint error")
	}

	t.Setenv("DATAFLUX_MANIFEST_S3_ENDPOINT", "https://s3.example.com")
	t.Setenv("DATAFLUX_MANIFEST_S3_PUBLIC_BASE_URL", "")
	if _, err := ManifestStoreFromEnv(); err == nil {
		t.Fatal("want missing public base URL error")
	}

	t.Setenv("DATAFLUX_MANIFEST_S3_PUBLIC_BASE_URL", "https://cdn.example.com")
	t.Setenv("DATAFLUX_MANIFEST_S3_ACCESS_KEY", "ak")
	if _, err := ManifestStoreFromEnv(); err == nil {
		t.Fatal("want incomplete credentials error")
	}
}
