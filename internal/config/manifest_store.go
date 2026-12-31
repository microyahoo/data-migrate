package config

import (
	"fmt"
	"net/url"
	"os"
	"strconv"
	"strings"
)

// ManifestStoreConfig configures where locally uploaded manifest files are
// archived for download. It is environment-only because it carries credentials
// and must never be written into the ConfigMap-mounted TOML file.
type ManifestStoreConfig struct {
	Endpoint        string
	Region          string
	Bucket          string
	AccessKeyID     string
	SecretAccessKey string
	Prefix          string
	PublicBaseURL   string
	ACL             string
	ForcePathStyle  bool
}

// Enabled reports whether the feature is configured. An empty bucket means
// the feature is off and no S3 client is created.
func (c ManifestStoreConfig) Enabled() bool {
	return strings.TrimSpace(c.Bucket) != ""
}

// ManifestStoreFromEnv reads DATAFLUX_MANIFEST_S3_* variables and validates
// them when the feature is enabled.
func ManifestStoreFromEnv() (ManifestStoreConfig, error) {
	cfg := ManifestStoreConfig{
		Endpoint:        strings.TrimSpace(os.Getenv("DATAFLUX_MANIFEST_S3_ENDPOINT")),
		Region:          strings.TrimSpace(os.Getenv("DATAFLUX_MANIFEST_S3_REGION")),
		Bucket:          strings.TrimSpace(os.Getenv("DATAFLUX_MANIFEST_S3_BUCKET")),
		AccessKeyID:     strings.TrimSpace(os.Getenv("DATAFLUX_MANIFEST_S3_ACCESS_KEY")),
		SecretAccessKey: strings.TrimSpace(os.Getenv("DATAFLUX_MANIFEST_S3_SECRET_KEY")),
		Prefix:          strings.Trim(strings.TrimSpace(os.Getenv("DATAFLUX_MANIFEST_S3_PREFIX")), "/"),
		PublicBaseURL:   strings.TrimSpace(os.Getenv("DATAFLUX_MANIFEST_S3_PUBLIC_BASE_URL")),
		// public-read makes the 302 download work without an out-of-band
		// bucket policy. Set DATAFLUX_MANIFEST_S3_ACL to an empty string on
		// stores that reject object ACLs (AWS BucketOwnerEnforced).
		ACL:            "public-read",
		ForcePathStyle: true,
	}
	if value, ok := os.LookupEnv("DATAFLUX_MANIFEST_S3_ACL"); ok {
		cfg.ACL = strings.TrimSpace(value)
	}
	if cfg.Region == "" {
		cfg.Region = "us-east-1"
	}
	if cfg.Prefix == "" {
		cfg.Prefix = "dataflux/manifests"
	}
	// A disabled feature must never fail startup: only validate the
	// force-path-style switch once the bucket turns the feature on.
	if !cfg.Enabled() {
		return cfg, nil
	}
	if value, ok := os.LookupEnv("DATAFLUX_MANIFEST_S3_FORCE_PATH_STYLE"); ok {
		parsed, err := strconv.ParseBool(strings.TrimSpace(value))
		if err != nil {
			return cfg, fmt.Errorf("DATAFLUX_MANIFEST_S3_FORCE_PATH_STYLE=%q: %w", value, err)
		}
		cfg.ForcePathStyle = parsed
	}
	// An empty endpoint is valid: the S3 SDK then uses the AWS default
	// endpoint. S3-compatible stores (MinIO, Ceph RGW, ...) must set it.
	if cfg.Endpoint != "" {
		if err := validateHTTPURL("DATAFLUX_MANIFEST_S3_ENDPOINT", cfg.Endpoint); err != nil {
			return cfg, err
		}
	}
	if err := validateHTTPURL("DATAFLUX_MANIFEST_S3_PUBLIC_BASE_URL", cfg.PublicBaseURL); err != nil {
		return cfg, err
	}
	if (cfg.AccessKeyID == "") != (cfg.SecretAccessKey == "") {
		return cfg, fmt.Errorf("DATAFLUX_MANIFEST_S3_ACCESS_KEY and DATAFLUX_MANIFEST_S3_SECRET_KEY must be set together")
	}
	return cfg, nil
}

func validateHTTPURL(name, value string) error {
	parsed, err := url.Parse(value)
	if err != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.Host == "" {
		return fmt.Errorf("%s must be an http(s) URL with a host, got %q", name, value)
	}
	return nil
}
