# 本地上传清单文件下载 Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 把本地上传的清单文件异步上传到 S3 兼容存储并设为 public-read，在任务详情页提供下载入口，上传失败可重试，删除任务时清理对象。

**Architecture:** 新增 `internal/manifeststore` 封装 S3；`Server` 持有可注入的 store。上传与清单导入并行，状态写入 `tasks` 表新增的下载字段；下载走鉴权后的 302 跳转到公开 URL；任务删除和主备切换复用现有调度器/leader 钩子。

**Tech Stack:** Go 1.25, PostgreSQL, `aws-sdk-go-v2` (`s3` + `feature/s3/manager`), React + React Query + Vitest.

---

## File Structure

New files:

- `internal/manifeststore/store.go` — Store 接口、对象 key/URL/Content-Disposition 生成。
- `internal/manifeststore/s3.go` — S3 兼容实现（multipart）。
- `internal/manifeststore/store_test.go`
- `internal/manifeststore/s3_test.go`
- `internal/config/manifest_store.go` — `DATAFLUX_MANIFEST_S3_*` 环境变量读取与校验。
- `internal/config/manifest_store_test.go`
- `internal/api/manifest_download.go` — 上传注册表、状态写入、下载/重试 handler、生命周期清理。
- `internal/api/manifest_download_test.go`
- `internal/store/task_manifest_download_test.go`
- `migrations/000056_tasks_manifest_download.up.sql`
- `migrations/000056_tasks_manifest_download.down.sql`

Modified files:

- `go.mod`, `go.sum`, `vendor/`
- `internal/model/task.go`
- `internal/store/store.go`
- `internal/store/task.go`
- `internal/api/api.go`
- `internal/api/openapi.go`
- `cmd/server/main.go`
- `web/src/api/types.ts`
- `web/src/api/tasks.ts`
- `web/src/pages/TaskDetailPage.tsx`
- `web/src/pages/TaskDetailPage.test.tsx`
- `deploy/k8s/03-dataflux.yaml`

---

### Task 1: S3 依赖与 manifeststore 包

**Files:**
- Create: `internal/manifeststore/store.go`
- Create: `internal/manifeststore/s3.go`
- Create: `internal/manifeststore/store_test.go`
- Create: `internal/manifeststore/s3_test.go`
- Modify: `go.mod`, `go.sum`, `vendor/`

- [ ] **Step 1: Add the AWS SDK dependency**

Run:

```bash
go get github.com/aws/aws-sdk-go-v2/config github.com/aws/aws-sdk-go-v2/credentials github.com/aws/aws-sdk-go-v2/service/s3 github.com/aws/aws-sdk-go-v2/feature/s3/manager
go mod tidy
go mod vendor
```

Expected: `go.mod` gains `github.com/aws/aws-sdk-go-v2/*`; `vendor/modules.txt` lists the new packages.

- [ ] **Step 2: Write the failing tests for key/URL/disposition helpers**

Create `internal/manifeststore/store_test.go`:

```go
package manifeststore

import (
	"strings"
	"testing"
)

func TestNewObjectKeyUsesRandomTokenAndSafeExtension(t *testing.T) {
	key, err := NewObjectKey("dataflux/manifests", "task_123", "清单.TXT")
	if err != nil {
		t.Fatal(err)
	}
	parts := strings.Split(key, "/")
	if len(parts) != 5 {
		t.Fatalf("key = %q, want 5 segments", key)
	}
	if parts[0] != "dataflux" || parts[1] != "manifests" || parts[2] != "task_123" {
		t.Fatalf("key prefix = %q", key)
	}
	if len(parts[3]) < 40 {
		t.Fatalf("token segment %q is too short", parts[3])
	}
	if parts[4] != "manifest.txt" {
		t.Fatalf("object name = %q, want manifest.txt", parts[4])
	}

	other, err := NewObjectKey("dataflux/manifests", "task_123", "清单.TXT")
	if err != nil {
		t.Fatal(err)
	}
	if other == key {
		t.Fatal("two keys for the same task/file must differ")
	}
}

func TestNewObjectKeyRejectsUnsafeSegments(t *testing.T) {
	for _, tc := range []struct{ prefix, taskID string }{
		{"", "task_1"},
		{"dataflux/../x", "task_1"},
		{"dataflux/manifests", "task/1"},
	} {
		if _, err := NewObjectKey(tc.prefix, tc.taskID, "list.txt"); err == nil {
			t.Fatalf("NewObjectKey(%q, %q) succeeded, want error", tc.prefix, tc.taskID)
		}
	}
}

func TestObjectURL(t *testing.T) {
	got := ObjectURL("https://cdn.example.com/base/", "dataflux/manifests/task_1/token/manifest.txt")
	want := "https://cdn.example.com/base/dataflux/manifests/task_1/token/manifest.txt"
	if got != want {
		t.Fatalf("ObjectURL = %q, want %q", got, want)
	}
}

func TestObjectContentDisposition(t *testing.T) {
	got := ObjectContentDisposition("清单 文件.txt")
	if !strings.HasPrefix(got, `attachment; filename="`) {
		t.Fatalf("disposition = %q", got)
	}
	if !strings.Contains(got, `filename*=UTF-8''%E6%B8%85%E5%8D%95%20%E6%96%87%E4%BB%B6.txt`) {
		t.Fatalf("disposition = %q, want RFC 5987 encoded filename", got)
	}
}
```

- [ ] **Step 3: Run the tests to verify they fail**

Run: `go test ./internal/manifeststore/ -run 'TestNewObjectKey|TestObject' -v`

Expected: FAIL with `undefined: NewObjectKey`.

- [ ] **Step 4: Implement the helpers**

Create `internal/manifeststore/store.go`:

```go
// Package manifeststore persists locally uploaded manifest files in an
// S3-compatible object store.
package manifeststore

import (
	"context"
	cryptorand "crypto/rand"
	"encoding/base64"
	"fmt"
	"io"
	"net/url"
	"path"
	"regexp"
	"strings"
)

// UploadOptions are the object metadata applied at upload time.
type UploadOptions struct {
	ContentType        string
	ContentDisposition string
	CacheControl       string
	ACL                string
}

// Store is the object-storage contract used by the API layer.
type Store interface {
	Upload(ctx context.Context, key string, r io.ReaderAt, size int64, opts UploadOptions) error
	Delete(ctx context.Context, key string) error
}

var safeKeySegment = regexp.MustCompile(`^[A-Za-z0-9._-]+$`)

func validKeySegment(segment string) bool {
	return segment != "." && segment != ".." && safeKeySegment.MatchString(segment)
}

// NewObjectKey builds an unguessable key:
//   {prefix}/{taskID}/{128-bit token}/manifest{ext}
// Task IDs are timestamp-based and predictable, so the random token is what
// keeps a public URL from being enumerable.
func NewObjectKey(prefix, taskID, fileName string) (string, error) {
	prefix = strings.Trim(strings.TrimSpace(prefix), "/")
	if prefix == "" {
		return "", fmt.Errorf("manifest object prefix is empty")
	}
	for _, segment := range strings.Split(prefix, "/") {
		if !validKeySegment(segment) {
			return "", fmt.Errorf("invalid manifest object prefix %q", prefix)
		}
	}
	if !validKeySegment(taskID) {
		return "", fmt.Errorf("invalid task id %q for manifest object key", taskID)
	}
	var token [32]byte
	if _, err := cryptorand.Read(token[:]); err != nil {
		return "", fmt.Errorf("generate manifest object token: %w", err)
	}
	name := "manifest" + manifestExtension(fileName)
	return path.Join(prefix, taskID, base64.RawURLEncoding.EncodeToString(token[:]), name), nil
}

func manifestExtension(fileName string) string {
	ext := strings.ToLower(path.Ext(fileName))
	if len(ext) < 2 || len(ext) > 16 {
		return ""
	}
	for _, r := range ext[1:] {
		if (r < 'a' || r > 'z') && (r < '0' || r > '9') {
			return ""
		}
	}
	return ext
}

// ObjectURL joins the configured public base with an object key.
func ObjectURL(base, key string) string {
	segments := strings.Split(key, "/")
	for i, segment := range segments {
		segments[i] = url.PathEscape(segment)
	}
	return strings.TrimRight(base, "/") + "/" + strings.Join(segments, "/")
}

// ObjectContentDisposition forces a download and preserves non-ASCII names.
func ObjectContentDisposition(fileName string) string {
	return fmt.Sprintf("attachment; filename=%q; filename*=UTF-8''%s",
		asciiFallback(fileName), rfc5987Encode(fileName))
}

func asciiFallback(value string) string {
	out := make([]rune, 0, len(value))
	for _, r := range value {
		if r >= 0x20 && r < 0x7f && r != '"' && r != '\\' {
			out = append(out, r)
			continue
		}
		out = append(out, '_')
	}
	if len(out) == 0 {
		return "manifest.txt"
	}
	return string(out)
}

func rfc5987Encode(value string) string {
	const attrChars = "!#$&+-.^_`|~"
	var b strings.Builder
	for i := 0; i < len(value); i++ {
		c := value[i]
		if (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') ||
			(c >= '0' && c <= '9') || strings.ContainsRune(attrChars, rune(c)) {
			b.WriteByte(c)
			continue
		}
		fmt.Fprintf(&b, "%%%02X", c)
	}
	return b.String()
}
```

- [ ] **Step 5: Run the helper tests to verify they pass**

Run: `go test ./internal/manifeststore/ -run 'TestNewObjectKey|TestObject' -v`

Expected: PASS.

- [ ] **Step 6: Write the failing S3 implementation test**

Create `internal/manifeststore/s3_test.go`:

```go
package manifeststore

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestS3StoreUploadsPublicObjectWithMetadata(t *testing.T) {
	var requests []*http.Request
	var bodies [][]byte
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		requests = append(requests, r.Clone(context.Background()))
		bodies = append(bodies, body)
		w.Header().Set("ETag", `"etag"`)
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	store, err := NewS3(context.Background(), S3Config{
		Endpoint:        srv.URL,
		Region:          "us-east-1",
		Bucket:          "bucket",
		AccessKeyID:     "ak",
		SecretAccessKey: "sk",
		PublicBaseURL:   "https://cdn.example.com",
		ACL:             "public-read",
		ForcePathStyle:  true,
	})
	if err != nil {
		t.Fatal(err)
	}

	payload := []byte("a.txt\nb.txt\n")
	err = store.Upload(context.Background(), "dataflux/manifests/t1/token/manifest.txt",
		bytes.NewReader(payload), int64(len(payload)), UploadOptions{
			ContentType:        "text/plain; charset=utf-8",
			ContentDisposition: ObjectContentDisposition("清单.txt"),
			CacheControl:       "public, max-age=31536000, immutable",
			ACL:                "public-read",
		})
	if err != nil {
		t.Fatal(err)
	}
	if len(requests) != 1 {
		t.Fatalf("requests = %d, want 1", len(requests))
	}
	got := requests[0]
	if got.Method != http.MethodPut {
		t.Fatalf("method = %s", got.Method)
	}
	if got.URL.Path != "/bucket/dataflux/manifests/t1/token/manifest.txt" {
		t.Fatalf("path = %q", got.URL.Path)
	}
	if got.Header.Get("X-Amz-Acl") != "public-read" {
		t.Fatalf("X-Amz-Acl = %q", got.Header.Get("X-Amz-Acl"))
	}
	if got.Header.Get("Cache-Control") != "public, max-age=31536000, immutable" {
		t.Fatalf("Cache-Control = %q", got.Header.Get("Cache-Control"))
	}
	if got.Header.Get("Content-Disposition") == "" {
		t.Fatal("Content-Disposition is empty")
	}
	if !bytes.Equal(bodies[0], payload) {
		t.Fatalf("body = %q, want %q", bodies[0], payload)
	}
}

func TestS3StoreDelete(t *testing.T) {
	var method, path string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		method, path = r.Method, r.URL.Path
		w.WriteHeader(http.StatusNoContent)
	}))
	defer srv.Close()

	store, err := NewS3(context.Background(), S3Config{
		Endpoint: srv.URL, Region: "us-east-1", Bucket: "bucket",
		AccessKeyID: "ak", SecretAccessKey: "sk", PublicBaseURL: "https://cdn.example.com",
		ForcePathStyle: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Delete(context.Background(), "dataflux/manifests/t1/token/manifest.txt"); err != nil {
		t.Fatal(err)
	}
	if method != http.MethodDelete || path != "/bucket/dataflux/manifests/t1/token/manifest.txt" {
		t.Fatalf("method=%s path=%q", method, path)
	}
}
```

- [ ] **Step 7: Run the S3 test to verify it fails**

Run: `go test ./internal/manifeststore/ -run TestS3Store -v`

Expected: FAIL with `undefined: NewS3`.

- [ ] **Step 8: Implement the S3 store**

Create `internal/manifeststore/s3.go`:

```go
package manifeststore

import (
	"context"
	"fmt"
	"io"
	"net/url"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/feature/s3/manager"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	s3types "github.com/aws/aws-sdk-go-v2/service/s3/types"
)

// S3Config configures an S3-compatible manifest store.
type S3Config struct {
	Endpoint        string
	Region          string
	Bucket          string
	AccessKeyID     string
	SecretAccessKey string
	PublicBaseURL   string
	ACL             string
	ForcePathStyle  bool
}

type S3Store struct {
	client        *s3.Client
	uploader      *manager.Uploader
	bucket        string
	publicBaseURL string
	acl           string
}

// NewS3 builds an S3 client. Empty static credentials fall back to the SDK
// default chain (IAM role / instance profile / shared credentials file).
func NewS3(ctx context.Context, cfg S3Config) (*S3Store, error) {
	if strings.TrimSpace(cfg.Bucket) == "" {
		return nil, fmt.Errorf("manifest S3 bucket is empty")
	}
	if cfg.Endpoint != "" {
		parsed, err := url.Parse(cfg.Endpoint)
		if err != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.Host == "" {
			return nil, fmt.Errorf("invalid manifest S3 endpoint %q", cfg.Endpoint)
		}
	}
	if cfg.PublicBaseURL == "" {
		return nil, fmt.Errorf("manifest S3 public base URL is empty")
	}
	if (cfg.AccessKeyID == "") != (cfg.SecretAccessKey == "") {
		return nil, fmt.Errorf("manifest S3 access key and secret key must be set together")
	}

	loadOptions := []func(*awsconfig.LoadOptions) error{
		awsconfig.WithRegion(cfg.Region),
	}
	if cfg.AccessKeyID != "" {
		loadOptions = append(loadOptions, awsconfig.WithCredentialsProvider(
			credentials.NewStaticCredentialsProvider(cfg.AccessKeyID, cfg.SecretAccessKey, ""),
		))
	}
	awsCfg, err := awsconfig.LoadDefaultConfig(ctx, loadOptions...)
	if err != nil {
		return nil, fmt.Errorf("load S3 config: %w", err)
	}

	client := s3.NewFromConfig(awsCfg, func(o *s3.Options) {
		if cfg.Endpoint != "" {
			o.BaseEndpoint = aws.String(cfg.Endpoint)
		}
		o.UsePathStyle = cfg.ForcePathStyle
		// Many S3-compatible stores reject the SDK's default flexible
		// checksums (aws-chunked bodies). Only add checksums when required.
		o.RequestChecksumCalculation = aws.RequestChecksumCalculationWhenRequired
		o.ResponseChecksumValidation = aws.ResponseChecksumValidationWhenRequired
	})
	uploader := manager.NewUploader(client, func(u *manager.Uploader) {
		u.PartSize = 16 << 20
		u.Concurrency = 3
	})

	return &S3Store{
		client:        client,
		uploader:      uploader,
		bucket:        cfg.Bucket,
		publicBaseURL: strings.TrimRight(cfg.PublicBaseURL, "/"),
		acl:           cfg.ACL,
	}, nil
}

func (s *S3Store) Upload(ctx context.Context, key string, r io.ReaderAt, size int64, opts UploadOptions) error {
	input := &s3.PutObjectInput{
		Bucket: aws.String(s.bucket),
		Key:    aws.String(key),
		Body:   io.NewSectionReader(r, 0, size),
	}
	if opts.ContentType != "" {
		input.ContentType = aws.String(opts.ContentType)
	}
	if opts.ContentDisposition != "" {
		input.ContentDisposition = aws.String(opts.ContentDisposition)
	}
	if opts.CacheControl != "" {
		input.CacheControl = aws.String(opts.CacheControl)
	}
	acl := opts.ACL
	if acl == "" {
		acl = s.acl
	}
	if acl != "" {
		input.ACL = s3types.ObjectCannedACL(acl)
	}
	if _, err := s.uploader.Upload(ctx, input); err != nil {
		return fmt.Errorf("upload manifest object %s: %w", key, err)
	}
	return nil
}

func (s *S3Store) Delete(ctx context.Context, key string) error {
	if key == "" {
		return nil
	}
	_, err := s.client.DeleteObject(ctx, &s3.DeleteObjectInput{
		Bucket: aws.String(s.bucket),
		Key:    aws.String(key),
	})
	if err != nil {
		return fmt.Errorf("delete manifest object %s: %w", key, err)
	}
	return nil
}

// PublicURL returns the configured public URL for an object key.
func (s *S3Store) PublicURL(key string) string {
	return ObjectURL(s.publicBaseURL, key)
}
```

- [ ] **Step 9: Run the package tests**

Run: `go test ./internal/manifeststore/ -v`

Expected: PASS.

- [ ] **Step 10: Commit**

```bash
git add go.mod go.sum vendor internal/manifeststore
git commit -m "feat(manifeststore): add S3-compatible manifest object store"
```

---

### Task 2: 环境变量配置

**Files:**
- Create: `internal/config/manifest_store.go`
- Create: `internal/config/manifest_store_test.go`

- [ ] **Step 1: Write the failing config tests**

Create `internal/config/manifest_store_test.go`:

```go
package config

import "testing"

func TestManifestStoreFromEnvDisabledWithoutBucket(t *testing.T) {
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

func TestManifestStoreFromEnvRejectsIncompleteConfig(t *testing.T) {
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
```

- [ ] **Step 2: Run the tests to verify they fail**

Run: `go test ./internal/config/ -run TestManifestStore -v`

Expected: FAIL with `undefined: ManifestStoreFromEnv`.

- [ ] **Step 3: Implement the config loader**

Create `internal/config/manifest_store.go`:

```go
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
		Prefix:          strings.Trim(os.Getenv("DATAFLUX_MANIFEST_S3_PREFIX"), "/"),
		PublicBaseURL:   strings.TrimSpace(os.Getenv("DATAFLUX_MANIFEST_S3_PUBLIC_BASE_URL")),
		ACL:             "public-read",
		ForcePathStyle:  true,
	}
	if value, ok := os.LookupEnv("DATAFLUX_MANIFEST_S3_ACL"); ok {
		cfg.ACL = strings.TrimSpace(value)
	}
	if value, ok := os.LookupEnv("DATAFLUX_MANIFEST_S3_FORCE_PATH_STYLE"); ok {
		parsed, err := strconv.ParseBool(strings.TrimSpace(value))
		if err != nil {
			return cfg, fmt.Errorf("DATAFLUX_MANIFEST_S3_FORCE_PATH_STYLE=%q: %w", value, err)
		}
		cfg.ForcePathStyle = parsed
	}
	if cfg.Region == "" {
		cfg.Region = "us-east-1"
	}
	if cfg.Prefix == "" {
		cfg.Prefix = "dataflux/manifests"
	}
	if !cfg.Enabled() {
		return cfg, nil
	}
	if err := validateHTTPURL("DATAFLUX_MANIFEST_S3_ENDPOINT", cfg.Endpoint); err != nil {
		return cfg, err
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
```

- [ ] **Step 4: Run the tests to verify they pass**

Run: `go test ./internal/config/ -run TestManifestStore -v`

Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add internal/config/manifest_store.go internal/config/manifest_store_test.go
git commit -m "feat(config): read manifest S3 settings from environment"
```

---

### Task 3: 数据模型、迁移与 Store 支持

**Files:**
- Create: `migrations/000056_tasks_manifest_download.up.sql`
- Create: `migrations/000056_tasks_manifest_download.down.sql`
- Create: `internal/store/task_manifest_download_test.go`
- Modify: `migrations/migrations.go:39-40`
- Modify: `internal/model/task.go`
- Modify: `internal/store/store.go:29-348`
- Modify: `internal/store/task.go:24-42,56-64,77-86,100-108,123-131,155-163,435-444,580-596`

- [ ] **Step 1: Create the migration**

`migrations/000056_tasks_manifest_download.up.sql`:

```sql
ALTER TABLE tasks
    ADD COLUMN IF NOT EXISTS manifest_download_status TEXT NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS manifest_object_key TEXT NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS manifest_upload_temp_path TEXT NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS manifest_download_error TEXT NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS manifest_download_updated_at TIMESTAMPTZ;
```

`migrations/000056_tasks_manifest_download.down.sql`:

```sql
ALTER TABLE tasks
    DROP COLUMN IF EXISTS manifest_download_updated_at,
    DROP COLUMN IF EXISTS manifest_download_error,
    DROP COLUMN IF EXISTS manifest_upload_temp_path,
    DROP COLUMN IF EXISTS manifest_object_key,
    DROP COLUMN IF EXISTS manifest_download_status;
```

Update `migrations/migrations.go`:

```go
	// 000056 adds local manifest download state and object metadata.
	LatestVersion   uint = 56
	RequiredVersion uint = 56
```

- [ ] **Step 2: Add the model fields and constants**

In `internal/model/task.go`, after `ManifestFileName` definition:

```go
	// ManifestDownloadStatus tracks the archive copy of a locally uploaded
	// manifest. Empty means the feature is off or the manifest did not come
	// from a browser upload.
	ManifestDownloadStatus ManifestDownloadStatus `json:"manifest_download_status,omitempty" doc:"Archive state of a locally uploaded manifest: uploading, ready or failed. Empty when the manifest is not a local upload or downloads are disabled."`
	// ManifestDownloadError is a short user-facing reason when the archive
	// upload failed. S3 details stay in the server log.
	ManifestDownloadError string `json:"manifest_download_error,omitempty" doc:"User-facing reason the manifest archive upload failed. Absent while uploading or ready."`
	// ManifestObjectKey is the S3 object key. Internal: never serialized.
	ManifestObjectKey string `json:"-"`
	// ManifestUploadTempPath is the local copy kept for retry until the
	// archive upload succeeds. Internal.
	ManifestUploadTempPath string `json:"-"`
	// ManifestDownloadUpdatedAt fences stale uploaders after a failover.
	ManifestDownloadUpdatedAt time.Time `json:"-"`
```

Add the type near the other task enums in `internal/model/task.go` (for example before `type Task struct`):

```go
// ManifestDownloadStatus is the archive state of a locally uploaded manifest.
type ManifestDownloadStatus string

const (
	ManifestDownloadNone      ManifestDownloadStatus = ""
	ManifestDownloadUploading ManifestDownloadStatus = "uploading"
	ManifestDownloadReady     ManifestDownloadStatus = "ready"
	ManifestDownloadFailed    ManifestDownloadStatus = "failed"
)
```

- [ ] **Step 3: Add the Store interface methods**

In `internal/store/store.go`, after `UpdateTaskShareToken`:

```go
	// SetTaskManifestDownload writes only the local-manifest download columns,
	// leaving status, progress and manifest import counts untouched.
	SetTaskManifestDownload(id string, status model.ManifestDownloadStatus, objectKey, tempPath, errText string, updatedAt *time.Time) error
	// FailUploadingManifestDownloads marks every in-flight archive upload as
	// failed. It runs when a new primary takes over and owns the interrupted
	// uploads that never reached a terminal state.
	FailUploadingManifestDownloads(reason string, updatedAt time.Time) (int, error)
```

- [ ] **Step 4: Update every task SELECT / INSERT list and the scan**

In `internal/store/task.go`, append these five columns immediately after `owner_username` in every full task column list:

- `CreateTask` INSERT column list (line ~30)
- `LookupTask` SELECT (line ~60)
- `ListTasks` SELECT (line ~81)
- `ListTasksByOwner` SELECT (line ~104)
- `ListPublicTasks` SELECT (line ~127)
- `taskSummaryColumns` (line ~159) — append before `filter_paths_count`
- `ListPendingTasks` SELECT (line ~439)

Column text to append:

```sql
, manifest_download_status, manifest_object_key, manifest_upload_temp_path, manifest_download_error, manifest_download_updated_at
```

For `CreateTask`, also append to the column list after `owner_username`:

```sql
, manifest_download_status, manifest_object_key, manifest_upload_temp_path, manifest_download_error, manifest_download_updated_at
```

and append `$58,$59,$60,$61,$62` to the VALUES list, then append the arguments:

```go
		t.ManifestDownloadStatus, t.ManifestObjectKey, t.ManifestUploadTempPath, t.ManifestDownloadError, t.ManifestDownloadUpdatedAt,
```

Do **not** add these columns to `UpdateTask`: full-row writes must not clobber the targeted download state. New tasks get defaults from `CreateTask`.

In `scanTaskFieldsWithCount`, extend `dest` after `&t.OwnerUsername`:

```go
	var manifestDownloadUpdatedAt *time.Time
	// ... existing dest literal ends with:
	//   &t.CreatedAt, &t.UpdatedAt, &t.ShareToken, &t.MultiThreadStreams, &t.DryRun, &t.IsPublic, &t.FeishuNotify, &t.OwnerEmail, &t.OwnerUsername}
	dest = append(dest,
		&t.ManifestDownloadStatus, &t.ManifestObjectKey, &t.ManifestUploadTempPath,
		&t.ManifestDownloadError, &manifestDownloadUpdatedAt)
	if hasFilterPathsCount {
		dest = append(dest, &t.FilterPathsCount)
	}
```

and after the existing pointer assignments:

```go
	if manifestDownloadUpdatedAt != nil {
		t.ManifestDownloadUpdatedAt = *manifestDownloadUpdatedAt
	}
```

- [ ] **Step 5: Implement the PG methods**

In `internal/store/task.go`, after `UpdateTaskShareToken`:

```go
func (p *PG) SetTaskManifestDownload(id string, status model.ManifestDownloadStatus, objectKey, tempPath, errText string, updatedAt *time.Time) error {
	tag, err := p.pool.Exec(context.Background(), `
		UPDATE tasks
		SET manifest_download_status=$2, manifest_object_key=$3,
		    manifest_upload_temp_path=$4, manifest_download_error=$5,
		    manifest_download_updated_at=$6
		WHERE id=$1`,
		id, string(status), objectKey, tempPath, errText, updatedAt)
	if err == nil && tag.RowsAffected() == 0 {
		return ErrTaskNotFound
	}
	return err
}

func (p *PG) FailUploadingManifestDownloads(reason string, updatedAt time.Time) (int, error) {
	tag, err := p.pool.Exec(context.Background(), `
		UPDATE tasks
		SET manifest_download_status='failed', manifest_download_error=$1,
		    manifest_download_updated_at=$2
		WHERE manifest_download_status='uploading'`, reason, updatedAt)
	if err != nil {
		return 0, err
	}
	return int(tag.RowsAffected()), nil
}
```

- [ ] **Step 6: Implement the Memory store methods**

In `internal/store/store.go`, after `UpdateTaskShareToken` implementation:

```go
func (m *Memory) SetTaskManifestDownload(id string, status model.ManifestDownloadStatus, objectKey, tempPath, errText string, updatedAt *time.Time) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	t, exists := m.tasks[id]
	if !exists {
		return ErrTaskNotFound
	}
	t.ManifestDownloadStatus = status
	t.ManifestObjectKey = objectKey
	t.ManifestUploadTempPath = tempPath
	t.ManifestDownloadError = errText
	if updatedAt != nil {
		t.ManifestDownloadUpdatedAt = *updatedAt
	} else {
		t.ManifestDownloadUpdatedAt = time.Time{}
	}
	return nil
}

func (m *Memory) FailUploadingManifestDownloads(reason string, updatedAt time.Time) (int, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	changed := 0
	for _, t := range m.tasks {
		if t.ManifestDownloadStatus != model.ManifestDownloadUploading {
			continue
		}
		t.ManifestDownloadStatus = model.ManifestDownloadFailed
		t.ManifestDownloadError = reason
		t.ManifestDownloadUpdatedAt = updatedAt
		changed++
	}
	return changed, nil
}
```

Also make `Memory.UpdateTask` preserve the download columns so a stale full-row write cannot clobber them:

```go
	clone.IsPublic = current.IsPublic
	clone.FeishuNotify = current.FeishuNotify
	clone.OwnerEmail = current.OwnerEmail
	clone.OwnerUsername = current.OwnerUsername
	clone.FeishuNotifiedState = current.FeishuNotifiedState
	clone.ManifestDownloadStatus = current.ManifestDownloadStatus
	clone.ManifestObjectKey = current.ManifestObjectKey
	clone.ManifestUploadTempPath = current.ManifestUploadTempPath
	clone.ManifestDownloadError = current.ManifestDownloadError
	clone.ManifestDownloadUpdatedAt = current.ManifestDownloadUpdatedAt
	m.tasks[t.ID] = clone
```

- [ ] **Step 7: Write the failing store tests**

Create `internal/store/task_manifest_download_test.go`:

```go
package store

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	dbmigrations "github.com/microyahoo/dataflux/migrations"
	"github.com/microyahoo/dataflux/internal/model"
)

func TestMemorySetTaskManifestDownloadIsColumnScoped(t *testing.T) {
	st := NewMemory()
	if err := st.CreateTask(&model.Task{
		ID: "task-dl", Name: "download", Status: model.TaskStatusRunning,
		ManifestFileName: "paths.txt", ManifestLines: 12,
	}); err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	if err := st.SetTaskManifestDownload("task-dl", model.ManifestDownloadReady,
		"dataflux/manifests/task-dl/token/manifest.txt", "", "", &now); err != nil {
		t.Fatal(err)
	}
	got, ok := st.GetTask("task-dl")
	if !ok {
		t.Fatal("task missing")
	}
	if got.ManifestDownloadStatus != model.ManifestDownloadReady {
		t.Fatalf("status = %q", got.ManifestDownloadStatus)
	}
	if got.ManifestLines != 12 {
		t.Fatalf("targeted write clobbered manifest_lines = %d", got.ManifestLines)
	}
	if !got.ManifestDownloadUpdatedAt.Equal(now) {
		t.Fatalf("updated_at = %v, want %v", got.ManifestDownloadUpdatedAt, now)
	}

	// A stale full-row write must not revert the download columns.
	stale := *got
	stale.ManifestDownloadStatus = model.ManifestDownloadNone
	stale.ManifestObjectKey = ""
	if err := st.UpdateTask(&stale); err != nil {
		t.Fatal(err)
	}
	got, _ = st.GetTask("task-dl")
	if got.ManifestDownloadStatus != model.ManifestDownloadReady || got.ManifestObjectKey == "" {
		t.Fatalf("full-row write clobbered download state: %+v", got)
	}
}

func TestMemoryFailUploadingManifestDownloads(t *testing.T) {
	st := NewMemory()
	for _, id := range []string{"uploading-1", "uploading-2", "ready-1"} {
		status := model.ManifestDownloadUploading
		if id == "ready-1" {
			status = model.ManifestDownloadReady
		}
		if err := st.CreateTask(&model.Task{ID: id, Name: id, ManifestDownloadStatus: status}); err != nil {
			t.Fatal(err)
		}
	}
	changed, err := st.FailUploadingManifestDownloads("interrupted", time.Now())
	if err != nil {
		t.Fatal(err)
	}
	if changed != 2 {
		t.Fatalf("changed = %d, want 2", changed)
	}
	ready, _ := st.GetTask("ready-1")
	if ready.ManifestDownloadStatus != model.ManifestDownloadReady {
		t.Fatalf("ready task changed to %q", ready.ManifestDownloadStatus)
	}
}

func TestPGTaskManifestDownloadRoundTrip(t *testing.T) {
	dsn := os.Getenv("DATAFLUX_TEST_PG_DSN")
	if dsn == "" {
		t.Skip("DATAFLUX_TEST_PG_DSN is not set")
	}
	ctx := context.Background()
	if err := dbmigrations.Up(ctx, dsn); err != nil {
		t.Fatalf("migrate test database: %v", err)
	}
	pg, err := NewPG(ctx, dsn)
	if err != nil {
		t.Fatalf("open PostgreSQL store: %v", err)
	}
	t.Cleanup(pg.Close)

	id := fmt.Sprintf("task-dl-pg-%d", time.Now().UnixNano())
	if err := pg.CreateTask(&model.Task{ID: id, Name: id, Status: model.TaskStatusRunning, ManifestLines: 7}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = pg.DeleteTask(id) })

	now := time.Now().UTC()
	if err := pg.SetTaskManifestDownload(id, model.ManifestDownloadReady,
		"dataflux/manifests/key/manifest.txt", "", "", &now); err != nil {
		t.Fatal(err)
	}
	got, ok := pg.GetTask(id)
	if !ok {
		t.Fatal("task missing after update")
	}
	if got.ManifestDownloadStatus != model.ManifestDownloadReady ||
		got.ManifestObjectKey != "dataflux/manifests/key/manifest.txt" ||
		got.ManifestLines != 7 {
		t.Fatalf("task = %+v", got)
	}
}
```

- [ ] **Step 8: Run the store tests to verify they pass**

Run: `go test ./internal/store/ -run 'TestMemorySetTaskManifestDownload|TestMemoryFailUploading|TestPGTaskManifestDownload' -v`

Expected: PASS. The PG test skips when `DATAFLUX_TEST_PG_DSN` is unset.

- [ ] **Step 9: Run the migration tests**

Run: `go test ./migrations/ -v`

Expected: PASS, including `TestLatestVersionMatchesEmbeddedMigrations`.

- [ ] **Step 10: Commit**

```bash
git add migrations internal/model/task.go internal/store/store.go internal/store/task.go internal/store/task_manifest_download_test.go
git commit -m "feat(store): persist local manifest download state"
```

---

### Task 4: 上传注册表与状态写入

**Files:**
- Create: `internal/api/manifest_download.go`
- Modify: `internal/api/api.go` (Server struct fields)

- [ ] **Step 1: Add the Server fields**

In `internal/api/api.go`:

Add the import:

```go
	"github.com/microyahoo/dataflux/internal/manifeststore"
```

In `type Server struct`, after `UploadTempDir`:

```go
	// ManifestStore archives locally uploaded manifests for download. nil
	// disables the feature and every download entry point.
	ManifestStore manifeststore.Store
	// ManifestKeyPrefix is the object-key prefix configured at startup.
	ManifestKeyPrefix string
	// ManifestPublicBaseURL is the public/CDN base for object links.
	ManifestPublicBaseURL string
	// ManifestACL is the canned ACL applied to uploaded objects. Empty relies
	// on the bucket policy instead.
	ManifestACL string
	// manifestUploads tracks in-flight archive uploads by task ID. Value type:
	// manifestUploadEntry.
	manifestUploads sync.Map
	// manifestUploadBackoff is a test seam for retry delays. nil uses the
	// production schedule.
	manifestUploadBackoff []time.Duration
```

- [ ] **Step 2: Write the failing registry/state test**

Create `internal/api/manifest_download_test.go` with the fake store and a first test:

```go
package api

import (
	"context"
	"errors"
	"io"
	"sync"
	"testing"
	"time"

	"github.com/microyahoo/dataflux/internal/manifeststore"
	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/scheduler"
	"github.com/microyahoo/dataflux/internal/store"
)

type fakeManifestStore struct {
	mu          sync.Mutex
	data        map[string][]byte
	options     map[string]manifeststore.UploadOptions
	deleted     []string
	failUploads int
	uploadCalls int
}

func newFakeManifestStore() *fakeManifestStore {
	return &fakeManifestStore{
		data:    make(map[string][]byte),
		options: make(map[string]manifeststore.UploadOptions),
	}
}

func (f *fakeManifestStore) Upload(ctx context.Context, key string, r io.ReaderAt, size int64, opts manifeststore.UploadOptions) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.uploadCalls++
	if f.failUploads > 0 {
		f.failUploads--
		return errors.New("s3 unavailable")
	}
	buf := make([]byte, size)
	if size > 0 {
		if _, err := r.ReadAt(buf, 0); err != nil && !errors.Is(err, io.EOF) {
			return err
		}
	}
	f.data[key] = buf
	f.options[key] = opts
	return nil
}

func (f *fakeManifestStore) Delete(_ context.Context, key string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.deleted = append(f.deleted, key)
	delete(f.data, key)
	return nil
}

func newManifestDownloadTestServer(t *testing.T) (*Server, *store.Memory, *fakeManifestStore) {
	t.Helper()
	st := store.NewMemory()
	srv := NewServer(st, scheduler.New(st), nil, nil, nil)
	fake := newFakeManifestStore()
	srv.ManifestStore = fake
	srv.ManifestKeyPrefix = "dataflux/manifests"
	srv.ManifestPublicBaseURL = "https://cdn.example.com/manifests"
	srv.ManifestACL = "public-read"
	srv.manifestUploadBackoff = []time.Duration{0, 0}
	return srv, st, fake
}

func waitDownloadStatus(t *testing.T, st *store.Memory, taskID string, want model.ManifestDownloadStatus) *model.Task {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		task, ok := st.GetTask(taskID)
		if ok && task.ManifestDownloadStatus == want {
			return task
		}
		if time.Now().After(deadline) {
			if !ok {
				t.Fatalf("task %s disappeared", taskID)
			}
			t.Fatalf("task %s download status = %q, want %q", taskID, task.ManifestDownloadStatus, want)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestStartManifestUploadTransitionsToReady(t *testing.T) {
	srv, st, fake := newManifestDownloadTestServer(t)
	if err := st.CreateTask(&model.Task{
		ID: "task-up", Name: "upload", Status: model.TaskStatusImporting,
		ManifestMode: true, ManifestFileName: "paths.txt", ManifestSource: "",
		ManifestDownloadStatus: model.ManifestDownloadUploading,
		ManifestUploadTempPath: "/tmp/paths.txt",
	}); err != nil {
		t.Fatal(err)
	}
	task, _ := st.GetTask("task-up")
	payload := []byte("a.txt\n")
	srv.startManifestUpload(task, bytesReaderAt(payload), int64(len(payload)), "/tmp/paths.txt", nil)

	got := waitDownloadStatus(t, st, "task-up", model.ManifestDownloadReady)
	if got.ManifestObjectKey == "" {
		t.Fatal("object key is empty after ready")
	}
	fake.mu.Lock()
	defer fake.mu.Unlock()
	if len(fake.data) != 1 {
		t.Fatalf("objects = %d, want 1", len(fake.data))
	}
	if fake.options[got.ManifestObjectKey].ACL != "public-read" {
		t.Fatalf("ACL = %q", fake.options[got.ManifestObjectKey].ACL)
	}
}

func bytesReaderAt(b []byte) io.ReaderAt {
	return &byteReaderAt{data: b}
}

type byteReaderAt struct{ data []byte }

func (b *byteReaderAt) ReadAt(p []byte, off int64) (int, error) {
	if off >= int64(len(b.data)) {
		return 0, io.EOF
	}
	n := copy(p, b.data[off:])
	if n < len(p) {
		return n, io.EOF
	}
	return n, nil
}
```

- [ ] **Step 3: Run the test to verify it fails**

Run: `go test ./internal/api/ -run TestStartManifestUploadTransitionsToReady -v`

Expected: FAIL with `undefined: (Server).startManifestUpload`.

- [ ] **Step 4: Implement the upload machinery**

Create `internal/api/manifest_download.go`:

```go
package api

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"time"

	"github.com/microyahoo/dataflux/internal/manifeststore"
	"github.com/microyahoo/dataflux/internal/model"
)

const manifestUploadTimeout = 6 * time.Hour

type manifestUploadEntry struct {
	cancel    context.CancelFunc
	done      chan struct{}
	objectKey string
	tempPath  string
}

func (s *Server) manifestUploadRetryDelay(attempt int) time.Duration {
	if s.manifestUploadBackoff != nil {
		if attempt < len(s.manifestUploadBackoff) {
			return s.manifestUploadBackoff[attempt]
		}
		return 0
	}
	return time.Duration(1<<attempt) * 2 * time.Second
}

// startManifestUpload archives the local manifest copy in the background.
// It does not touch the import, which keeps reading the same file.
func (s *Server) startManifestUpload(task *model.Task, reader io.ReaderAt, size int64, tempPath string, closeReader func()) {
	if task == nil {
		if closeReader != nil {
			closeReader()
		}
		return
	}
	if s.ManifestStore == nil {
		if closeReader != nil {
			closeReader()
		}
		return
	}
	key, err := manifeststore.NewObjectKey(s.ManifestKeyPrefix, task.ID, task.ManifestFileName)
	if err != nil {
		if closeReader != nil {
			closeReader()
		}
		log.Printf("manifest download task %s: generate object key: %v", task.ID, err)
		_ = s.setManifestDownloadState(task.ID, model.ManifestDownloadFailed, task.ManifestObjectKey, tempPath, "清单文件上传失败，可重试")
		return
	}

	ctx, cancel := context.WithTimeout(context.Background(), manifestUploadTimeout)
	entry := manifestUploadEntry{
		cancel:    cancel,
		done:      make(chan struct{}),
		objectKey: key,
		tempPath:  tempPath,
	}
	s.manifestUploads.Store(task.ID, entry)

	taskID := task.ID
	fileName := task.ManifestFileName
	oldKey := task.ManifestObjectKey
	acl := s.ManifestACL
	store := s.ManifestStore

	go func() {
		defer close(entry.done)
		defer cancel()
		defer func() {
			if current, ok := s.manifestUploads.Load(taskID); ok {
				if currentEntry, ok := current.(manifestUploadEntry); ok && currentEntry.objectKey == key {
					s.manifestUploads.Delete(taskID)
				}
			}
		}()
		if closeReader != nil {
			defer closeReader()
		}

		opts := manifeststore.UploadOptions{
			ContentType:        "text/plain; charset=utf-8",
			ContentDisposition: manifeststore.ObjectContentDisposition(fileName),
			CacheControl:       "public, max-age=31536000, immutable",
			ACL:                acl,
		}
		var uploadErr error
		for attempt := 0; attempt < 3; attempt++ {
			uploadErr = store.Upload(ctx, key, reader, size, opts)
			if uploadErr == nil || ctx.Err() != nil {
				break
			}
			if delay := s.manifestUploadRetryDelay(attempt); delay > 0 {
				select {
				case <-time.After(delay):
				case <-ctx.Done():
				}
			}
		}

		if ctx.Err() != nil {
			// Re-upload, task deletion or lease loss owns the task state. Abort
			// any object this attempt managed to create.
			_ = s.deleteManifestObject(key)
			return
		}
		if uploadErr != nil {
			log.Printf("manifest download task %s: upload failed: %v", taskID, uploadErr)
			_ = s.setManifestDownloadState(taskID, model.ManifestDownloadFailed, oldKey, tempPath, "清单文件上传失败，可重试")
			return
		}
		if err := s.setManifestDownloadState(taskID, model.ManifestDownloadReady, key, "", ""); err != nil {
			log.Printf("manifest download task %s: persist ready state: %v", taskID, err)
			_ = s.deleteManifestObject(key)
			return
		}
		if oldKey != "" && oldKey != key {
			if err := s.deleteManifestObject(oldKey); err != nil {
				log.Printf("manifest download task %s: delete replaced object %s: %v", taskID, oldKey, err)
			}
		}
		if tempPath != "" {
			if err := os.Remove(tempPath); err != nil && !errors.Is(err, os.ErrNotExist) {
				log.Printf("manifest download task %s: remove temp %s: %v", taskID, tempPath, err)
			}
		}
	}()
}

func (s *Server) setManifestDownloadState(taskID string, status model.ManifestDownloadStatus, objectKey, tempPath, errText string) error {
	now := time.Now()
	if err := s.Store.SetTaskManifestDownload(taskID, status, objectKey, tempPath, errText, &now); err != nil {
		return err
	}
	if task, ok := s.Store.GetTask(taskID); ok {
		task.ManifestDownloadStatus = status
		task.ManifestObjectKey = objectKey
		task.ManifestUploadTempPath = tempPath
		task.ManifestDownloadError = errText
		task.ManifestDownloadUpdatedAt = now
		s.publishTaskUpdated(task)
	}
	return nil
}

// cancelAndWaitManifestUpload stops one task's upload and waits for its
// goroutine, so a new upload cannot race the previous writer.
func (s *Server) cancelAndWaitManifestUpload(taskID string) int {
	value, ok := s.manifestUploads.LoadAndDelete(taskID)
	if !ok {
		return 0
	}
	entry, ok := value.(manifestUploadEntry)
	if !ok {
		return 0
	}
	entry.cancel()
	select {
	case <-entry.done:
	case <-time.After(30 * time.Second):
		log.Printf("manifest download task %s: upload did not stop within 30s", taskID)
	}
	return 1
}

// StopManifestUploads cancels every in-flight archive upload and marks the
// interrupted tasks failed. It runs on lease loss and process shutdown.
func (s *Server) StopManifestUploads(ctx context.Context, reason string) int {
	type pending struct {
		taskID string
		entry  manifestUploadEntry
	}
	var entries []pending
	s.manifestUploads.Range(func(key, value any) bool {
		taskID, ok := key.(string)
		entry, entryOK := value.(manifestUploadEntry)
		if !ok || !entryOK {
			return true
		}
		entry.cancel()
		entries = append(entries, pending{taskID: taskID, entry: entry})
		return true
	})
	for _, item := range entries {
		select {
		case <-item.entry.done:
		case <-ctx.Done():
		}
		if task, ok := s.Store.GetTask(item.taskID); ok {
			_ = s.setManifestDownloadState(item.taskID, model.ManifestDownloadFailed,
				task.ManifestObjectKey, task.ManifestUploadTempPath, reason)
		}
	}
	return len(entries)
}

// RecoverInterruptedManifestDownloads marks uploads left in "uploading" by a
// previous primary as failed. Only a new primary calls it.
func (s *Server) RecoverInterruptedManifestDownloads() int {
	changed, err := s.Store.FailUploadingManifestDownloads("清单文件上传被中断，可重试", time.Now())
	if err != nil {
		log.Printf("manifest download: recover interrupted uploads: %v", err)
		return 0
	}
	return changed
}

func (s *Server) deleteManifestObject(key string) error {
	if s.ManifestStore == nil || key == "" {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	return s.ManifestStore.Delete(ctx, key)
}

func (s *Server) deleteManifestArtifacts(task *model.Task) {
	if task == nil {
		return
	}
	if err := s.deleteManifestObject(task.ManifestObjectKey); err != nil {
		log.Printf("manifest download task %s: delete object %s: %v", task.ID, task.ManifestObjectKey, err)
	}
	if task.ManifestUploadTempPath != "" {
		if err := os.Remove(task.ManifestUploadTempPath); err != nil && !errors.Is(err, os.ErrNotExist) {
			log.Printf("manifest download task %s: remove temp %s: %v", task.ID, task.ManifestUploadTempPath, err)
		}
	}
}

// cleanupManifestTemp removes the local copy once the archive is ready and
// otherwise logs that it was kept for retry.
func (s *Server) cleanupManifestTemp(taskID, tempPath, reason string) {
	if tempPath == "" {
		return
	}
	task, ok := s.Store.GetTask(taskID)
	if ok && task.ManifestDownloadStatus == model.ManifestDownloadReady {
		if err := os.Remove(tempPath); err != nil && !errors.Is(err, os.ErrNotExist) {
			log.Printf("manifest download task %s: remove temp %s: %v", taskID, tempPath, err)
		}
		return
	}
	keepManifestUploadTemp(taskID, tempPath, reason)
}

// clearManifestDownload removes archive state when a task switches to a
// remote manifest, which is no longer the locally uploaded file.
func (s *Server) clearManifestDownload(taskID, oldObjectKey string) {
	if taskID == "" {
		return
	}
	if err := s.Store.SetTaskManifestDownload(taskID, model.ManifestDownloadNone, "", "", "", nil); err != nil {
		log.Printf("manifest download task %s: clear state: %v", taskID, err)
	}
	if oldObjectKey != "" {
		if err := s.deleteManifestObject(oldObjectKey); err != nil {
			log.Printf("manifest download task %s: delete replaced object %s: %v", taskID, oldObjectKey, err)
		}
	}
}

func (s *Server) handleDownloadManifestFile(w http.ResponseWriter, r *http.Request) {
	task, _, _, ok := s.loadTaskForRead(w, r, r.PathValue("id"))
	if !ok {
		return
	}
	if s.ManifestStore == nil || task.ManifestSource != "" || task.ManifestFileName == "" {
		writeError(w, http.StatusNotFound, fmt.Errorf("task %s has no locally uploaded manifest", task.ID))
		return
	}
	switch task.ManifestDownloadStatus {
	case model.ManifestDownloadReady:
		if task.ManifestObjectKey == "" {
			writeError(w, http.StatusConflict, fmt.Errorf("清单文件下载暂不可用，请稍后重试"))
			return
		}
		w.Header().Set("Cache-Control", "no-store")
		http.Redirect(w, r, manifeststore.ObjectURL(s.ManifestPublicBaseURL, task.ManifestObjectKey), http.StatusFound)
	case model.ManifestDownloadUploading:
		writeError(w, http.StatusConflict, fmt.Errorf("清单文件上传中，请稍后重试"))
	case model.ManifestDownloadFailed:
		message := task.ManifestDownloadError
		if message == "" {
			message = "清单文件上传失败，可重试"
		}
		writeError(w, http.StatusConflict, fmt.Errorf("%s", message))
	default:
		writeError(w, http.StatusConflict, fmt.Errorf("清单文件下载不可用"))
	}
}

func (s *Server) handleRetryManifestDownload(w http.ResponseWriter, r *http.Request) {
	task, _, ok := s.loadOwnedTask(w, r, r.PathValue("id"))
	if !ok {
		return
	}
	if s.ManifestStore == nil {
		writeError(w, http.StatusNotFound, fmt.Errorf("manifest download is not configured"))
		return
	}
	if task.ManifestDownloadStatus != model.ManifestDownloadFailed {
		writeError(w, http.StatusConflict, fmt.Errorf("只有上传失败的清单可以重试"))
		return
	}
	tempPath := task.ManifestUploadTempPath
	if tempPath == "" {
		writeError(w, http.StatusConflict, fmt.Errorf("原始清单文件已不在服务器上，请重新上传清单"))
		return
	}
	file, err := os.Open(tempPath)
	if err != nil {
		writeError(w, http.StatusConflict, fmt.Errorf("原始清单文件已不在服务器上，请重新上传清单"))
		return
	}
	info, err := file.Stat()
	if err != nil || !info.Mode().IsRegular() {
		file.Close()
		writeError(w, http.StatusConflict, fmt.Errorf("原始清单文件不可用，请重新上传清单"))
		return
	}
	s.cancelAndWaitManifestUpload(task.ID)
	if err := s.setManifestDownloadState(task.ID, model.ManifestDownloadUploading, task.ManifestObjectKey, tempPath, ""); err != nil {
		file.Close()
		writeError(w, http.StatusInternalServerError, fmt.Errorf("persist manifest upload state: %w", err))
		return
	}
	s.startManifestUpload(task, file, info.Size(), tempPath, file.Close)
	writeJSON(w, http.StatusAccepted, map[string]string{"status": string(model.ManifestDownloadUploading)})
}
```

- [ ] **Step 5: Run the test to verify it passes**

Run: `go test ./internal/api/ -run TestStartManifestUploadTransitionsToReady -v`

Expected: PASS.

- [ ] **Step 6: Commit**

```bash
git add internal/api/api.go internal/api/manifest_download.go internal/api/manifest_download_test.go
git commit -m "feat(api): add manifest archive upload machinery"
```

---

### Task 5: 接入 paths-file 本地上传流程

**Files:**
- Modify: `internal/api/api.go:2091-2384` (`handleUploadPathsFile`)

- [ ] **Step 1: Write the failing integration test**

Append to `internal/api/manifest_download_test.go`:

```go
func TestLocalManifestUploadArchivesAndKeepsImportWorking(t *testing.T) {
	st := store.NewMemory()
	server := NewServer(st, scheduler.New(st), nil, nil, nil)
	server.UploadTempDir = t.TempDir()
	createSplitRemote(t, st)
	fake := newFakeManifestStore()
	server.ManifestStore = fake
	server.ManifestKeyPrefix = "dataflux/manifests"
	server.ManifestPublicBaseURL = "https://cdn.example.com/manifests"
	server.ManifestACL = "public-read"
	server.manifestUploadBackoff = []time.Duration{0, 0}
	taskID := createManifestTaskForSplit(t, server)

	var buf bytes.Buffer
	writer := multipart.NewWriter(&buf)
	_ = writer.WriteField("list_type", "file_list")
	part, err := writer.CreateFormFile("file", "paths.txt")
	if err != nil {
		t.Fatal(err)
	}
	_, _ = io.WriteString(part, "/data/localbox/input/one.txt\n/data/localbox/input/two.txt\n")
	writer.Close()

	request := httptest.NewRequest(http.MethodPost, "/api/tasks/"+taskID+"/paths-file", &buf)
	request.Header.Set("Content-Type", writer.FormDataContentType())
	request = request.WithContext(auth.WithUser(request.Context(), &auth.User{Username: "alice"}))
	recorder := httptest.NewRecorder()
	server.Routes().ServeHTTP(recorder, request)
	if recorder.Code != http.StatusAccepted {
		t.Fatalf("status=%d body=%s", recorder.Code, recorder.Body.String())
	}

	got := waitDownloadStatus(t, st, taskID, model.ManifestDownloadReady)
	if got.ManifestFileName != "paths.txt" {
		t.Fatalf("manifest_file_name = %q", got.ManifestFileName)
	}
	if got.ManifestObjectKey == "" {
		t.Fatal("object key is empty")
	}
	fake.mu.Lock()
	body := fake.data[got.ManifestObjectKey]
	fake.mu.Unlock()
	if string(body) != "/data/localbox/input/one.txt\n/data/localbox/input/two.txt\n" {
		t.Fatalf("archived body = %q", body)
	}
}
```

Add the imports used by this test to the file's import block:

```go
	"bytes"
	"mime/multipart"
	"net/http"
	"net/http/httptest"

	"github.com/microyahoo/dataflux/internal/auth"
```

- [ ] **Step 2: Run the test to verify it fails**

Run: `go test ./internal/api/ -run TestLocalManifestUploadArchives -v`

Expected: FAIL — `ManifestDownloadStatus` stays empty because the handler does not start the upload yet.

- [ ] **Step 3: Wire the local upload branch**

In `handleUploadPathsFile`, after `replacingImport := s.hasManifestImport(task.ID)` and `s.cancelAndWaitManifestImport(task.ID)`, add:

```go
	s.cancelAndWaitManifestUpload(task.ID)
```

In the `if task.ListFirstCopy || task.DiffPrecheck {` branch, before `task.ManifestSource = sourceFS`, capture the old key and clear the archive state after the task is persisted:

Replace the start of that branch with:

```go
	if task.ListFirstCopy || task.DiffPrecheck {
		if sourceFS == "" {
			discardUpload()
			s.rejectManifestUpload(w, task, http.StatusBadRequest,
				fmt.Errorf("list_first_copy large selections must be read from a remote manifest; local uploads cannot be consumed by the source Agent"))
			return
		}
		oldObjectKey := task.ManifestObjectKey
		task.ManifestSource = sourceFS
		task.ListFirstType = listType
		task.ManifestFileName = ""
		task.ManifestLines = 0
		task.ManifestShards = 0
		task.ManifestDownloadStatus = model.ManifestDownloadNone
		task.ManifestObjectKey = ""
		task.ManifestUploadTempPath = ""
		task.ManifestDownloadError = ""
		task.ManifestDownloadUpdatedAt = time.Time{}
```

After the successful `s.Store.UpdateTask(task)` in that branch (before `s.publishTaskUpdated(task)`), add:

```go
		s.clearManifestDownload(task.ID, oldObjectKey)
```

Do the same in the generic remote branch. Immediately before:

```go
	if sourceFS != "" {
		s.handleRemoteManifestSplit(w, task, sourceFS, listType, form.region, replacingImport)
		return
	}
```

add:

```go
	if sourceFS != "" {
		s.clearManifestDownload(task.ID, task.ManifestObjectKey)
		s.handleRemoteManifestSplit(w, task, sourceFS, listType, form.region, replacingImport)
		return
	}
```

In the local-upload block, after the successful `s.Store.UpdateTask(task)` and `s.publishTaskUpdated(task)`, and before the `writeJSON` response, add:

```go
	if s.ManifestStore != nil {
		if info, statErr := tmp.Stat(); statErr == nil {
			if err := s.setManifestDownloadState(task.ID, model.ManifestDownloadUploading,
				task.ManifestObjectKey, tmpPath, ""); err == nil {
				s.startManifestUpload(task, tmp, info.Size(), tmpPath, nil)
			} else {
				log.Printf("manifest download task %s: persist uploading state: %v", task.ID, err)
			}
		} else {
			log.Printf("manifest download task %s: stat upload temp: %v", task.ID, statErr)
		}
	}
```

Replace the import goroutine's cleanup defer:

```go
		// TODO: remove the temp file; kept for now, see keepManifestUploadTemp.
		// defer os.Remove(tmpPath)
		defer keepManifestUploadTemp(task.ID, tmpPath, "import finished")
```

with:

```go
		defer s.cleanupManifestTemp(task.ID, tmpPath, "import finished")
```

Do not change the other `keepManifestUploadTemp` calls on failure paths.

- [ ] **Step 4: Run the test to verify it passes**

Run: `go test ./internal/api/ -run TestLocalManifestUploadArchives -v`

Expected: PASS.

- [ ] **Step 5: Run the existing local-upload tests**

Run: `go test ./internal/api/ -run 'TestLocalManifestUpload|TestCreateManifestTask' -v`

Expected: PASS.

- [ ] **Step 6: Commit**

```bash
git add internal/api/api.go internal/api/manifest_download_test.go
git commit -m "feat(api): archive local manifest uploads in the background"
```

---

### Task 6: 下载与重试路由

**Files:**
- Modify: `internal/api/openapi.go` (passthrough handlers + huma registrations)

- [ ] **Step 1: Write the failing route tests**

Append to `internal/api/manifest_download_test.go`:

```go
func createTaskWithManifestDownload(t *testing.T, st *store.Memory, id string, status model.ManifestDownloadStatus, key string) {
	t.Helper()
	if err := st.CreateTask(&model.Task{
		ID: id, Name: id, Owner: "alice", TaskType: model.TaskTypeSync,
		Status: model.TaskStatusRunning, ManifestMode: true,
		ManifestFileName: "paths.txt", ManifestSource: "",
		ManifestDownloadStatus: status, ManifestObjectKey: key,
	}); err != nil {
		t.Fatal(err)
	}
}

func doTaskRequest(server *Server, method, target string, user *auth.User) *httptest.ResponseRecorder {
	req := httptest.NewRequest(method, target, nil)
	req = req.WithContext(auth.WithUser(req.Context(), user))
	rec := httptest.NewRecorder()
	server.Routes().ServeHTTP(rec, req)
	return rec
}

func TestManifestFileRedirectsWhenReady(t *testing.T) {
	srv, st, _ := newManifestDownloadTestServer(t)
	createTaskWithManifestDownload(t, st, "task-ready", model.ManifestDownloadReady, "dataflux/manifests/task-ready/token/manifest.txt")

	rec := doTaskRequest(srv, http.MethodGet, "/api/tasks/task-ready/manifest-file", &auth.User{Username: "alice"})
	if rec.Code != http.StatusFound {
		t.Fatalf("status = %d body=%s", rec.Code, rec.Body.String())
	}
	want := "https://cdn.example.com/manifests/dataflux/manifests/task-ready/token/manifest.txt"
	if got := rec.Header().Get("Location"); got != want {
		t.Fatalf("Location = %q, want %q", got, want)
	}
}

func TestManifestFileRejectsNotReadyAndRemoteManifests(t *testing.T) {
	srv, st, _ := newManifestDownloadTestServer(t)
	createTaskWithManifestDownload(t, st, "task-uploading", model.ManifestDownloadUploading, "")

	rec := doTaskRequest(srv, http.MethodGet, "/api/tasks/task-uploading/manifest-file", &auth.User{Username: "alice"})
	if rec.Code != http.StatusConflict {
		t.Fatalf("uploading status = %d, want 409", rec.Code)
	}

	if err := st.CreateTask(&model.Task{
		ID: "task-remote", Name: "remote", Owner: "alice", Status: model.TaskStatusRunning,
		ManifestMode: true, ManifestSource: "s3box:list.txt", ManifestFileName: "",
	}); err != nil {
		t.Fatal(err)
	}
	rec = doTaskRequest(srv, http.MethodGet, "/api/tasks/task-remote/manifest-file", &auth.User{Username: "alice"})
	if rec.Code != http.StatusNotFound {
		t.Fatalf("remote status = %d, want 404", rec.Code)
	}
}

func TestManifestFileAllowsShareLinkButNotOtherUsers(t *testing.T) {
	srv, st, _ := newManifestDownloadTestServer(t)
	createTaskWithManifestDownload(t, st, "task-share", model.ManifestDownloadReady, "k")
	task, _ := st.GetTask("task-share")
	task.ShareToken = "share-token"
	if err := st.UpdateTaskShareToken("task-share", "share-token", time.Now()); err != nil {
		t.Fatal(err)
	}

	rec := doTaskRequest(srv, http.MethodGet, "/api/tasks/task-share/manifest-file?share=share-token", &auth.User{Username: "bob"})
	if rec.Code != http.StatusFound {
		t.Fatalf("share status = %d body=%s", rec.Code, rec.Body.String())
	}
	rec = doTaskRequest(srv, http.MethodGet, "/api/tasks/task-share/manifest-file", &auth.User{Username: "bob"})
	if rec.Code != http.StatusNotFound {
		t.Fatalf("other user status = %d, want 404", rec.Code)
	}
}

func TestRetryManifestDownloadRestartsUpload(t *testing.T) {
	srv, st, fake := newManifestDownloadTestServer(t)
	path := filepath.Join(t.TempDir(), "paths.txt")
	if err := os.WriteFile(path, []byte("a.txt\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	createTaskWithManifestDownload(t, st, "task-retry", model.ManifestDownloadFailed, "")
	if err := st.SetTaskManifestDownload("task-retry", model.ManifestDownloadFailed, "", path, "upload failed", nil); err != nil {
		t.Fatal(err)
	}

	rec := doTaskRequest(srv, http.MethodPost, "/api/tasks/task-retry/manifest-file/retry", &auth.User{Username: "alice"})
	if rec.Code != http.StatusAccepted {
		t.Fatalf("status = %d body=%s", rec.Code, rec.Body.String())
	}
	got := waitDownloadStatus(t, st, "task-retry", model.ManifestDownloadReady)
	fake.mu.Lock()
	objects := len(fake.data)
	fake.mu.Unlock()
	if objects != 1 || got.ManifestObjectKey == "" {
		t.Fatalf("objects=%d key=%q", objects, got.ManifestObjectKey)
	}
}
```

Add `path/filepath` and `os` to the imports.

- [ ] **Step 2: Run the tests to verify they fail**

Run: `go test ./internal/api/ -run 'TestManifestFile|TestRetryManifest' -v`

Expected: FAIL with 404 (routes not registered).

- [ ] **Step 3: Add the passthrough handlers and registrations**

In `internal/api/openapi.go`, after `humaExportInsightCSV`:

```go
func (s *Server) humaDownloadManifestFile(_ context.Context, _ *passthroughInput) (*passthroughOutput, error) {
	return &passthroughOutput{Body: func(hctx huma.Context) {
		r, w := humago.Unwrap(hctx)
		s.handleDownloadManifestFile(w, r)
	}}, nil
}

func (s *Server) humaRetryManifestDownload(_ context.Context, _ *passthroughInput) (*passthroughOutput, error) {
	return &passthroughOutput{Body: func(hctx huma.Context) {
		r, w := humago.Unwrap(hctx)
		s.handleRetryManifestDownload(w, r)
	}}, nil
}
```

After the `exportInsightCSV` registration:

```go
	huma.Register(api, huma.Operation{
		OperationID: "downloadManifestFile", Method: http.MethodGet, Path: "/api/tasks/{id}/manifest-file",
		Summary: "Download a locally uploaded manifest file", Tags: []string{"tasks"},
		Description: `Redirects to the public object URL for the manifest a user uploaded through POST /api/tasks/{id}/paths-file.

Returns 409 while the archive upload is still running or failed, and 404 when the task's manifest came from a remote path or the feature is not configured. The redirect location is public; the caller still needs read access to the task (owner, admin, public task or a valid ?share= token).`,
	}, s.humaDownloadManifestFile)
	huma.Register(api, huma.Operation{
		OperationID: "retryManifestDownload", Method: http.MethodPost, Path: "/api/tasks/{id}/manifest-file/retry",
		Summary: "Retry a failed manifest archive upload", Tags: []string{"tasks"},
		Description: `Restarts the S3 upload for a locally uploaded manifest whose archive copy failed.

Owner or admin only. Returns 202 and starts the upload in the background. Returns 409 when the upload is not in a failed state or the original local copy is no longer available; in that case the user must upload the manifest again.`,
	}, s.humaRetryManifestDownload)
```

- [ ] **Step 4: Run the tests to verify they pass**

Run: `go test ./internal/api/ -run 'TestManifestFile|TestRetryManifest' -v`

Expected: PASS.

- [ ] **Step 5: Document the new paths in the OpenAPI test**

In `internal/api/openapi_test.go`, add the two paths to the expected list in `TestOpenAPISpecListsMigratedTaskPaths`:

```go
		"/api/tasks/{id}/manifest-file",
		"/api/tasks/{id}/manifest-file/retry",
```

- [ ] **Step 6: Run the OpenAPI tests**

Run: `go test ./internal/api/ -run TestOpenAPI -v`

Expected: PASS.

- [ ] **Step 7: Commit**

```bash
git add internal/api/openapi.go internal/api/openapi_test.go internal/api/manifest_download_test.go
git commit -m "feat(api): add manifest download and retry endpoints"
```

---

### Task 7: 生命周期钩子与启动装配

**Files:**
- Modify: `internal/api/api.go:406-414` (`NewServer` hooks)
- Modify: `cmd/server/main.go` (store construction, leader hooks, shutdown)
- Modify: `deploy/k8s/03-dataflux.yaml`

- [ ] **Step 1: Add the task-deleted hook**

In `NewServer`, extend the existing hook:

```go
	sch.OnTaskDeleted = func(t *model.Task) {
		srv.deleteManifestArtifacts(t)
		srv.publishTaskDeleted(t.ID, t.Owner, taskIsPubliclyVisible(t))
	}
```

- [ ] **Step 2: Cancel uploads during task deletion**

In `handleDeleteTask`, after `s.cancelAndWaitManifestImport(id)`:

```go
	s.cancelAndWaitManifestUpload(id)
```

- [ ] **Step 3: Build the store in `cmd/server/main.go`**

Add imports:

```go
	"github.com/microyahoo/dataflux/internal/manifeststore"
```

After `srv := api.NewServer(...)` and the existing configuration block, add:

```go
	manifestCfg, err := config.ManifestStoreFromEnv()
	if err != nil {
		log.Fatalf("configure manifest download: %v", err)
	}
	if manifestCfg.Enabled() {
		store, err := manifeststore.NewS3(context.Background(), manifeststore.S3Config{
			Endpoint:        manifestCfg.Endpoint,
			Region:          manifestCfg.Region,
			Bucket:          manifestCfg.Bucket,
			AccessKeyID:     manifestCfg.AccessKeyID,
			SecretAccessKey: manifestCfg.SecretAccessKey,
			PublicBaseURL:   manifestCfg.PublicBaseURL,
			ACL:             manifestCfg.ACL,
			ForcePathStyle:  manifestCfg.ForcePathStyle,
		})
		if err != nil {
			log.Fatalf("configure manifest download: %v", err)
		}
		srv.ManifestStore = store
		srv.ManifestKeyPrefix = manifestCfg.Prefix
		srv.ManifestPublicBaseURL = manifestCfg.PublicBaseURL
		srv.ManifestACL = manifestCfg.ACL
		log.Printf("manifest downloads enabled (bucket=%s prefix=%s)", manifestCfg.Bucket, manifestCfg.Prefix)
	}
```

In `OnBecomeLead`, after `RecoverInterruptedLocalManifestImports`:

```go
			if recovered := srv.RecoverInterruptedManifestDownloads(); recovered > 0 {
				log.Printf("marked %d interrupted manifest download(s) failed", recovered)
			}
```

In `OnLoseLead`, after `StopLocalManifestImports`:

```go
			if uploads := srv.StopManifestUploads(leaseLossCtx, "清单文件上传因主节点切换而中断，可重试"); uploads > 0 {
				log.Printf("stopped %d manifest download upload(s) after primary lease loss", uploads)
			}
```

In the shutdown path, after `srv.ShutdownManifestImports(shutdownCtx)`:

```go
		if uploads := srv.StopManifestUploads(shutdownCtx, "清单文件上传因服务关闭而中断，可重试"); uploads > 0 {
			log.Printf("stopped %d manifest download upload(s)", uploads)
		}
```

- [ ] **Step 4: Document the deployment variables**

In `deploy/k8s/03-dataflux.yaml`, add a commented block below the existing optional Feishu env entries:

```yaml
            # 本地上传清单文件下载（可选）。bucket 为空时功能关闭。
            # 非密钥项可直接写 value；密钥建议放进 dataflux-secrets。
            # - name: DATAFLUX_MANIFEST_S3_ENDPOINT
            #   value: "https://s3-compatible.internal"
            # - name: DATAFLUX_MANIFEST_S3_BUCKET
            #   value: "dataflux-manifests"
            # - name: DATAFLUX_MANIFEST_S3_PUBLIC_BASE_URL
            #   value: "https://cdn.example.com/dataflux/manifests"
            # - name: DATAFLUX_MANIFEST_S3_ACCESS_KEY
            #   valueFrom:
            #     secretKeyRef: { name: dataflux-secrets, key: manifest-s3-access-key }
            # - name: DATAFLUX_MANIFEST_S3_SECRET_KEY
            #   valueFrom:
            #     secretKeyRef: { name: dataflux-secrets, key: manifest-s3-secret-key }
```

- [ ] **Step 5: Compile and run lifecycle tests**

Run:

```bash
go build ./cmd/server
go test ./internal/api/ -run 'TestStartManifestUpload|TestManifestFile|TestRetryManifest|TestLocalManifestUploadArchives' -v
```

Expected: build succeeds; tests PASS.

- [ ] **Step 6: Commit**

```bash
git add internal/api/api.go cmd/server/main.go deploy/k8s/03-dataflux.yaml
git commit -m "feat(server): wire manifest download lifecycle"
```

---

### Task 8: 前端三态与重试

**Files:**
- Modify: `web/src/api/types.ts:309-324`
- Modify: `web/src/api/tasks.ts`
- Modify: `web/src/pages/TaskDetailPage.tsx:547-551,1013-1021`
- Modify: `web/src/pages/TaskDetailPage.test.tsx:15-32,178`

- [ ] **Step 1: Write the failing frontend tests**

In `web/src/pages/TaskDetailPage.test.tsx`, add `retryManifestDownload: vi.fn()` to the hoisted `api` object. Then add tests inside `describe('TaskDetailPage', ...)`:

```tsx
  it('links the uploaded manifest when the archive is ready', async () => {
    renderDetail({
      manifest_mode: true,
      manifest_file_name: 'paths.txt',
      manifest_download_status: 'ready',
    })
    const link = await screen.findByRole('link', { name: /paths\.txt/ })
    expect(link).toHaveAttribute('href', '/api/tasks/t1/manifest-file')
  })

  it('keeps the share token on the manifest download link', async () => {
    renderDetail(
      {
        read_only: true,
        manifest_mode: true,
        manifest_file_name: 'paths.txt',
        manifest_download_status: 'ready',
      },
      '/task/t1?share=share-123',
    )
    const link = await screen.findByRole('link', { name: /paths\.txt/ })
    expect(link).toHaveAttribute('href', '/api/tasks/t1/manifest-file?share=share-123')
  })

  it('shows the manifest upload state', async () => {
    renderDetail({
      manifest_mode: true,
      manifest_file_name: 'paths.txt',
      manifest_download_status: 'uploading',
    })
    expect(await screen.findByText(/清单文件上传中/)).toBeInTheDocument()
  })

  it('offers retry when the manifest upload failed', async () => {
    api.retryManifestDownload.mockResolvedValue({ status: 'uploading' })
    renderDetail({
      manifest_mode: true,
      manifest_file_name: 'paths.txt',
      manifest_download_status: 'failed',
    })
    const button = await screen.findByRole('button', { name: '重试清单上传' })
    await userEvent.setup().click(button)
    expect(api.retryManifestDownload).toHaveBeenCalledWith('t1')
  })
```

- [ ] **Step 2: Run the tests to verify they fail**

Run: `cd web && npx vitest run src/pages/TaskDetailPage.test.tsx`

Expected: FAIL — the link/button are not rendered.

- [ ] **Step 3: Add the API type fields**

In `web/src/api/types.ts`, after `manifest_file_name`:

```ts
  manifest_download_status?: 'uploading' | 'ready' | 'failed'
  manifest_download_error?: string
```

- [ ] **Step 4: Add the retry client**

In `web/src/api/tasks.ts`, after `uploadPathsFile`:

```ts
export function retryManifestDownload(id: string) {
  return postJSON<{ status: string }>(`/api/tasks/${encodeURIComponent(id)}/manifest-file/retry`, {})
}
```

- [ ] **Step 5: Update the detail page**

In `web/src/pages/TaskDetailPage.tsx`, extend the import from `@/api/tasks`:

```tsx
import { taskDetailQuery, listInsightHistory, listShardLogs, listShards, listTaskErrors, listTaskFilterPaths, listTaskRuns, retryManifestDownload, retryShard, scanTask, shareTask, setTaskPublic, stopTask, deleteTask, updateTask } from '@/api/tasks'
```

Change the detail query polling so an in-flight upload is observed:

```tsx
  const { data: task, isLoading: taskLoading, error: taskError } = useQuery({
    ...taskDetailQuery(id, shareParam),
    refetchInterval: (query) => {
      const current = query.state.data
      if (current?.manifest_download_status === 'uploading') return 3000
      return current?.insight_kind && current.insight_kind !== 'capacity' && !taskIsTerminal(current) ? 2000 : false
    },
    refetchOnWindowFocus: true,
  })
```

Add the retry state next to the other state hooks (after `const [savingVisibility, setSavingVisibility] = useState(false)` at line ~614, before the `if (taskLoading)` early return):

```tsx
  const [manifestRetrying, setManifestRetrying] = useState(false)
```

Add the handler next to the other action handlers (for example immediately before `async function updatePriority`):

```tsx
  async function handleRetryManifestDownload() {
    if (!task) return
    setManifestRetrying(true)
    try {
      await retryManifestDownload(task.id)
      toast('清单文件重新上传已开始', 'success')
      await queryClient.invalidateQueries({ queryKey: ['task', id] })
    } catch (e) {
      toast(`重试失败: ${(e as Error).message}`, 'error')
    } finally {
      setManifestRetrying(false)
    }
  }
```

Replace the local-manifest branch of the `清单来源` row:

```tsx
	manifestInfoRows.push(['清单来源', generatedManifestSource ?? (task.manifest_source
		? <span className="font-mono text-[12.5px] font-medium text-[#334155]">{task.manifest_source}</span>
		: `本地上传 · ${task.manifest_file_name || '—'}`)])
```

with:

```tsx
	const localManifestSource = (() => {
		if (task.manifest_source || !task.manifest_file_name) return null
		const fileName = task.manifest_file_name
		if (task.manifest_download_status === 'ready') {
			const href = `/api/tasks/${encodeURIComponent(task.id)}/manifest-file${shareToken ? `?share=${encodeURIComponent(shareToken)}` : ''}`
			return (
				<a href={href} className="text-[#2563eb] hover:underline">
					{fileName} <span className="text-[12px]">下载</span>
				</a>
			)
		}
		if (task.manifest_download_status === 'uploading') {
			return <span>{fileName}（清单文件上传中…）</span>
		}
		if (task.manifest_download_status === 'failed') {
			return (
				<span className="inline-flex items-center gap-2">
					<span>{fileName}（上传失败）</span>
					{!task.read_only && (
						<button
							type="button"
							onClick={() => void handleRetryManifestDownload()}
							disabled={manifestRetrying}
							className="rounded border border-[#dbe3ee] bg-white px-2 py-0.5 text-[12px] text-[#2563eb] hover:border-[#93c5fd] disabled:opacity-50"
						>
							重试清单上传
						</button>
					)}
				</span>
			)
		}
		return `本地上传 · ${fileName}`
	})()
	manifestInfoRows.push(['清单来源', generatedManifestSource ?? (task.manifest_source
		? <span className="font-mono text-[12.5px] font-medium text-[#334155]">{task.manifest_source}</span>
		: localManifestSource ?? `本地上传 · ${task.manifest_file_name || '—'}`)])
```

- [ ] **Step 6: Run the frontend tests to verify they pass**

Run: `cd web && npx vitest run src/pages/TaskDetailPage.test.tsx`

Expected: PASS.

- [ ] **Step 7: Run the full frontend test suite**

Run: `cd web && npm test`

Expected: PASS.

- [ ] **Step 8: Commit**

```bash
git add web/src/api/types.ts web/src/api/tasks.ts web/src/pages/TaskDetailPage.tsx web/src/pages/TaskDetailPage.test.tsx
git commit -m "feat(web): show manifest download state and retry"
```

---

### Task 9: 全量验证与文档

**Files:**
- Modify: `docs/manifest-download-design.md` (status line only)
- Optionally modify: `README.md` (deployment config pointer)

- [ ] **Step 1: Update the design status**

In `docs/manifest-download-design.md`, change:

```markdown
状态：待评审
```

to:

```markdown
状态：已实现
```

- [ ] **Step 2: Run all Go tests**

Run:

```bash
go test ./internal/manifeststore/ ./internal/config/ ./internal/store/ ./internal/api/ ./migrations/
```

Expected: PASS. (PG-only tests skip when `DATAFLUX_TEST_PG_DSN` is unset.)

- [ ] **Step 3: Run the frontend build**

Run:

```bash
cd web && npm run build
```

Expected: TypeScript and Vite build succeed.

- [ ] **Step 4: Run the end-to-end manual check against MinIO (optional)**

If a MinIO/S3-compatible endpoint is available:

```bash
export DATAFLUX_MANIFEST_S3_ENDPOINT=http://127.0.0.1:9000
export DATAFLUX_MANIFEST_S3_REGION=us-east-1
export DATAFLUX_MANIFEST_S3_BUCKET=dataflux-manifests
export DATAFLUX_MANIFEST_S3_ACCESS_KEY=minioadmin
export DATAFLUX_MANIFEST_S3_SECRET_KEY=minioadmin
export DATAFLUX_MANIFEST_S3_PUBLIC_BASE_URL=http://127.0.0.1:9000/dataflux-manifests
go run ./cmd/server --config '' &
```

Then create a manifest-mode task through the UI, upload a small list, and verify:

1. `GET /api/tasks/{id}/manifest-file` returns 302 while the task detail shows download ready.
2. Fetching the Location downloads the original file.
3. `DELETE /api/tasks/{id}` removes the object.
4. With `DATAFLUX_MANIFEST_S3_BUCKET` unset, the download entry is absent and behavior is unchanged.

- [ ] **Step 5: Commit**

```bash
git add docs/manifest-download-design.md README.md
git commit -m "docs: mark manifest download design as implemented"
```

---

## Self-Review Notes

- Spec coverage: async upload (Task 4/5), public-read metadata (Task 1), task lifecycle cleanup (Task 3/7), download and retry API (Task 6), UI states (Task 8), env config (Task 2/7), tests (all tasks).
- Full-row `UpdateTask` deliberately does not write the download columns; the Memory store mirrors that to keep tests representative.
- Re-upload serialization is enforced in the handler (`cancelAndWaitManifestUpload`); the new object key is switched only after a successful upload.
- On S3 failure the task import and transfer are untouched; only the download status moves to `failed`.