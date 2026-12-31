package manifeststore

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
)

// capturedRequest is one request recorded by an httptest S3 endpoint.
type capturedRequest struct {
	request *http.Request
	body    []byte
}

func newTestS3Store(t *testing.T, cfg S3Config) *S3Store {
	t.Helper()
	store, err := NewS3(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	return store
}

// TestNewS3UploaderDisablesAutomaticChecksums pins the multipart fix: the
// uploader does not inherit the client's RequestChecksumCalculation, and its
// WhenSupported default adds a CRC32 trailer that Ceph RGW rejects with
// XAmzContentSHA256Mismatch. Multipart uploads must stay checksum-free unless
// an operation explicitly requires one.
func TestNewS3UploaderDisablesAutomaticChecksums(t *testing.T) {
	store := newTestS3Store(t, S3Config{
		Endpoint:        "http://127.0.0.1:1",
		Region:          "us-east-1",
		Bucket:          "bucket",
		AccessKeyID:     "ak",
		SecretAccessKey: "sk",
		PublicBaseURL:   "https://cdn.example.com",
		ForcePathStyle:  true,
	})
	if got := store.uploader.RequestChecksumCalculation; got != aws.RequestChecksumCalculationWhenRequired {
		t.Fatalf("uploader checksum calculation = %q, want %q", got, aws.RequestChecksumCalculationWhenRequired)
	}
}

func TestS3StoreUploadsPublicObjectWithMetadata(t *testing.T) {
	var mu sync.Mutex
	var captured []capturedRequest
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		mu.Lock()
		captured = append(captured, capturedRequest{
			request: r.Clone(context.Background()),
			body:    body,
		})
		mu.Unlock()
		w.Header().Set("ETag", `"etag"`)
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	store := newTestS3Store(t, S3Config{
		Endpoint:        srv.URL,
		Region:          "us-east-1",
		Bucket:          "bucket",
		AccessKeyID:     "ak",
		SecretAccessKey: "sk",
		PublicBaseURL:   "https://cdn.example.com",
		ACL:             "public-read",
		ForcePathStyle:  true,
	})

	payload := []byte("a.txt\nb.txt\n")
	err := store.Upload(context.Background(), "dataflux/manifests/t1/token/manifest.txt",
		bytes.NewReader(payload), int64(len(payload)), UploadOptions{
			ContentType:        "text/plain; charset=utf-8",
			ContentDisposition: ObjectContentDisposition("清单.txt"),
			CacheControl:       "public, max-age=31536000, immutable",
			ACL:                "public-read",
		})
	if err != nil {
		t.Fatal(err)
	}

	mu.Lock()
	defer mu.Unlock()
	if len(captured) != 1 {
		t.Fatalf("requests = %d, want 1", len(captured))
	}
	got := captured[0].request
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
	if !bytes.Equal(captured[0].body, payload) {
		t.Fatalf("body = %q, want %q", captured[0].body, payload)
	}
}

func TestS3StoreACLFallsBackToConfig(t *testing.T) {
	for _, tc := range []struct {
		name   string
		cfgACL string
		want   string
	}{
		{name: "config ACL used when opts empty", cfgACL: "public-read", want: "public-read"},
		{name: "no ACL header when both empty", cfgACL: "", want: ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var mu sync.Mutex
			var header http.Header
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				mu.Lock()
				header = r.Header.Clone()
				mu.Unlock()
				_, _ = io.Copy(io.Discard, r.Body)
				w.Header().Set("ETag", `"etag"`)
				w.WriteHeader(http.StatusOK)
			}))
			defer srv.Close()

			store := newTestS3Store(t, S3Config{
				Endpoint:        srv.URL,
				Region:          "us-east-1",
				Bucket:          "bucket",
				AccessKeyID:     "ak",
				SecretAccessKey: "sk",
				PublicBaseURL:   "https://cdn.example.com",
				ACL:             tc.cfgACL,
				ForcePathStyle:  true,
			})

			payload := []byte("x\n")
			if err := store.Upload(context.Background(), "k/manifest.txt",
				bytes.NewReader(payload), int64(len(payload)), UploadOptions{}); err != nil {
				t.Fatal(err)
			}

			mu.Lock()
			defer mu.Unlock()
			if header == nil {
				t.Fatal("no request captured")
			}
			got := header.Values("X-Amz-Acl")
			if tc.want == "" {
				if len(got) != 0 {
					t.Fatalf("X-Amz-Acl = %q, want no header", got)
				}
				return
			}
			if len(got) != 1 || got[0] != tc.want {
				t.Fatalf("X-Amz-Acl = %q, want [%q]", got, tc.want)
			}
		})
	}
}

func TestS3StoreDelete(t *testing.T) {
	var mu sync.Mutex
	var method, path string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		method, path = r.Method, r.URL.Path
		mu.Unlock()
		w.WriteHeader(http.StatusNoContent)
	}))
	defer srv.Close()

	store := newTestS3Store(t, S3Config{
		Endpoint: srv.URL, Region: "us-east-1", Bucket: "bucket",
		AccessKeyID: "ak", SecretAccessKey: "sk", PublicBaseURL: "https://cdn.example.com",
		ForcePathStyle: true,
	})
	if err := store.Delete(context.Background(), "dataflux/manifests/t1/token/manifest.txt"); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	defer mu.Unlock()
	if method != http.MethodDelete || path != "/bucket/dataflux/manifests/t1/token/manifest.txt" {
		t.Fatalf("method=%s path=%q", method, path)
	}
}

func TestNewS3RejectsInvalidConfig(t *testing.T) {
	valid := S3Config{
		Endpoint:        "https://s3.example.com",
		Region:          "us-east-1",
		Bucket:          "bucket",
		AccessKeyID:     "ak",
		SecretAccessKey: "sk",
		PublicBaseURL:   "https://cdn.example.com",
	}
	for _, tc := range []struct {
		name   string
		mutate func(*S3Config)
	}{
		{name: "empty bucket", mutate: func(c *S3Config) { c.Bucket = "" }},
		{name: "invalid endpoint", mutate: func(c *S3Config) { c.Endpoint = "ftp://example.com" }},
		{name: "empty public base URL", mutate: func(c *S3Config) { c.PublicBaseURL = "" }},
		{name: "access key without secret", mutate: func(c *S3Config) { c.SecretAccessKey = "" }},
		{name: "empty region", mutate: func(c *S3Config) { c.Region = "" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := valid
			tc.mutate(&cfg)
			if _, err := NewS3(context.Background(), cfg); err == nil {
				t.Fatal("NewS3 succeeded, want error")
			}
		})
	}
}
