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
//
// Upload reads the object content through r, which must implement
// io.ReaderAt (the whole upload may be retried, so the source cannot be a
// plain stream). size is the authoritative byte length of the object. Errors
// are returned untranslated; the caller logs them and maps them to an API
// response.
type Store interface {
	Upload(ctx context.Context, key string, r io.ReaderAt, size int64, opts UploadOptions) error
	Delete(ctx context.Context, key string) error
}

var safeKeySegment = regexp.MustCompile(`^[A-Za-z0-9._-]+$`)

func validKeySegment(segment string) bool {
	return segment != "." && segment != ".." && safeKeySegment.MatchString(segment)
}

// NewObjectKey builds an unguessable key:
//
//	{prefix}/{taskID}/{256-bit token}/manifest{ext}
//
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
	if fileName == "" {
		fileName = "manifest.txt"
	}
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
