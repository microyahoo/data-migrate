package auth

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
)

// SessionCookie is the name of the browser cookie holding the session token.
const SessionCookie = "dm_session"

// DefaultSessionTTL is used when the config leaves it at zero.
const DefaultSessionTTL = 8 * time.Hour

// SessionStore persists User → token mappings. Implementations must be
// safe for concurrent use.
type SessionStore interface {
	// Create issues a new opaque token bound to u, valid for ttl.
	// Returns the token to place in the cookie.
	Create(ctx context.Context, u *User, ttl time.Duration) (string, error)
	// Lookup returns the User for a token, or (nil, false) if unknown/expired.
	Lookup(ctx context.Context, token string) (*User, bool)
	// Update persists changes to an existing session without extending its TTL.
	Update(ctx context.Context, token string, u *User) error
	// Revoke deletes the token (idempotent).
	Revoke(ctx context.Context, token string) error
	// ListActiveUsers returns a deduplicated map of ownershipID → displayName
	// for every active session. Used by the admin view to backfill
	// owner_display_name on tasks whose creators haven't logged in recently.
	ListActiveUsers(ctx context.Context) map[string]string
}

// newToken returns a 32-byte hex-encoded random string used as a session ID.
func newToken() (string, error) {
	b, err := newTokenBytes(32)
	if err != nil {
		return "", err
	}
	return hex.EncodeToString(b), nil
}

func newTokenBytes(size int) ([]byte, error) {
	b := make([]byte, size)
	if _, err := rand.Read(b); err != nil {
		return nil, err
	}
	return b, nil
}

// ─────────────────────────── in-memory ─────────────────────────────

type memEntry struct {
	user    *User
	expires time.Time
}

// MemorySessions is a mutex-guarded in-process SessionStore. Sessions
// are lost on restart; use RedisSessions for multi-instance deployments.
type MemorySessions struct {
	mu sync.RWMutex
	m  map[string]memEntry
}

// NewMemorySessions returns an empty in-memory session store and starts
// a background goroutine that evicts expired entries every minute. The
// goroutine stops when ctx is cancelled.
func NewMemorySessions(ctx context.Context) *MemorySessions {
	s := &MemorySessions{m: make(map[string]memEntry)}
	go func() {
		t := time.NewTicker(time.Minute)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
				s.evict()
			}
		}
	}()
	return s
}

// Create implements SessionStore.
func (s *MemorySessions) Create(_ context.Context, u *User, ttl time.Duration) (string, error) {
	tok, err := newToken()
	if err != nil {
		return "", err
	}
	s.mu.Lock()
	s.m[tok] = memEntry{user: u, expires: time.Now().Add(ttl)}
	s.mu.Unlock()
	return tok, nil
}

// Lookup implements SessionStore.
func (s *MemorySessions) Lookup(_ context.Context, token string) (*User, bool) {
	s.mu.RLock()
	e, ok := s.m[token]
	s.mu.RUnlock()
	if !ok || time.Now().After(e.expires) {
		return nil, false
	}
	return e.user, true
}

func (s *MemorySessions) Update(_ context.Context, token string, u *User) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	e, ok := s.m[token]
	if !ok || time.Now().After(e.expires) {
		return fmt.Errorf("session not found")
	}
	e.user = u
	s.m[token] = e
	return nil
}

// Revoke implements SessionStore.
func (s *MemorySessions) Revoke(_ context.Context, token string) error {
	s.mu.Lock()
	delete(s.m, token)
	s.mu.Unlock()
	return nil
}

func (s *MemorySessions) evict() {
	now := time.Now()
	s.mu.Lock()
	for k, v := range s.m {
		if now.After(v.expires) {
			delete(s.m, k)
		}
	}
	s.mu.Unlock()
}

// ListActiveUsers implements SessionStore.
func (s *MemorySessions) ListActiveUsers(_ context.Context) map[string]string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	now := time.Now()
	out := make(map[string]string)
	for _, e := range s.m {
		if now.After(e.expires) {
			continue
		}
		if u := e.user; u != nil && u.DisplayName != "" {
			key := u.OwnershipID()
			if key != "" {
				out[key] = u.DisplayName
			}
			// Also store by plain username for legacy owner matching.
			if u.Username != "" && u.Username != key {
				out[u.Username] = u.DisplayName
			}
		}
	}
	return out
}

// ─────────────────────────── redis ─────────────────────────────────

// RedisSessions stores sessions in Redis with a per-key TTL. Suitable
// for multi-instance control planes so any replica can validate a
// cookie issued by any other.
type RedisSessions struct {
	rdb *redis.Client
}

type persistedUser struct {
	User            *User  `json:"user"`
	Subject         string `json:"subject,omitempty"`
	Email           string `json:"email,omitempty"`
	IAMAccessToken  string `json:"iam_access_token,omitempty"`
	IAMRefreshToken string `json:"iam_refresh_token,omitempty"`
	IAMIDToken      string `json:"iam_id_token,omitempty"`
	IAMTokenExpiry  int64  `json:"iam_token_expiry,omitempty"`
	IAMLoginFlow    string `json:"iam_login_flow,omitempty"`
}

func marshalUser(u *User) ([]byte, error) {
	expiry := int64(0)
	if !u.IAMTokenExpiry.IsZero() {
		expiry = u.IAMTokenExpiry.Unix()
	}
	return json.Marshal(persistedUser{
		User:            u,
		Subject:         u.Subject,
		Email:           u.Email,
		IAMAccessToken:  u.IAMAccessToken,
		IAMRefreshToken: u.IAMRefreshToken,
		IAMIDToken:      u.IAMIDToken,
		IAMTokenExpiry:  expiry,
		IAMLoginFlow:    u.IAMLoginFlow,
	})
}

func unmarshalUser(data []byte) (*User, error) {
	var persisted persistedUser
	if err := json.Unmarshal(data, &persisted); err != nil {
		return nil, err
	}
	if persisted.User == nil {
		return nil, fmt.Errorf("session user is missing")
	}
	persisted.User.IAMAccessToken = persisted.IAMAccessToken
	persisted.User.Subject = persisted.Subject
	persisted.User.Email = persisted.Email
	persisted.User.IAMRefreshToken = persisted.IAMRefreshToken
	persisted.User.IAMIDToken = persisted.IAMIDToken
	persisted.User.IAMLoginFlow = persisted.IAMLoginFlow
	if persisted.IAMTokenExpiry > 0 {
		persisted.User.IAMTokenExpiry = time.Unix(persisted.IAMTokenExpiry, 0)
	}
	return persisted.User, nil
}

// NewRedisSessions wraps rdb as a SessionStore. Keys are prefixed
// "dm:session:<token>" with the serialized User as the value and a
// Redis EXPIRE matching the requested TTL.
func NewRedisSessions(rdb *redis.Client) *RedisSessions { return &RedisSessions{rdb: rdb} }

func sessionKey(token string) string { return "dm:session:" + token }

// Create implements SessionStore.
func (r *RedisSessions) Create(ctx context.Context, u *User, ttl time.Duration) (string, error) {
	tok, err := newToken()
	if err != nil {
		return "", err
	}
	data, err := marshalUser(u)
	if err != nil {
		return "", err
	}
	if err := r.rdb.Set(ctx, sessionKey(tok), data, ttl).Err(); err != nil {
		return "", fmt.Errorf("redis SET session: %w", err)
	}
	return tok, nil
}

// Lookup implements SessionStore.
func (r *RedisSessions) Lookup(ctx context.Context, token string) (*User, bool) {
	if token == "" {
		return nil, false
	}
	data, err := r.rdb.Get(ctx, sessionKey(token)).Bytes()
	if err != nil {
		return nil, false
	}
	u, err := unmarshalUser(data)
	if err != nil {
		return nil, false
	}
	return u, true
}

func (r *RedisSessions) Update(ctx context.Context, token string, u *User) error {
	data, err := marshalUser(u)
	if err != nil {
		return err
	}
	return r.rdb.SetArgs(ctx, sessionKey(token), data, redis.SetArgs{KeepTTL: true}).Err()
}

// Revoke implements SessionStore.
func (r *RedisSessions) Revoke(ctx context.Context, token string) error {
	return r.rdb.Del(ctx, sessionKey(token)).Err()
}

// ListActiveUsers implements SessionStore by scanning all session keys
// in Redis and extracting the user info from each.
func (r *RedisSessions) ListActiveUsers(ctx context.Context) map[string]string {
	out := make(map[string]string)
	var cursor uint64
	pattern := sessionKey("*")
	for {
		keys, next, err := r.rdb.Scan(ctx, cursor, pattern, 200).Result()
		if err != nil {
			break
		}
		for _, key := range keys {
			data, err := r.rdb.Get(ctx, key).Bytes()
			if err != nil {
				continue
			}
			u, err := unmarshalUser(data)
			if err != nil || u == nil || u.DisplayName == "" {
				continue
			}
			ownershipID := u.OwnershipID()
			if ownershipID != "" {
				out[ownershipID] = u.DisplayName
			}
			if u.Username != "" && u.Username != ownershipID {
				out[u.Username] = u.DisplayName
			}
		}
		cursor = next
		if cursor == 0 {
			break
		}
	}
	return out
}
