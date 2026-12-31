// Package auth handles IAM authentication and authorization, session storage,
// and request-scoped user context.
package auth

import (
	"context"
	"time"
)

// User is the authenticated principal attached to each request via
// the session cookie. It contains only what the API surface needs to
// enforce visibility rules.
type User struct {
	// Provider identifies the authenticator that issued this identity.
	Provider string `json:"provider"`
	// Subject is the stable IAM identifier (OIDC sub or PAT user ID).
	Subject string `json:"-"`
	// Username is the IAM login name and the legacy Task.Owner fallback.
	Username string `json:"username"`
	// DisplayName is the IAM display name (falls back to Username if empty).
	DisplayName string `json:"display_name,omitempty"`
	// IsAdmin is derived from the IAM dataflux:Admin authorization decision.
	IsAdmin bool `json:"is_admin"`
	// Email is the IAM profile email, used as the Feishu receive_id for task
	// notifications. /me exposes it as the top-level "email" via ContactEmail.
	Email string `json:"-"`

	// IAM tokens are persisted server-side in the session store and must never
	// be serialized into HTTP responses.
	IAMAccessToken  string    `json:"-"`
	IAMRefreshToken string    `json:"-"`
	IAMIDToken      string    `json:"-"`
	IAMTokenExpiry  time.Time `json:"-"`
	IAMLoginFlow    string    `json:"-"`
}

// ContactEmail returns the address used to reach the user. Sessions created
// before Email was captured fall back to an email-shaped login name.
func (u *User) ContactEmail() string {
	if u == nil {
		return ""
	}
	return profileEmail(u.Email, u.Username)
}

// OwnershipID returns the stable task owner key used by IAM identities.
func (u *User) OwnershipID() string {
	if u != nil && u.Provider == "iam" && u.Subject != "" {
		return "iam:" + u.Subject
	}
	if u == nil {
		return ""
	}
	return u.Username
}

// Owns accepts both the stable owner key and the legacy username form so the
// IAM rollout does not hide tasks created before the migration.
// OwnerKeys is every owner value that belongs to this user: the ownership id
// (iam:<subject>, or the username when no IAM identity is attached) and the raw
// username, which older rows still carry. SQL filters pass this list to
// owner = ANY(...), and Owns checks membership, so both paths agree by
// construction -- changing the ownership rule in one place used to mean finding
// the other.
//
// Empty values are dropped (an empty string would match rows with no owner at all,
// which is exactly the legacy rows an ordinary user must not see) and duplicates
// are dropped too: a non-IAM user's ownership id IS the username.
func (u *User) OwnerKeys() []string {
	if u == nil {
		return nil
	}
	keys := make([]string, 0, 2)
	seen := make(map[string]bool, 2)
	for _, owner := range []string{u.OwnershipID(), u.Username} {
		if owner == "" || seen[owner] {
			continue
		}
		seen[owner] = true
		keys = append(keys, owner)
	}
	return keys
}

// Owns reports whether the owner value names this user.
func (u *User) Owns(owner string) bool {
	if u == nil || owner == "" {
		return false
	}
	for _, key := range u.OwnerKeys() {
		if key == owner {
			return true
		}
	}
	return false
}

type ctxKey struct{}

// WithUser returns a child context carrying the authenticated User.
func WithUser(ctx context.Context, u *User) context.Context {
	return context.WithValue(ctx, ctxKey{}, u)
}

// FromContext returns the User attached to ctx, or (nil, false) if the
// request was not authenticated. Handlers running behind Middleware
// can rely on the *User being non-nil.
func FromContext(ctx context.Context) (*User, bool) {
	u, ok := ctx.Value(ctxKey{}).(*User)
	return u, ok && u != nil
}
