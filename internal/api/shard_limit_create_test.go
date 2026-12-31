package api

import (
	"strings"
	"testing"

	"github.com/microyahoo/dataflux/internal/auth"
	"github.com/microyahoo/dataflux/internal/config"
)

func testUser(admin bool) *auth.User { return &auth.User{Username: "u", IsAdmin: admin} }

// TestResolveCreateMaxShardsPerWorker pins the create-side resolution rules:
// zero means the default, over-limit is rejected with the account's ceiling in
// the message, and admins may go up to the hard ceiling.
func TestResolveCreateMaxShardsPerWorker(t *testing.T) {
	tests := []struct {
		name       string
		admin      bool
		configured int
		requested  int
		want       int
		wantErr    string
	}{
		{name: "omitted uses the default", requested: 0, want: 1},
		{name: "explicit zero also uses the default", requested: 0, want: 1},
		{name: "user at limit", requested: 2, want: 2},
		{name: "user below limit", requested: 1, want: 1},
		{
			name: "user over limit is rejected with the ceiling", requested: 5,
			wantErr: "exceeds the maximum of 2 for your account; use 1-2",
		},
		{name: "negative is rejected", requested: -1, wantErr: "must not be negative"},
		{
			name: "configured limit is honoured, not the constant", configured: 3,
			requested: 3, want: 3,
		},
		{
			name: "configured limit rejects above itself", configured: 3,
			requested: 4, wantErr: "exceeds the maximum of 3 for your account; use 1-3",
		},
		{name: "admin may exceed the console maximum", admin: true, requested: 9, want: 9},
		{name: "admin may set the hard ceiling", admin: true, requested: maxTaskShardsPerWorker, want: maxTaskShardsPerWorker},
		{
			name: "admin above the hard ceiling is rejected", admin: true,
			requested: maxTaskShardsPerWorker + 1,
			wantErr:   "exceeds the maximum of 100000 for your account",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			s := &Server{userMaxShardsPerWorker: tc.configured}
			got, err := s.resolveCreateMaxShardsPerWorker(testUser(tc.admin), tc.requested)
			if tc.wantErr != "" {
				if err == nil {
					t.Fatalf("expected an error containing %q", tc.wantErr)
				}
				if !strings.Contains(err.Error(), tc.wantErr) {
					t.Fatalf("error %q does not contain %q", err, tc.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if got != tc.want {
				t.Fatalf("resolved %d, want %d", got, tc.want)
			}
		})
	}
}

// TestResolveCreateMaxShardsPerWorkerFallback covers an unconfigured server.
func TestResolveCreateMaxShardsPerWorkerFallback(t *testing.T) {
	s := &Server{} // userMaxShardsPerWorker left at 0
	if got, err := s.resolveCreateMaxShardsPerWorker(testUser(false), defaultUserMaxShardsPerWorker); err != nil || got != defaultUserMaxShardsPerWorker {
		t.Fatalf("got (%d, %v), want (%d, nil)", got, err, defaultUserMaxShardsPerWorker)
	}
	if _, err := s.resolveCreateMaxShardsPerWorker(testUser(false), defaultUserMaxShardsPerWorker+1); err == nil {
		t.Fatal("expected the fallback ceiling to reject a larger value")
	}
}

// TestUserLimitMatchesConfigDefault guards the one duplicated value: api cannot
// import config for this constant without pulling the whole configuration surface
// in, so the mirror is checked instead of shared.
func TestUserLimitMatchesConfigDefault(t *testing.T) {
	if defaultUserMaxShardsPerWorker != config.DefaultMaxShardsPerWorkerUserLimit {
		t.Fatalf("api default %d != config default %d; keep them in step",
			defaultUserMaxShardsPerWorker, config.DefaultMaxShardsPerWorkerUserLimit)
	}
}
