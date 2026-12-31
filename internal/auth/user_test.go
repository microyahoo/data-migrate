package auth

import "testing"

func TestIAMUserOwnership(t *testing.T) {
	user := &User{
		Provider: "iam",
		Subject:  "44841",
		Username: "hairui",
	}
	if got := user.OwnershipID(); got != "iam:44841" {
		t.Fatalf("OwnershipID() = %q", got)
	}
	if !user.Owns("iam:44841") || !user.Owns("hairui") || user.Owns("other") {
		t.Fatal("ownership compatibility check is incorrect")
	}
}

// Owns and OwnerKeys must agree: SQL filters use the list, Go handlers use Owns.
func TestOwnerKeysMatchesOwns(t *testing.T) {
	iam := &User{Provider: "iam", Subject: "abc", Username: "alice"}
	if got := iam.OwnerKeys(); len(got) != 2 || got[0] != "iam:abc" || got[1] != "alice" {
		t.Fatalf("OwnerKeys = %v", got)
	}
	for _, owner := range iam.OwnerKeys() {
		if !iam.Owns(owner) {
			t.Fatalf("Owns(%q) = false for a key in OwnerKeys", owner)
		}
	}
	if iam.Owns("") || iam.Owns("bob") {
		t.Fatal("Owns must reject empty and foreign owners")
	}

	legacy := &User{Username: "bob"}
	if got := legacy.OwnerKeys(); len(got) != 1 || got[0] != "bob" {
		t.Fatalf("legacy OwnerKeys = %v, want just the username", got)
	}
	var nilUser *User
	if nilUser.OwnerKeys() != nil || nilUser.Owns("x") {
		t.Fatal("nil user must expose nothing")
	}
}
