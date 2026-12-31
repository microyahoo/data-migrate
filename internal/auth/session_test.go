package auth

import (
	"encoding/json"
	"strings"
	"testing"
	"time"
)

func TestPersistedIAMSessionRoundTrip(t *testing.T) {
	want := &User{
		Provider:        "iam",
		Subject:         "user-123",
		Username:        "alice",
		IAMAccessToken:  "access-secret",
		IAMRefreshToken: "refresh-secret",
		IAMIDToken:      "id-secret",
		IAMTokenExpiry:  time.Unix(1234567890, 0),
		IAMLoginFlow:    "oauth",
	}
	data, err := marshalUser(want)
	if err != nil {
		t.Fatal(err)
	}
	got, err := unmarshalUser(data)
	if err != nil {
		t.Fatal(err)
	}
	if got.Subject != want.Subject || got.IAMAccessToken != want.IAMAccessToken || got.IAMLoginFlow != want.IAMLoginFlow || !got.IAMTokenExpiry.Equal(want.IAMTokenExpiry) {
		t.Fatalf("session round trip mismatch: %#v", got)
	}
	publicJSON, err := json.Marshal(got)
	if err != nil {
		t.Fatal(err)
	}
	for _, secret := range []string{want.Subject, want.IAMAccessToken, want.IAMRefreshToken, want.IAMIDToken} {
		if strings.Contains(string(publicJSON), secret) {
			t.Fatalf("public user JSON leaked %q: %s", secret, publicJSON)
		}
	}
}
