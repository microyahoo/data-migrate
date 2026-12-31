package config

import (
	"os"
	"path/filepath"
	"reflect"
	"testing"
)

// TestRemoteDefaultsBuiltinFallback pins the behaviour an existing deployment
// relies on: with no [remote_defaults.*] section the compiled-in values apply,
// so upgrading the binary alone changes nothing.
func TestRemoteDefaultsBuiltinFallback(t *testing.T) {
	var cfg RemoteDefaultsConfig
	if got := cfg.ForType("s3"); !reflect.DeepEqual(got, map[string]string{
		"env_auth": "false", "no_check_bucket": "true", "disable_checksum": "true",
		"chunk_size": "64Mi",
	}) {
		t.Fatalf("s3 defaults = %#v, want the built-in quadruple", got)
	}
	sftp := cfg.ForType("sftp")
	for key, want := range map[string]string{
		"disable_hashcheck": "true", "idle_timeout": "0",
		"connections": "90", "set_modtime": "false",
	} {
		if sftp[key] != want {
			t.Errorf("sftp default %s = %q, want %q", key, sftp[key], want)
		}
	}
}

// TestLoadNormalizesRemoteDefaults pins the contract that Load returns a
// normalized [remote_defaults.*]: a valid rclone spelling is rewritten to its
// canonical form, and an invalid value fails at load time instead of surfacing
// later on the first remote save.
func TestLoadNormalizesRemoteDefaults(t *testing.T) {
	write := func(content string) string {
		t.Helper()
		path := filepath.Join(t.TempDir(), "config.toml")
		if err := os.WriteFile(path, []byte(content), 0600); err != nil {
			t.Fatal(err)
		}
		return path
	}

	cfg, err := Load(write("[remote_defaults.s3]\nchunk_size = \"32M\"\n"))
	if err != nil {
		t.Fatalf("Load rejected a valid chunk_size: %v", err)
	}
	if got := cfg.RemoteDefaults.ForType("s3")["chunk_size"]; got != "32Mi" {
		t.Fatalf("Load did not normalize chunk_size: got %q, want 32Mi", got)
	}

	if _, err := Load(write("[remote_defaults.s3]\nchunk_size = \"4Mi\"\n")); err == nil {
		t.Fatal("Load accepted an invalid chunk_size")
	}
}

// TestRemoteDefaultsConfigOverrides checks that the file wins over the built-ins
// per key, that unrelated built-ins survive, and that an empty value removes a
// default rather than sending an empty rclone setting.
func TestRemoteDefaultsConfigOverrides(t *testing.T) {
	cfg := RemoteDefaultsConfig{
		S3:   map[string]string{"no_check_bucket": "false", "chunk_size": "32M"},
		SFTP: map[string]string{"disable_hashcheck": ""},
	}
	normalized, err := cfg.Normalize()
	if err != nil {
		t.Fatal(err)
	}
	cfg = normalized
	s3 := cfg.ForType("s3")
	if s3["no_check_bucket"] != "false" {
		t.Errorf("override lost: %#v", s3)
	}
	if s3["env_auth"] != "false" {
		t.Errorf("untouched built-in dropped: %#v", s3)
	}
	// "32M" and "32Mi" are the same binary size; Normalize canonicalizes the
	// spelling so candidates and per-remote comparisons see one form.
	if s3["chunk_size"] != "32Mi" {
		t.Errorf("chunk_size override not merged/canonicalized: %#v", s3)
	}
	// An empty value removes the candidate entirely.
	for _, candidate := range cfg.Candidates("sftp") {
		if candidate.Key == "disable_hashcheck" {
			t.Fatalf("an empty value must not be offered as a candidate: %#v", candidate)
		}
	}
}

// TestRemoteDefaultsCandidatesHideSecrets makes sure a credential can never be
// offered as a switch the console would render in plain text. Validation rejects
// such a key outright, so the filter is a second line of defence for a config that
// was never validated (a test fixture, or a caller using the struct directly).
func TestRemoteDefaultsCandidatesHideSecrets(t *testing.T) {
	cfg := RemoteDefaultsConfig{S3: map[string]string{"secret_access_key": "leak"}}
	for _, candidate := range cfg.Candidates("s3") {
		if candidate.Key == "secret_access_key" {
			t.Fatal("a secret must not be offered as a candidate")
		}
	}
}

// TestRemoteDefaultsRejectSecretKeys stops a credential from becoming a default.
// DefaultsForApply copies a default into every new remote and rcParams forwards
// params to every Worker, so one line in the config would distribute one secret
// to every remote on every Worker. Failing at startup is the only outcome that
// does not leave the operator guessing whether it took effect.
func TestRemoteDefaultsRejectSecretKeys(t *testing.T) {
	for _, tc := range []struct {
		name string
		cfg  RemoteDefaultsConfig
	}{
		{"s3 secret", RemoteDefaultsConfig{S3: map[string]string{"secret_access_key": "x"}}},
		{"sftp pass", RemoteDefaultsConfig{SFTP: map[string]string{"pass": "x"}}},
		{"sftp key_pem", RemoteDefaultsConfig{SFTP: map[string]string{"key_pem": "x"}}},
	} {
		if err := tc.cfg.Validate(); err == nil {
			t.Errorf("%s: a credential must be rejected", tc.name)
		}
	}
}

// TestRemoteDefaultsForTypeIsNeverNil pins the documented contract, so a caller
// comparing against nil does not silently change meaning.
func TestRemoteDefaultsForTypeIsNeverNil(t *testing.T) {
	var cfg RemoteDefaultsConfig
	for _, backendType := range []string{"s3", "sftp", "local", ""} {
		if got := cfg.ForType(backendType); got == nil {
			t.Errorf("ForType(%q) returned nil; the contract is an empty map", backendType)
		}
	}
}

// TestRemoteDefaultsValidate rejects keys that no Worker would accept, so a typo
// fails at startup instead of breaking every remote's config push later.
func TestRemoteDefaultsValidate(t *testing.T) {
	if err := (RemoteDefaultsConfig{S3: map[string]string{"env_auth": "false"}}).Validate(); err != nil {
		t.Fatalf("valid key rejected: %v", err)
	}
	for _, valid := range []string{"5Mi", "64Mi", "200M", "5120Mi"} {
		if err := (RemoteDefaultsConfig{S3: map[string]string{"chunk_size": valid}}).Validate(); err != nil {
			t.Errorf("valid chunk_size %q rejected: %v", valid, err)
		}
	}
	for _, invalid := range []string{"0", "4Mi", "5121Mi", "64", "64Gi", "64.5Mi", "-1Mi", "abc", "64MiB extra"} {
		if err := (RemoteDefaultsConfig{S3: map[string]string{"chunk_size": invalid}}).Validate(); err == nil {
			t.Errorf("invalid chunk_size %q must be rejected at startup", invalid)
		}
	}
	// Empty string is the documented way to remove an s3 default and must stay
	// accepted; it drops the candidate instead of being validated as a size.
	if err := (RemoteDefaultsConfig{S3: map[string]string{"chunk_size": ""}}).Validate(); err != nil {
		t.Errorf("empty chunk_size (remove default) rejected: %v", err)
	}
	if err := (RemoteDefaultsConfig{S3: map[string]string{"not_a_param": "1"}}).Validate(); err == nil {
		t.Fatal("unknown s3 key must be rejected")
	}
	if err := (RemoteDefaultsConfig{SFTP: map[string]string{"env_auth": "false"}}).Validate(); err == nil {
		t.Fatal("an s3 key configured under sftp must be rejected")
	}
}

// TestS3ChunkSizeIsBuiltIn pins chunk_size as an on-by-default, editable S3
// candidate: default 64Mi, canonical spelling in the candidate list, and
// removable either by declining it per remote or by emptying the config value.
func TestS3ChunkSizeIsBuiltIn(t *testing.T) {
	var cfg RemoteDefaultsConfig
	if got := cfg.ForType("s3")["chunk_size"]; got != "64Mi" {
		t.Fatalf("chunk_size = %q, want built-in 64Mi", got)
	}
	var offered bool
	for _, candidate := range cfg.Candidates("s3") {
		if candidate.Key == "chunk_size" {
			offered = true
			if candidate.Value != "64Mi" {
				t.Errorf("candidate value = %q", candidate.Value)
			}
			if candidate.Label == "" || candidate.Label == candidate.Key {
				t.Errorf("candidate has no Chinese label: %#v", candidate)
			}
			if candidate.Description == "" {
				t.Errorf("candidate has no description: %#v", candidate)
			}
		}
	}
	if !offered {
		t.Fatal("chunk_size must be offered as a candidate so it can be tuned or turned off")
	}
	if got := cfg.DefaultsForApply("s3", map[string]bool{"chunk_size": true}); got["chunk_size"] != "" {
		t.Fatalf("declining chunk_size did not remove it: %#v", got)
	}
	dropped := RemoteDefaultsConfig{S3: map[string]string{"chunk_size": ""}}
	for _, candidate := range dropped.Candidates("s3") {
		if candidate.Key == "chunk_size" {
			t.Fatal("an empty config value must drop the chunk_size candidate")
		}
	}
	if _, ok := dropped.ForType("s3")["chunk_size"]; ok {
		t.Fatalf("ForType kept an empty chunk_size: %#v", dropped.ForType("s3"))
	}
}

// TestRemoteDefaultsDefaultsForApply honours the per-key opt-out.
func TestRemoteDefaultsDefaultsForApply(t *testing.T) {
	var cfg RemoteDefaultsConfig
	got := cfg.DefaultsForApply("sftp", map[string]bool{"disable_hashcheck": true})
	if _, ok := got["disable_hashcheck"]; ok {
		t.Fatalf("declined key was applied: %#v", got)
	}
	if got["connections"] != "90" {
		t.Fatalf("accepted key missing: %#v", got)
	}
}

// TestS3DisableChecksumIsBuiltIn pins --s3-disable-checksum as a built-in s3
// default. rclone hashes the whole file before it sends the first byte unless
// this is set, so without it a large upload looks stalled for minutes. It must
// also stay declinable, which is why it goes through the candidate list rather
// than being forced in the push path.
func TestS3DisableChecksumIsBuiltIn(t *testing.T) {
	var cfg RemoteDefaultsConfig
	if got := cfg.ForType("s3")["disable_checksum"]; got != "true" {
		t.Fatalf("disable_checksum = %q, want the built-in default", got)
	}
	var offered bool
	for _, candidate := range cfg.Candidates("s3") {
		if candidate.Key == "disable_checksum" {
			offered = true
			if candidate.Value != "true" {
				t.Errorf("candidate value = %q", candidate.Value)
			}
			if candidate.Label == "" || candidate.Label == candidate.Key {
				t.Errorf("candidate has no Chinese label: %#v", candidate)
			}
		}
	}
	if !offered {
		t.Fatal("disable_checksum must be offered as a candidate so it can be turned off")
	}
	// Declining it removes it, and an empty value in the config drops it.
	if got := cfg.DefaultsForApply("s3", map[string]bool{"disable_checksum": true}); got["disable_checksum"] != "" {
		t.Fatalf("declining did not remove it: %#v", got)
	}
	dropped := RemoteDefaultsConfig{S3: map[string]string{"disable_checksum": ""}}
	for _, candidate := range dropped.Candidates("s3") {
		if candidate.Key == "disable_checksum" {
			t.Fatal("an empty config value must drop the candidate")
		}
	}
}

// TestEmptyValueIsDroppedEverywhere keeps the three consumers in agreement. An
// empty value is the documented way to remove a default; if ForType passed it
// through, the push path would send an empty string for a boolean rclone option
// instead of omitting it — the opposite of "removed", and invisible until a
// Worker rejected or misread it.
func TestEmptyValueIsDroppedEverywhere(t *testing.T) {
	cfg := RemoteDefaultsConfig{S3: map[string]string{"no_check_bucket": ""}}
	if _, ok := cfg.ForType("s3")["no_check_bucket"]; ok {
		t.Fatalf("ForType kept an empty value: %#v", cfg.ForType("s3"))
	}
	if cfg.ForType("s3")["env_auth"] != "false" {
		t.Fatalf("ForType dropped an unrelated builtin: %#v", cfg.ForType("s3"))
	}
	for _, candidate := range cfg.Candidates("s3") {
		if candidate.Key == "no_check_bucket" {
			t.Fatal("Candidates offered an empty value")
		}
	}
	if _, ok := cfg.DefaultsForApply("s3", nil)["no_check_bucket"]; ok {
		t.Fatal("DefaultsForApply returned an empty value")
	}
}
