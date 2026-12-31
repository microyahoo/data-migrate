package api

import (
	"net/http"
	"testing"

	"github.com/microyahoo/dataflux/internal/config"
	"github.com/microyahoo/dataflux/internal/model"
)

const s3ChunkSizeBaseParams = `"dm_region":"region-a","access_key_id":"a","secret_access_key":"b"`

// TestCreateS3RemoteAppliesDefaultChunkSize: chunk_size is on by default at 64Mi
// and is written into a new S3 remote's params like the other S3 defaults.
func TestCreateS3RemoteAppliesDefaultChunkSize(t *testing.T) {
	server, st := newRemoteDefaultsServer(t, config.RemoteDefaultsConfig{})
	body := `{"name":"s3-default-chunk","type":"s3","params":{` + s3ChunkSizeBaseParams + `}}`
	if rec := callRemoteHandler(t, server, http.MethodPost, "/api/remotes", body); rec.Code != http.StatusCreated {
		t.Fatalf("create status = %d body=%s", rec.Code, rec.Body.String())
	}
	remote, ok := st.GetRemoteByName("s3-default-chunk")
	if !ok {
		t.Fatal("remote not stored")
	}
	if remote.Params["chunk_size"] != "64Mi" {
		t.Fatalf("chunk_size = %q, want default 64Mi; params=%#v", remote.Params["chunk_size"], remote.Params)
	}
	if _, found := remote.Params[model.DefaultsDisabledParamKey]; found {
		t.Fatalf("accepted default must leave no declined record: %#v", remote.Params)
	}
}

// TestCreateS3RemoteKeepsCustomChunkSize: an explicit value is not overwritten
// by the default, and rclone-compatible M / MiB spellings are canonicalized.
func TestCreateS3RemoteKeepsCustomChunkSize(t *testing.T) {
	for _, tc := range []struct {
		name, sent, want string
	}{
		{"Mi", "200Mi", "200Mi"},
		{"M", "200M", "200Mi"},
		{"MiB", "200MiB", "200Mi"},
		{"lowercase", "128mi", "128Mi"},
		{"min", "5Mi", "5Mi"},
		{"max", "5120Mi", "5120Mi"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server, st := newRemoteDefaultsServer(t, config.RemoteDefaultsConfig{})
			body := `{"name":"s3-custom-chunk","type":"s3","params":{` + s3ChunkSizeBaseParams +
				`,"chunk_size":"` + tc.sent + `"}}`
			if rec := callRemoteHandler(t, server, http.MethodPost, "/api/remotes", body); rec.Code != http.StatusCreated {
				t.Fatalf("create status = %d body=%s", rec.Code, rec.Body.String())
			}
			remote, _ := st.GetRemoteByName("s3-custom-chunk")
			if remote.Params["chunk_size"] != tc.want {
				t.Fatalf("chunk_size = %q, want %q", remote.Params["chunk_size"], tc.want)
			}
		})
	}
}

// TestCreateS3RemoteHonoursDeclinedChunkSize covers turning the default off:
// the value is not written and the refusal is recorded.
func TestCreateS3RemoteHonoursDeclinedChunkSize(t *testing.T) {
	server, st := newRemoteDefaultsServer(t, config.RemoteDefaultsConfig{})
	body := `{"name":"s3-no-chunk","type":"s3","defaults_disabled":["chunk_size"],
		"params":{` + s3ChunkSizeBaseParams + `}}`
	if rec := callRemoteHandler(t, server, http.MethodPost, "/api/remotes", body); rec.Code != http.StatusCreated {
		t.Fatalf("create status = %d body=%s", rec.Code, rec.Body.String())
	}
	remote, _ := st.GetRemoteByName("s3-no-chunk")
	if _, found := remote.Params["chunk_size"]; found {
		t.Fatalf("declined chunk_size must not be written: %#v", remote.Params)
	}
	if !remote.DefaultsDisabled()["chunk_size"] {
		t.Fatalf("declined chunk_size was not recorded: %#v", remote.Params)
	}
	// The unrelated S3 defaults still apply.
	if remote.Params["env_auth"] != "false" || remote.Params["no_check_bucket"] != "true" {
		t.Fatalf("other S3 defaults lost: %#v", remote.Params)
	}
}

// TestS3ChunkSizeRejectsInvalidValues: every malformed or out-of-range value is
// a 400 on create and leaves nothing stored.
func TestS3ChunkSizeRejectsInvalidValues(t *testing.T) {
	for _, invalid := range []string{
		"0", "4Mi", "5121Mi", "-1Mi", "64Gi", "64Ki", "64.5Mi", "abc", "64", "",
		"64MiB extra", "999999999999999999999999Mi",
	} {
		t.Run(invalid, func(t *testing.T) {
			server, st := newRemoteDefaultsServer(t, config.RemoteDefaultsConfig{})
			body := `{"name":"s3-bad-chunk","type":"s3","params":{` + s3ChunkSizeBaseParams +
				`,"chunk_size":"` + invalid + `"}}`
			rec := callRemoteHandler(t, server, http.MethodPost, "/api/remotes", body)
			if rec.Code != http.StatusBadRequest {
				t.Fatalf("create with chunk_size=%q status = %d body=%s, want 400", invalid, rec.Code, rec.Body.String())
			}
			if _, ok := st.GetRemoteByName("s3-bad-chunk"); ok {
				t.Fatalf("invalid remote was stored for chunk_size=%q", invalid)
			}
		})
	}
}

// TestS3ChunkSizeUpdate: tuning the value on an existing remote persists the
// canonical form, refuses invalid values without changing what is stored, and
// supports turning the setting off and back on.
func TestS3ChunkSizeUpdate(t *testing.T) {
	server, st := newRemoteDefaultsServer(t, config.RemoteDefaultsConfig{})
	createBody := `{"name":"s3-tune-chunk","type":"s3","params":{` + s3ChunkSizeBaseParams + `}}`
	if rec := callRemoteHandler(t, server, http.MethodPost, "/api/remotes", createBody); rec.Code != http.StatusCreated {
		t.Fatalf("create status = %d body=%s", rec.Code, rec.Body.String())
	}
	remote, _ := st.GetRemoteByName("s3-tune-chunk")
	waitRemoteSyncDone(t, st, remote.ID)

	update := func(params, defaults string) int {
		body := `{"type":"s3","params":{` + s3ChunkSizeBaseParams + params + `}`
		if defaults != "" {
			body += `,"defaults_disabled":` + defaults
		}
		body += `}`
		rec := callRemoteHandler(t, server, http.MethodPut, "/api/remotes/"+remote.ID, body)
		if rec.Code == http.StatusOK {
			waitRemoteSyncDone(t, st, remote.ID)
		}
		return rec.Code
	}

	// Tune the value: 200M is stored canonically as 200Mi.
	if code := update(`,"chunk_size":"200M"`, `[]`); code != http.StatusOK {
		t.Fatalf("update chunk_size=200M status = %d", code)
	}
	after, _ := st.GetRemote(remote.ID)
	if after.Params["chunk_size"] != "200Mi" {
		t.Fatalf("updated chunk_size = %q, want 200Mi", after.Params["chunk_size"])
	}

	// An invalid value must be rejected and the stored value must survive.
	for _, invalid := range []string{"4Mi", "5121Mi", "abc", ""} {
		if code := update(`,"chunk_size":"`+invalid+`"`, `[]`); code != http.StatusBadRequest {
			t.Fatalf("update chunk_size=%q status = %d, want 400", invalid, code)
		}
	}
	unchanged, _ := st.GetRemote(remote.ID)
	if unchanged.Params["chunk_size"] != "200Mi" {
		t.Fatalf("a rejected update changed stored chunk_size to %q", unchanged.Params["chunk_size"])
	}

	// Turn it off: params loses the key and the refusal is recorded.
	if code := update(``, `["chunk_size"]`); code != http.StatusOK {
		t.Fatalf("update defaults_disabled=[chunk_size] status = %d", code)
	}
	off, _ := st.GetRemote(remote.ID)
	if _, found := off.Params["chunk_size"]; found {
		t.Fatalf("turned-off chunk_size still in params: %#v", off.Params)
	}
	if !off.DefaultsDisabled()["chunk_size"] {
		t.Fatalf("chunk_size refusal not recorded: %#v", off.Params)
	}

	// Declining chunk_size also removes a custom value (not just the offered
	// default): the numeric value is edited next to the switch, so turning the
	// switch off means "do not send this parameter".
	if code := update(`,"chunk_size":"300Mi"`, `[]`); code != http.StatusOK {
		t.Fatalf("re-enable with custom value status = %d", code)
	}
	if code := update(`,"chunk_size":"333Mi"`, `["chunk_size"]`); code != http.StatusOK {
		t.Fatalf("decline custom chunk_size status = %d", code)
	}
	declinedCustom, _ := st.GetRemote(remote.ID)
	if _, found := declinedCustom.Params["chunk_size"]; found {
		t.Fatalf("declining chunk_size kept the custom value: %#v", declinedCustom.Params)
	}
	if !declinedCustom.DefaultsDisabled()["chunk_size"] {
		t.Fatalf("chunk_size refusal not recorded: %#v", declinedCustom.Params)
	}

	// Turn it back on with an explicit value: the refusal is cleared.
	if code := update(`,"chunk_size":"300Mi"`, `[]`); code != http.StatusOK {
		t.Fatalf("re-enable chunk_size status = %d", code)
	}
	on, _ := st.GetRemote(remote.ID)
	if on.Params["chunk_size"] != "300Mi" {
		t.Fatalf("re-enabled chunk_size = %q, want 300Mi", on.Params["chunk_size"])
	}
	if on.DefaultsDisabled()["chunk_size"] {
		t.Fatalf("refusal record survived re-enable: %#v", on.Params)
	}
}

// TestS3ChunkSizePushFallback covers Worker-facing config: a legacy S3 remote
// without chunk_size receives the built-in 64Mi fallback, an explicit value
// overrides it, and a declined default is not pushed. The stored params of a
// legacy remote are not rewritten by the fallback.
func TestS3ChunkSizePushFallback(t *testing.T) {
	server, _ := newRemoteDefaultsServer(t, config.RemoteDefaultsConfig{})
	legacy := &model.Remote{Type: "s3", Params: map[string]string{"access_key_id": "a"}}
	params := server.remoteRCParams(legacy)
	if params["chunk_size"] != "64Mi" {
		t.Fatalf("legacy remote fallback chunk_size = %q, want 64Mi", params["chunk_size"])
	}
	if _, found := legacy.Params["chunk_size"]; found {
		t.Fatalf("fallback must not rewrite stored params: %#v", legacy.Params)
	}

	custom := &model.Remote{Type: "s3", Params: map[string]string{"access_key_id": "a", "chunk_size": "200Mi"}}
	if got := server.remoteRCParams(custom)["chunk_size"]; got != "200Mi" {
		t.Fatalf("explicit chunk_size overridden by fallback: %q", got)
	}

	declined := &model.Remote{Type: "s3", Params: map[string]string{"access_key_id": "a"}}
	declined.SetDefaultsDisabled([]string{"chunk_size"})
	if _, found := server.remoteRCParams(declined)["chunk_size"]; found {
		t.Fatal("declined chunk_size came back through the push fallback")
	}
}

// TestS3ChunkSizeFollowsServerConfig: changing [remote_defaults.s3].chunk_size
// changes what new remotes get (and the fallback), and the config spelling is
// canonicalized.
func TestS3ChunkSizeFollowsServerConfig(t *testing.T) {
	server, st := newRemoteDefaultsServer(t, config.RemoteDefaultsConfig{
		S3: map[string]string{"chunk_size": "128M"},
	})
	body := `{"name":"s3-config-chunk","type":"s3","params":{` + s3ChunkSizeBaseParams + `}}`
	if rec := callRemoteHandler(t, server, http.MethodPost, "/api/remotes", body); rec.Code != http.StatusCreated {
		t.Fatalf("create status = %d body=%s", rec.Code, rec.Body.String())
	}
	remote, _ := st.GetRemoteByName("s3-config-chunk")
	if remote.Params["chunk_size"] != "128Mi" {
		t.Fatalf("configured chunk_size not applied canonically: %q", remote.Params["chunk_size"])
	}
}
