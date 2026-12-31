package api

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/microyahoo/dataflux/internal/auth"
	"github.com/microyahoo/dataflux/internal/config"
	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/scheduler"
	"github.com/microyahoo/dataflux/internal/store"
	"github.com/microyahoo/dataflux/internal/util"
)

func newRemoteDefaultsServer(t *testing.T, defaults config.RemoteDefaultsConfig) (*Server, *store.Memory) {
	t.Helper()
	st := store.NewMemory()
	if err := st.CreateRegion(&model.Region{ID: "region-a", Code: "region-a", Name: "region-a"}); err != nil {
		t.Fatal(err)
	}
	server := NewServer(st, scheduler.New(st), nil, nil, nil)
	server.SetRemoteDefaults(defaults)
	return server, st
}

func callRemoteHandler(t *testing.T, s *Server, method, path, body string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	req = req.WithContext(auth.WithUser(req.Context(), &auth.User{Username: "admin", IsAdmin: true}))
	rec := httptest.NewRecorder()
	switch method {
	case http.MethodPost:
		s.handleCreateRemote(rec, req)
	case http.MethodPut:
		req.SetPathValue("id", path[strings.LastIndex(path, "/")+1:])
		s.handleUpdateRemote(rec, req)
	}
	return rec
}

// TestCreateRemoteAppliesSFTPDefaults covers a filesystem remote with SFTP
// enabled: the server must offer the sftp candidates (by effective rclone type,
// not remote.Type) and write the accepted ones into params.
func TestCreateRemoteAppliesSFTPDefaults(t *testing.T) {
	server, st := newRemoteDefaultsServer(t, config.RemoteDefaultsConfig{})
	body := `{"name":"sftp-a","type":"local","mount_points":["/data"],"params":{"dm_region":"region-a","sftp_enabled":"true","host":"h","user":"u"}}`
	if rec := callRemoteHandler(t, server, http.MethodPost, "/api/remotes", body); rec.Code != http.StatusCreated {
		t.Fatalf("create status = %d body=%s", rec.Code, rec.Body.String())
	}
	remote, ok := st.GetRemoteByName("sftp-a")
	if !ok {
		t.Fatal("remote not stored")
	}
	for key, want := range map[string]string{
		"disable_hashcheck": "true", "idle_timeout": "0",
		"connections": "90", "set_modtime": "false",
	} {
		if remote.Params[key] != want {
			t.Errorf("default %s = %q, want %q", key, remote.Params[key], want)
		}
	}
	// Accepted defaults leave no declined-key record behind.
	if _, found := remote.Params[model.DefaultsDisabledParamKey]; found {
		t.Errorf("params must stay clean when nothing was declined: %#v", remote.Params)
	}
}

// TestCreateRemoteHonoursDeclinedDefaults is the switch itself: a declined key is
// not written, and the refusal is recorded so the console can show it later.
func TestCreateRemoteHonoursDeclinedDefaults(t *testing.T) {
	server, st := newRemoteDefaultsServer(t, config.RemoteDefaultsConfig{})
	body := `{"name":"sftp-b","type":"local","mount_points":["/data"],"defaults_disabled":["disable_hashcheck"],
		"params":{"dm_region":"region-a","sftp_enabled":"true","host":"h","user":"u"}}`
	if rec := callRemoteHandler(t, server, http.MethodPost, "/api/remotes", body); rec.Code != http.StatusCreated {
		t.Fatalf("create status = %d body=%s", rec.Code, rec.Body.String())
	}
	remote, _ := st.GetRemoteByName("sftp-b")
	if _, found := remote.Params["disable_hashcheck"]; found {
		t.Error("a declined default must not be written into params")
	}
	if got := remote.DefaultsDisabled()["disable_hashcheck"]; !got {
		t.Errorf("declined key was not recorded: %#v", remote.Params[model.DefaultsDisabledParamKey])
	}
	// The other candidates still apply.
	if remote.Params["connections"] != "90" {
		t.Errorf("accepting one candidate must not disturb the others: %#v", remote.Params)
	}
}

// TestCreateRemoteRejectsUnknownDeclinedKey catches a typo that would otherwise
// record a refusal for a key nothing ever offered.
func TestCreateRemoteRejectsUnknownDeclinedKey(t *testing.T) {
	server, _ := newRemoteDefaultsServer(t, config.RemoteDefaultsConfig{})
	body := `{"name":"sftp-c","type":"local","mount_points":["/data"],"defaults_disabled":["nonsense_key"],
		"params":{"dm_region":"region-a","sftp_enabled":"true","host":"h","user":"u"}}`
	if rec := callRemoteHandler(t, server, http.MethodPost, "/api/remotes", body); rec.Code != http.StatusBadRequest {
		t.Fatalf("unknown declined key status = %d, want 400", rec.Code)
	}
}

// TestRemoteDefaultsConfigChangeDoesNotTouchExistingRemotes is the guarantee for
// existing deployments: creating a remote, then changing the server config, must
// leave the stored remote exactly as it was.
func TestRemoteDefaultsConfigChangeDoesNotTouchExistingRemotes(t *testing.T) {
	server, st := newRemoteDefaultsServer(t, config.RemoteDefaultsConfig{})
	body := `{"name":"sftp-d","type":"local","mount_points":["/data"],"params":{"dm_region":"region-a","sftp_enabled":"true","host":"h","user":"u"}}`
	if rec := callRemoteHandler(t, server, http.MethodPost, "/api/remotes", body); rec.Code != http.StatusCreated {
		t.Fatalf("create status = %d", rec.Code)
	}
	before, _ := st.GetRemoteByName("sftp-d")

	// The operator later raises the connection limit at the server level.
	server.SetRemoteDefaults(config.RemoteDefaultsConfig{SFTP: map[string]string{"connections": "200"}})

	after, _ := st.GetRemoteByName("sftp-d")
	if after.Params["connections"] != before.Params["connections"] {
		t.Fatalf("a config change rewrote an existing remote: %q -> %q",
			before.Params["connections"], after.Params["connections"])
	}
}

// TestUpdateRemoteTogglesDefaults covers the manual path for existing remotes:
// update never re-applies defaults, but it can turn one off and back on.
func TestUpdateRemoteTogglesDefaults(t *testing.T) {
	server, st := newRemoteDefaultsServer(t, config.RemoteDefaultsConfig{})
	createBody := `{"name":"sftp-e","type":"local","mount_points":["/data"],"params":{"dm_region":"region-a","sftp_enabled":"true","host":"h","user":"u"}}`
	if rec := callRemoteHandler(t, server, http.MethodPost, "/api/remotes", createBody); rec.Code != http.StatusCreated {
		t.Fatalf("create status = %d", rec.Code)
	}
	remote, _ := st.GetRemoteByName("sftp-e")
	waitRemoteSyncDone(t, st, remote.ID)

	// Turn it off: params replaces the map, declined list records the decision.
	offBody := `{"type":"local","mount_points":["/data"],"defaults_disabled":["disable_hashcheck"],
		"params":{"dm_region":"region-a","sftp_enabled":"true","host":"h","user":"u"}}`
	if rec := callRemoteHandler(t, server, http.MethodPut, "/api/remotes/"+remote.ID, offBody); rec.Code != http.StatusOK {
		t.Fatalf("update off status = %d body=%s", rec.Code, rec.Body.String())
	}
	updated, _ := st.GetRemote(remote.ID)
	if updated.Params["disable_hashcheck"] != "" {
		t.Errorf("turned-off default still present: %#v", updated.Params)
	}
	if !updated.DefaultsDisabled()["disable_hashcheck"] {
		t.Error("refusal was not recorded")
	}

	// Turn it back on: clearing the list drops the record.
	waitRemoteSyncDone(t, st, remote.ID)
	onBody := `{"type":"local","mount_points":["/data"],"defaults_disabled":[],
		"params":{"dm_region":"region-a","sftp_enabled":"true","host":"h","user":"u","disable_hashcheck":"true"}}`
	if rec := callRemoteHandler(t, server, http.MethodPut, "/api/remotes/"+remote.ID, onBody); rec.Code != http.StatusOK {
		t.Fatalf("update on status = %d body=%s", rec.Code, rec.Body.String())
	}
	restored, _ := st.GetRemote(remote.ID)
	if restored.Params["disable_hashcheck"] != "true" {
		t.Errorf("re-enabled default missing: %#v", restored.Params)
	}
	if len(restored.DefaultsDisabled()) != 0 {
		t.Errorf("refusal record not cleared: %#v", restored.Params[model.DefaultsDisabledParamKey])
	}
}

// TestDeclinedS3DefaultSurvivesThePushBackstop covers the one place where a
// declined default could come back from the dead: the push path still applies s3
// defaults for remotes that predate this feature. Without the exclusion, an
// operator could turn no_check_bucket off and watch it come back on the next
// push, with no way to make the switch stick.
func TestDeclinedS3DefaultSurvivesThePushBackstop(t *testing.T) {
	server, _ := newRemoteDefaultsServer(t, config.RemoteDefaultsConfig{})

	declined := &model.Remote{Type: "s3", Params: map[string]string{"access_key_id": "a"}}
	declined.SetDefaultsDisabled([]string{"no_check_bucket"})
	params := server.remoteRCParams(declined)
	if _, found := params["no_check_bucket"]; found {
		t.Fatalf("declined default returned via the push fallback: %#v", params)
	}
	if params["env_auth"] != "false" {
		t.Fatalf("accepting one candidate must not drop the others: %#v", params)
	}

	// A remote created before the feature has no record, so it keeps the fallback
	// that its uploads depend on.
	legacy := &model.Remote{Type: "s3", Params: map[string]string{"access_key_id": "a"}}
	legacyParams := server.remoteRCParams(legacy)
	if legacyParams["no_check_bucket"] != "true" || legacyParams["env_auth"] != "false" {
		t.Fatalf("an existing remote lost its upload backstop: %#v", legacyParams)
	}
}

// TestRemoteDefaultsFollowServerConfig checks that changing the s3 defaults in the
// server config changes what a *new* remote gets, through the same path.
func TestRemoteDefaultsFollowServerConfig(t *testing.T) {
	server, st := newRemoteDefaultsServer(t, config.RemoteDefaultsConfig{
		S3: map[string]string{"no_check_bucket": "false"},
	})
	body := `{"name":"s3-tuned","type":"s3","params":{"dm_region":"region-a","access_key_id":"a","secret_access_key":"b"}}`
	if rec := callRemoteHandler(t, server, http.MethodPost, "/api/remotes", body); rec.Code != http.StatusCreated {
		t.Fatalf("create status = %d body=%s", rec.Code, rec.Body.String())
	}
	remote, _ := st.GetRemoteByName("s3-tuned")
	if remote.Params["no_check_bucket"] != "false" {
		t.Fatalf("configured value not applied: %#v", remote.Params)
	}
	if remote.Params["env_auth"] != "false" {
		t.Fatalf("built-in default lost: %#v", remote.Params)
	}
}

// TestUpdateSurvivesBackendTypeChange is the regression guard for a remote that
// could never be saved again. A filesystem remote with SFTP on is pushed as an
// sftp backend; turning SFTP off moves it to "local", where none of the sftp
// candidates exist. Validating the *stored* declined list against the new type
// rejected every subsequent save — including the one that would turn SFTP back
// on — so the remote was stuck for good.
func TestUpdateSurvivesBackendTypeChange(t *testing.T) {
	server, st := newRemoteDefaultsServer(t, config.RemoteDefaultsConfig{})
	createBody := `{"name":"switchy","type":"local","mount_points":["/data"],
		"defaults_disabled":["connections"],
		"params":{"dm_region":"region-a","sftp_enabled":"true","host":"h","user":"u"}}`
	if rec := callRemoteHandler(t, server, http.MethodPost, "/api/remotes", createBody); rec.Code != http.StatusCreated {
		t.Fatalf("create status = %d body=%s", rec.Code, rec.Body.String())
	}
	remote, _ := st.GetRemoteByName("switchy")
	waitRemoteSyncDone(t, st, remote.ID)

	// Turn SFTP off, carrying the recorded refusal forward in params.
	offBody := `{"type":"local","mount_points":["/data"],
		"params":{"dm_region":"region-a","sftp_enabled":"false","host":"h","user":"u","dm_defaults_disabled":"connections"}}`
	if rec := callRemoteHandler(t, server, http.MethodPut, "/api/remotes/"+remote.ID, offBody); rec.Code != http.StatusOK {
		t.Fatalf("turning SFTP off must succeed, got %d body=%s", rec.Code, rec.Body.String())
	}
	after, _ := st.GetRemote(remote.ID)
	// The stale key is dropped: "local" offers nothing, so keeping it would
	// describe a switch the console can never render.
	if got := after.Params[model.DefaultsDisabledParamKey]; got != "" {
		t.Fatalf("stale declined key survived a type change: %q", got)
	}

	// And the remote is editable again — this is the part that used to be fatal.
	waitRemoteSyncDone(t, st, remote.ID)
	onBody := `{"type":"local","mount_points":["/data"],
		"params":{"dm_region":"region-a","sftp_enabled":"true","host":"h","user":"u"}}`
	if rec := callRemoteHandler(t, server, http.MethodPut, "/api/remotes/"+remote.ID, onBody); rec.Code != http.StatusOK {
		t.Fatalf("re-enabling SFTP must succeed, got %d body=%s", rec.Code, rec.Body.String())
	}
}

// TestUpdateSurvivesServerRemovingADefault covers the operational variant: an
// operator deletes a key from [remote_defaults.*], and every remote that had
// declined it must still be savable.
func TestUpdateSurvivesServerRemovingADefault(t *testing.T) {
	server, st := newRemoteDefaultsServer(t, config.RemoteDefaultsConfig{})
	createBody := `{"name":"shrinking","type":"local","mount_points":["/data"],
		"defaults_disabled":["connections"],
		"params":{"dm_region":"region-a","sftp_enabled":"true","host":"h","user":"u"}}`
	if rec := callRemoteHandler(t, server, http.MethodPost, "/api/remotes", createBody); rec.Code != http.StatusCreated {
		t.Fatalf("create status = %d", rec.Code)
	}
	remote, _ := st.GetRemoteByName("shrinking")
	waitRemoteSyncDone(t, st, remote.ID)

	// Emptying a value drops that candidate from every list.
	server.SetRemoteDefaults(config.RemoteDefaultsConfig{SFTP: map[string]string{"connections": ""}})

	if rec := callRemoteHandler(t, server, http.MethodPut, "/api/remotes/"+remote.ID, `{"type":"local"}`); rec.Code != http.StatusOK {
		t.Fatalf("a removed server default must not lock the remote, got %d body=%s", rec.Code, rec.Body.String())
	}
}

// TestUpdateRejectsUnknownSubmittedKey keeps the typo guard: a key submitted in
// this request still has to name something the server offers. Only stored keys
// are exempt, because they are a historical record, not a new claim.
func TestUpdateRejectsUnknownSubmittedKey(t *testing.T) {
	server, st := newRemoteDefaultsServer(t, config.RemoteDefaultsConfig{})
	body := `{"name":"typo","type":"s3","params":{"dm_region":"region-a","access_key_id":"a","secret_access_key":"b"}}`
	if rec := callRemoteHandler(t, server, http.MethodPost, "/api/remotes", body); rec.Code != http.StatusCreated {
		t.Fatalf("create status = %d", rec.Code)
	}
	remote, _ := st.GetRemoteByName("typo")
	waitRemoteSyncDone(t, st, remote.ID)

	bad := `{"type":"s3","defaults_disabled":["not_a_real_key"],
		"params":{"dm_region":"region-a","access_key_id":"a","secret_access_key":"b"}}`
	if rec := callRemoteHandler(t, server, http.MethodPut, "/api/remotes/"+remote.ID, bad); rec.Code != http.StatusBadRequest {
		t.Fatalf("unknown submitted key status = %d, want 400", rec.Code)
	}
}

// TestDecliningAnSFTPDefaultStopsSendingIt is the sftp counterpart of the s3
// backstop test. sftp has no push fallback, so params is the only thing that
// decides what reaches rclone: if the value stays there, a switch the operator
// turned off keeps taking effect. The contradictory state (recorded refusal plus
// a live value) is reachable through the API even though the console deletes the
// key itself, which is why the handler reconciles the two.
func TestDecliningAnSFTPDefaultStopsSendingIt(t *testing.T) {
	server, st := newRemoteDefaultsServer(t, config.RemoteDefaultsConfig{})
	createBody := `{"name":"sftp-off","type":"local","mount_points":["/data"],
		"params":{"dm_region":"region-a","sftp_enabled":"true","host":"h","user":"u"}}`
	if rec := callRemoteHandler(t, server, http.MethodPost, "/api/remotes", createBody); rec.Code != http.StatusCreated {
		t.Fatalf("create status = %d body=%s", rec.Code, rec.Body.String())
	}
	remote, _ := st.GetRemoteByName("sftp-off")
	if remote.Params["connections"] != "90" {
		t.Fatalf("precondition: the default should have been applied, got %q", remote.Params["connections"])
	}
	waitRemoteSyncDone(t, st, remote.ID)

	// Decline it and resubmit the value in the same request: params wins unless
	// the handler removes it.
	updateBody := `{"type":"local","mount_points":["/data"],"defaults_disabled":["connections"],
		"params":{"dm_region":"region-a","sftp_enabled":"true","host":"h","user":"u",
			"connections":"90","disable_hashcheck":"true","idle_timeout":"0","set_modtime":"false"}}`
	if rec := callRemoteHandler(t, server, http.MethodPut, "/api/remotes/"+remote.ID, updateBody); rec.Code != http.StatusOK {
		t.Fatalf("update status = %d body=%s", rec.Code, rec.Body.String())
	}
	after, _ := st.GetRemote(remote.ID)
	if _, ok := after.Params["connections"]; ok {
		t.Fatalf("a declined default stayed in params: %#v", after.Params)
	}
	if got, ok := server.remoteRCParams(after)["connections"]; ok {
		t.Fatalf("a declined default was still pushed to Workers: %q", got)
	}
	// Declining one key must not disturb the others. params is a whole-map
	// replacement, so this request resubmits them alongside the refusal.
	if after.Params["disable_hashcheck"] != "true" || after.Params["idle_timeout"] != "0" {
		t.Fatalf("declining one candidate disturbed the others: %#v", after.Params)
	}
}

// TestDecliningKeepsAHandEditedValue makes sure the reconciliation only removes
// the offered default. An operator who accepted a default and then typed a
// different value should not lose that edit by flipping the switch off; the record
// still explains the decision and the value stays visible.
func TestDecliningKeepsAHandEditedValue(t *testing.T) {
	server, st := newRemoteDefaultsServer(t, config.RemoteDefaultsConfig{})
	createBody := `{"name":"edited","type":"local","mount_points":["/data"],
		"params":{"dm_region":"region-a","sftp_enabled":"true","host":"h","user":"u","connections":"200"}}`
	if rec := callRemoteHandler(t, server, http.MethodPost, "/api/remotes", createBody); rec.Code != http.StatusCreated {
		t.Fatalf("create status = %d body=%s", rec.Code, rec.Body.String())
	}
	remote, _ := st.GetRemoteByName("edited")
	waitRemoteSyncDone(t, st, remote.ID)

	updateBody := `{"type":"local","mount_points":["/data"],"defaults_disabled":["connections"],
		"params":{"dm_region":"region-a","sftp_enabled":"true","host":"h","user":"u","connections":"200"}}`
	if rec := callRemoteHandler(t, server, http.MethodPut, "/api/remotes/"+remote.ID, updateBody); rec.Code != http.StatusOK {
		t.Fatalf("update status = %d", rec.Code)
	}
	after, _ := st.GetRemote(remote.ID)
	if after.Params["connections"] != "200" {
		t.Fatalf("a hand-edited value was discarded along with the default: %q", after.Params["connections"])
	}
}

// TestUpdateReconcilesAStoredContradiction covers a remote whose record and
// params disagree. It cannot be built through the API any more — create no
// longer trusts a dm_ key supplied in the body — so the state is written
// directly, which is exactly how it arises: an older build stored it, or a client
// wrote params without going through this handler.
//
// Reconciliation must happen even when the request says nothing about defaults,
// otherwise the console shows a switch that is off while the remote keeps sending
// the value.
func TestUpdateReconcilesAStoredContradiction(t *testing.T) {
	server, st := newRemoteDefaultsServer(t, config.RemoteDefaultsConfig{})
	createBody := `{"name":"contradiction","type":"local","mount_points":["/data"],
		"params":{"dm_region":"region-a","sftp_enabled":"true","host":"h","user":"u",
			"connections":"90","disable_hashcheck":"true","idle_timeout":"0","set_modtime":"false"}}`
	if rec := callRemoteHandler(t, server, http.MethodPost, "/api/remotes", createBody); rec.Code != http.StatusCreated {
		t.Fatalf("create status = %d body=%s", rec.Code, rec.Body.String())
	}
	remote, _ := st.GetRemoteByName("contradiction")
	waitRemoteSyncDone(t, st, remote.ID)
	// Re-read so the copy carries the finished sync, not the running one that
	// create installed; UpdateRemote refuses while a sync is in flight.
	remote, _ = st.GetRemote(remote.ID)

	// Inject the contradiction the way an older build would have left it: the
	// record says "refused" while params still carries the value.
	contradicted := util.MustDeepCopy(remote)
	contradicted.Params["dm_defaults_disabled"] = "connections"
	contradicted.Params["connections"] = "90"
	// UpdateRemote neither starts a sync nor forwards the Sync field beyond what
	// was copied, so the remote is immediately editable again.
	if err := st.UpdateRemote(contradicted); err != nil {
		t.Fatalf("seed contradiction: %v", err)
	}

	// No defaults_disabled in the request at all.
	updateBody := `{"type":"local","mount_points":["/data"],
		"params":{"dm_region":"region-a","sftp_enabled":"true","host":"h","user":"u",
			"connections":"90","disable_hashcheck":"true","idle_timeout":"0","set_modtime":"false",
			"dm_defaults_disabled":"connections"}}`
	if rec := callRemoteHandler(t, server, http.MethodPut, "/api/remotes/"+remote.ID, updateBody); rec.Code != http.StatusOK {
		t.Fatalf("update status = %d body=%s", rec.Code, rec.Body.String())
	}
	after, _ := st.GetRemote(remote.ID)
	if got := server.remoteRCParams(after)["connections"]; got != "" {
		t.Fatalf("contradiction survived the update, still pushed %q", got)
	}
	if !after.DefaultsDisabled()["connections"] {
		t.Fatalf("the record was lost: %#v", after.Params)
	}
}

// TestOmittedDefaultsReadTheStoredRecord guards the else branch against reading
// the record out of the request body. An older client echoes params verbatim,
// including params.dm_defaults_disabled; deriving the decision from that copy
// meant the request's own stale value overrode what was stored, and a switch the
// operator had just turned on was deleted again on save.
func TestOmittedDefaultsReadTheStoredRecord(t *testing.T) {
	server, st := newRemoteDefaultsServer(t, config.RemoteDefaultsConfig{})
	createBody := `{"name":"stored","type":"s3","defaults_disabled":["env_auth"],
		"params":{"dm_region":"region-a","access_key_id":"a","secret_access_key":"b"}}`
	if rec := callRemoteHandler(t, server, http.MethodPost, "/api/remotes", createBody); rec.Code != http.StatusCreated {
		t.Fatalf("create status = %d body=%s", rec.Code, rec.Body.String())
	}
	remote, _ := st.GetRemoteByName("stored")
	if _, found := remote.Params["env_auth"]; found {
		t.Fatalf("precondition: the refused default should not be applied: %#v", remote.Params)
	}
	waitRemoteSyncDone(t, st, remote.ID)

	// The request omits defaults_disabled but resubmits the value: the stored
	// refusal still wins, so the reconciliation is not driven by the request.
	updateBody := `{"type":"s3","params":{"dm_region":"region-a","access_key_id":"a",
		"secret_access_key":"b","env_auth":"false"}}`
	if rec := callRemoteHandler(t, server, http.MethodPut, "/api/remotes/"+remote.ID, updateBody); rec.Code != http.StatusOK {
		t.Fatalf("update status = %d body=%s", rec.Code, rec.Body.String())
	}
	after, _ := st.GetRemote(remote.ID)
	if _, found := after.Params["env_auth"]; found {
		t.Fatalf("the stored refusal was not enforced: %#v", after.Params)
	}
	if !after.DefaultsDisabled()["env_auth"] {
		t.Fatalf("the record was lost: %#v", after.Params)
	}
}
