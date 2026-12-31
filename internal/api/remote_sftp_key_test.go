package api

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	agentv1 "github.com/microyahoo/dataflux/gen/dataflux/agent/v1"
	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/rclonemodel"
	"github.com/microyahoo/dataflux/internal/store"
)

type sftpKeyWorker struct {
	data      []byte
	chunkSize int // 0 returns the whole remaining file in one chunk
	calls     []int64
	readFS    string
	readPath  string
}

func (w *sftpKeyWorker) ListTopLevel(context.Context, string, string) (rclonemodel.TopLevelListing, error) {
	return rclonemodel.TopLevelListing{}, nil
}
func (w *sftpKeyWorker) Stat(context.Context, string, string) (*rclonemodel.ListItem, error) {
	return nil, nil
}
func (w *sftpKeyWorker) StatLocal(context.Context, string) (*agentv1.StatPathResult, error) {
	return nil, fmt.Errorf("sftpKeyWorker does not serve stat_local")
}
func (w *sftpKeyWorker) QueryLocalMounts(context.Context, []string) (*agentv1.LocalMountsResult, error) {
	return &agentv1.LocalMountsResult{}, nil
}

func (w *sftpKeyWorker) ReadFile(_ context.Context, fs, filePath string, offset int64) ([]byte, int64, bool, error) {
	w.readFS, w.readPath = fs, filePath
	w.calls = append(w.calls, offset)
	if offset >= int64(len(w.data)) {
		return nil, offset, true, nil
	}
	end := len(w.data)
	if w.chunkSize > 0 && int(offset)+w.chunkSize < end {
		end = int(offset) + w.chunkSize
	}
	return w.data[offset:end], int64(end), end == len(w.data), nil
}

func newSFTPKeyServer(t *testing.T, worker *sftpKeyWorker) (*Server, *store.Memory) {
	t.Helper()
	st := store.NewMemory()
	if err := st.RegisterWorker(&model.Worker{
		ID: "worker-volc", Region: "volcengine", Status: model.WorkerStatusOnline,
		ConnectionState: "connected", SchedulingState: "enabled", HealthState: "healthy",
	}); err != nil {
		t.Fatal(err)
	}
	return &Server{Store: st, workerOperationsFactory: func(*model.Worker) workerOperations { return worker }}, st
}

func sftpKeyRequest(method, target string) *http.Request {
	return adminRegionRequest(method, target, []byte(`{
		"name":"sftp-data",
		"type":"local",
		"mount_points":["/data"],
		"params":{
			"dm_region":"volcengine",
			"sftp_enabled":"true",
			"host":"sftp.example.test",
			"user":"root",
			"key_file":"/root/.ssh/id_ed25519"
		}
	}`))
}

func TestConfirmSFTPRemoteReadsKeyOnMatchingRegionWorker(t *testing.T) {
	worker := &sftpKeyWorker{data: []byte("-----BEGIN OPENSSH PRIVATE KEY-----\nkey\n")}
	srv, st := newSFTPKeyServer(t, worker)
	rec := httptest.NewRecorder()
	srv.Routes().ServeHTTP(rec, sftpKeyRequest(http.MethodPost, "/api/remotes/confirm"))

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, body = %s", rec.Code, rec.Body.String())
	}
	if worker.readFS != "/" || worker.readPath != "root/.ssh/id_ed25519" {
		t.Fatalf("read target = fs %q path %q", worker.readFS, worker.readPath)
	}
	if got := st.ListRemotes(); len(got) != 0 {
		t.Fatalf("confirm persisted %d remotes", len(got))
	}
}

func TestCreateSFTPRemoteMaterializesAndHidesKeyFile(t *testing.T) {
	key := "-----BEGIN OPENSSH PRIVATE KEY-----\nkey\n"
	worker := &sftpKeyWorker{data: []byte(key)}
	srv, st := newSFTPKeyServer(t, worker)
	rec := httptest.NewRecorder()
	srv.Routes().ServeHTTP(rec, sftpKeyRequest(http.MethodPost, "/api/remotes"))

	if rec.Code != http.StatusCreated {
		t.Fatalf("status = %d, body = %s", rec.Code, rec.Body.String())
	}
	remote, ok := st.GetRemoteByName("sftp-data")
	if !ok {
		t.Fatal("created remote not found")
	}
	wantKeyPEM := strings.ReplaceAll(key, "\n", `\n`)
	if got := remote.Params["key_pem"]; got != wantKeyPEM {
		t.Fatalf("key_pem = %q, want %q", got, wantKeyPEM)
	}
	if got := remote.Params[dmKeyFileParamKey]; got != "/root/.ssh/id_ed25519" {
		t.Fatalf("archived key file = %q", got)
	}
	if _, found := remote.Params["key_file"]; found {
		t.Fatal("key_file remains in stored remote params")
	}
	params := rcParams(remote, nil)
	if got := params["key_pem"]; got != wantKeyPEM {
		t.Fatalf("rclone key_pem = %q, want %q", got, wantKeyPEM)
	}
	for _, forbidden := range []string{"key_file", dmKeyFileParamKey, dmRegionParamKey, "root"} {
		if _, found := params[forbidden]; found {
			t.Fatalf("rclone params unexpectedly contain %q", forbidden)
		}
	}

	var response struct {
		Remote model.Remote `json:"remote"`
	}
	if err := json.NewDecoder(rec.Body).Decode(&response); err != nil {
		t.Fatal(err)
	}
	if _, found := response.Remote.Params["key_pem"]; found {
		t.Fatal("create response exposed key_pem")
	}
	if _, found := response.Remote.Params[dmKeyFileParamKey]; found {
		t.Fatal("create response exposed archived key_file")
	}
}

// The Server reads a Worker-local SFTP key in chunks until EOF. A mock Worker
// small enough to stay under the 1 MiB key limit can still answer in several
// chunks; the loop must advance by the returned offset and concatenate them.
// A real Agent always returns up to 4 MiB per call, so this only happens for a
// key that fits in one call in production; the loop behavior is covered here.
func TestCreateSFTPRemoteMaterializesKeyAcrossChunks(t *testing.T) {
	key := "-----BEGIN OPENSSH PRIVATE KEY-----\nkey\n-----END OPENSSH PRIVATE KEY-----\n"
	worker := &sftpKeyWorker{data: []byte(key), chunkSize: 7}
	srv, st := newSFTPKeyServer(t, worker)
	rec := httptest.NewRecorder()
	srv.Routes().ServeHTTP(rec, sftpKeyRequest(http.MethodPost, "/api/remotes"))

	if rec.Code != http.StatusCreated {
		t.Fatalf("status = %d, body = %s", rec.Code, rec.Body.String())
	}
	if len(worker.calls) < 2 {
		t.Fatalf("read calls = %v, want multiple chunks", worker.calls)
	}
	for i, offset := range worker.calls {
		want := int64(i * worker.chunkSize)
		if offset != want {
			t.Fatalf("read call %d offset = %d, want %d", i, offset, want)
		}
	}
	remote, ok := st.GetRemoteByName("sftp-data")
	if !ok {
		t.Fatal("created remote not found")
	}
	wantKeyPEM := strings.ReplaceAll(key, "\n", `\n`)
	if got := remote.Params["key_pem"]; got != wantKeyPEM {
		t.Fatalf("key_pem = %q, want %q", got, wantKeyPEM)
	}
}

func TestUpdateSFTPRemotePreservesGeneratedKeyMaterial(t *testing.T) {
	worker := &sftpKeyWorker{data: []byte("should not be read")}
	srv, st := newSFTPKeyServer(t, worker)
	if err := st.CreateRemote(&model.Remote{
		ID: "remote-sftp", Name: "sftp-data", Type: "local",
		MountPoints: []string{"/data"},
		Params: map[string]string{
			"dm_region":         "volcengine",
			sftpEnabledParamKey: "true",
			"host":              "sftp.example.test",
			"user":              "root",
			"key_pem":           "existing-key",
			dmKeyFileParamKey:   "/root/.ssh/id_ed25519",
		},
	}); err != nil {
		t.Fatal(err)
	}
	req := adminRegionRequest(http.MethodPut, "/api/remotes/remote-sftp", []byte(`{
		"name":"sftp-data",
		"type":"local",
		"mount_points":["/data"],
		"params":{"dm_region":"volcengine","sftp_enabled":"true","host":"sftp.example.test","user":"new-root"}
	}`))
	req.SetPathValue("id", "remote-sftp")
	rec := httptest.NewRecorder()
	srv.handleUpdateRemote(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, body = %s", rec.Code, rec.Body.String())
	}
	remote, _ := st.GetRemote("remote-sftp")
	if remote.Params["key_pem"] != "existing-key" || remote.Params[dmKeyFileParamKey] != "/root/.ssh/id_ed25519" {
		t.Fatalf("updated key material = %#v", remote.Params)
	}
	if worker.readPath != "" {
		t.Fatalf("update unexpectedly reread key_file %q", worker.readPath)
	}
	if strings.Contains(rec.Body.String(), "existing-key") {
		t.Fatal("update response exposed key_pem")
	}
}

func TestRemoteRCParamsNormalizesLegacySFTPKeyPEM(t *testing.T) {
	params := rcParams(&model.Remote{Type: "local", MountPoints: []string{"/data"}, Params: map[string]string{
		sftpEnabledParamKey: "true",
		"host":              "h",
		"user":              "root",
		"key_pem":           "-----BEGIN PRIVATE KEY-----\r\nkey\n-----END PRIVATE KEY-----\n",
	}}, nil)
	if got, want := params["key_pem"], "-----BEGIN PRIVATE KEY-----\\nkey\\n-----END PRIVATE KEY-----\\n"; got != want {
		t.Fatalf("key_pem = %q, want %q", got, want)
	}
}

// A filesystem remote with SFTP enabled is pushed as a plain rclone sftp
// backend: bare host/user/port/key_pem are kept, while control-plane metadata
// (mount points, sftp_enabled, dm_region) is dropped.
func TestRemoteRCParamsDerivesSFTPFromFileSystemRemote(t *testing.T) {
	params := rcParams(&model.Remote{
		Type:        "local",
		MountPoints: []string{"/mnt/sharedfs02/public-data"},
		Params: map[string]string{
			dmRegionParamKey:    "region-a",
			sftpEnabledParamKey: "true",
			"host":              "10.0.0.9",
			"user":              "root",
			"port":              "2222",
			"key_pem":           "-----BEGIN PRIVATE KEY-----\r\nk\n-----END PRIVATE KEY-----\n",
		},
	}, nil)
	if params["host"] != "10.0.0.9" || params["user"] != "root" || params["port"] != "2222" {
		t.Fatalf("derived sftp params = %#v, want bare host/user/port kept", params)
	}
	if got, want := params["key_pem"], "-----BEGIN PRIVATE KEY-----\\nk\\n-----END PRIVATE KEY-----\\n"; got != want {
		t.Fatalf("key_pem = %q, want normalized %q", got, want)
	}
	for _, leaked := range []string{sftpEnabledParamKey, dmRegionParamKey} {
		if _, ok := params[leaked]; ok {
			t.Fatalf("derived params must not contain control-plane key %q: %#v", leaked, params)
		}
	}
}

// Update used to materialize a fresh SFTP key (a Worker round trip) before any
// validation, so a request that was already invalid still paid for — and
// triggered — a Worker key read. Validation now runs on the draft first.
func TestUpdateRemoteValidatesBeforeReadingWorkerKey(t *testing.T) {
	newBoundTarget := func(t *testing.T, srv *Server, st *store.Memory) {
		t.Helper()
		archive := &model.Remote{ID: "archive", Name: "archive", Type: "s3", Params: map[string]string{
			dmRegionParamKey:               "idc",
			dmLandingBucketParamKey:        "cfs-archive",
			dmLandingSourceRegionsParamKey: "volcengine",
		}}
		if err := st.CreateRemote(archive); err != nil {
			t.Fatal(err)
		}
	}
	seedSFTP := func(t *testing.T, st *store.Memory) {
		t.Helper()
		if err := st.CreateRemote(&model.Remote{
			ID: "remote-sftp", Name: "sftp-data", Type: "local",
			MountPoints: []string{"/data"},
			Params: map[string]string{
				dmRegionParamKey:    "volcengine",
				sftpEnabledParamKey: "true",
				"host":              "sftp.example.test",
				"user":              "root",
				"key_file":          "/root/.ssh/id_ed25519",
			},
		}); err != nil {
			t.Fatal(err)
		}
	}

	cases := []struct {
		name string
		body string
	}{
		{
			name: "unknown region",
			body: `{"params":{"dm_region":"no_such_region","sftp_enabled":"true","host":"h","user":"u","key_file":"/root/.ssh/id_ed25519"}}`,
		},
		{
			name: "missing sftp host",
			body: `{"params":{"dm_region":"volcengine","sftp_enabled":"true","user":"u","key_file":"/root/.ssh/id_ed25519"}}`,
		},
		{
			name: "invalid path alias",
			body: `{"params":{"dm_region":"volcengine","sftp_enabled":"true","host":"h","user":"u","key_file":"/root/.ssh/id_ed25519","dm_path_display":"/display-only"}}`,
		},
		{
			name: "unknown declined default",
			body: `{"defaults_disabled":["not_a_real_key"],"params":{"dm_region":"volcengine","sftp_enabled":"true","host":"h","user":"u","key_file":"/root/.ssh/id_ed25519"}}`,
		},
		{
			name: "root added to a bound default landing target",
			body: `{"params":{"dm_region":"idc","root":"/mnt/x"}}`,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			worker := &sftpKeyWorker{data: []byte("-----BEGIN OPENSSH PRIVATE KEY-----\nkey\n")}
			srv, st := newSFTPKeyServer(t, worker)
			seedSFTP(t, st)
			newBoundTarget(t, srv, st)
			id := "remote-sftp"
			if tc.name == "root added to a bound default landing target" {
				id = "archive"
			}
			req := adminRegionRequest(http.MethodPut, "/api/remotes/"+id, []byte(tc.body))
			req.SetPathValue("id", id)
			rec := httptest.NewRecorder()
			srv.handleUpdateRemote(rec, req)
			if rec.Code != http.StatusBadRequest {
				t.Fatalf("status = %d, want 400; body=%s", rec.Code, rec.Body.String())
			}
			if len(worker.calls) != 0 || worker.readPath != "" {
				t.Fatalf("invalid update still read the SFTP key from a Worker: calls=%v path=%q", worker.calls, worker.readPath)
			}
		})
	}

	// A valid update with the same shape still materializes the key exactly once
	// and persists the converted key material instead of the Worker-local path.
	worker := &sftpKeyWorker{data: []byte("-----BEGIN OPENSSH PRIVATE KEY-----\nkey\n")}
	srv, st := newSFTPKeyServer(t, worker)
	seedSFTP(t, st)
	req := adminRegionRequest(http.MethodPut, "/api/remotes/remote-sftp", []byte(`{
		"params":{"dm_region":"volcengine","sftp_enabled":"true","host":"h","user":"u","key_file":"/root/.ssh/id_ed25519"}
	}`))
	req.SetPathValue("id", "remote-sftp")
	rec := httptest.NewRecorder()
	srv.handleUpdateRemote(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("valid update status=%d body=%s", rec.Code, rec.Body.String())
	}
	if len(worker.calls) == 0 {
		t.Fatal("valid update did not read the SFTP key from the Worker")
	}
	stored, _ := st.GetRemote("remote-sftp")
	if stored.Params["key_pem"] == "" || stored.Params[dmKeyFileParamKey] != "/root/.ssh/id_ed25519" {
		t.Fatalf("valid update did not persist materialized key: %#v", stored.Params)
	}
	if _, still := stored.Params["key_file"]; still {
		t.Fatal("valid update left raw key_file in params")
	}
}
