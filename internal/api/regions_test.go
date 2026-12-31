package api

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"reflect"
	"testing"
	"time"

	"github.com/microyahoo/dataflux/internal/auth"
	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/store"
)

func adminRegionRequest(method, target string, body []byte) *http.Request {
	req := httptest.NewRequest(method, target, bytes.NewReader(body))
	return req.WithContext(auth.WithUser(req.Context(), &auth.User{Username: "admin", IsAdmin: true}))
}

func TestHandleListRegionsReturnsBuiltInsAndPersistedCustomRegions(t *testing.T) {
	st := store.NewMemory()
	now := time.Now()
	if err := st.CreateRegion(&model.Region{
		ID: "region-1", Code: "private_cloud", Name: "私有云", CreatedAt: now, UpdatedAt: now,
	}); err != nil {
		t.Fatal(err)
	}
	// Referenced strings are not definitions and must not leak into selectors.
	if err := st.RegisterWorker(&model.Worker{ID: "legacy-worker", Region: "legacy-free-form"}); err != nil {
		t.Fatal(err)
	}

	srv := &Server{Store: st}
	rec := httptest.NewRecorder()
	srv.Routes().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/regions", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, body = %s", rec.Code, rec.Body.String())
	}
	var got regionListResponse
	if err := json.NewDecoder(rec.Body).Decode(&got); err != nil {
		t.Fatal(err)
	}
	var codes []string
	var names []string
	for _, item := range got.Items {
		codes = append(codes, item.Code)
		names = append(names, item.Name)
	}
	wantCodes := []string{"idc", "volcengine", "aliyun", "tencent", "private_cloud"}
	wantNames := []string{"自建 IDC", "火山云", "阿里云", "腾讯云", "私有云"}
	if !reflect.DeepEqual(codes, wantCodes) || !reflect.DeepEqual(names, wantNames) {
		t.Fatalf("regions = codes %#v names %#v", codes, names)
	}
	if !got.Items[0].BuiltIn || got.Items[len(got.Items)-1].BuiltIn {
		t.Fatalf("built-in flags = first %v custom %v", got.Items[0].BuiltIn, got.Items[len(got.Items)-1].BuiltIn)
	}
}

func TestCustomRegionCRUDAndInUseProtection(t *testing.T) {
	st := store.NewMemory()
	srv := &Server{Store: st}

	createRec := httptest.NewRecorder()
	srv.Routes().ServeHTTP(createRec, adminRegionRequest(http.MethodPost, "/api/regions", []byte(`{"code":"private_a","name":"私有云 A 区"}`)))
	if createRec.Code != http.StatusCreated {
		t.Fatalf("create status = %d, body = %s", createRec.Code, createRec.Body.String())
	}
	var created regionItem
	if err := json.NewDecoder(createRec.Body).Decode(&created); err != nil {
		t.Fatal(err)
	}

	updateRec := httptest.NewRecorder()
	updateReq := adminRegionRequest(http.MethodPut, "/api/regions/"+created.ID, []byte(`{"code":"private_a","name":"私有云主区"}`))
	updateReq.SetPathValue("id", created.ID)
	srv.Routes().ServeHTTP(updateRec, updateReq)
	if updateRec.Code != http.StatusOK {
		t.Fatalf("update status = %d, body = %s", updateRec.Code, updateRec.Body.String())
	}
	if region, _ := st.GetRegion(created.ID); region.Name != "私有云主区" {
		t.Fatalf("updated name = %q", region.Name)
	}

	if err := st.CreateRemote(&model.Remote{
		ID: "remote-1", Name: "private-local", Type: "local",
		Params: map[string]string{dmRegionParamKey: "private_a"},
	}); err != nil {
		t.Fatal(err)
	}
	blockedRec := httptest.NewRecorder()
	blockedReq := adminRegionRequest(http.MethodDelete, "/api/regions/"+created.ID, nil)
	blockedReq.SetPathValue("id", created.ID)
	srv.Routes().ServeHTTP(blockedRec, blockedReq)
	if blockedRec.Code != http.StatusConflict {
		t.Fatalf("in-use delete status = %d, body = %s", blockedRec.Code, blockedRec.Body.String())
	}

	if err := st.DeleteRemote("remote-1"); err != nil {
		t.Fatal(err)
	}
	deleteRec := httptest.NewRecorder()
	deleteReq := adminRegionRequest(http.MethodDelete, "/api/regions/"+created.ID, nil)
	deleteReq.SetPathValue("id", created.ID)
	srv.Routes().ServeHTTP(deleteRec, deleteReq)
	if deleteRec.Code != http.StatusNoContent {
		t.Fatalf("delete status = %d, body = %s", deleteRec.Code, deleteRec.Body.String())
	}
}

func TestCreateRemoteRejectsUnregisteredRegion(t *testing.T) {
	srv := &Server{Store: store.NewMemory()}
	rec := httptest.NewRecorder()
	req := adminRegionRequest(http.MethodPost, "/api/remotes", []byte(`{
		"name":"unknown-region-local",
		"type":"local",
		"params":{"dm_region":"typed-in-region"},
		"mount_points":["/data"]
	}`))
	srv.Routes().ServeHTTP(rec, req)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, body = %s", rec.Code, rec.Body.String())
	}
}

func TestRegionManifestDirConfig(t *testing.T) {
	st := store.NewMemory()
	srv := &Server{Store: st}

	// Built-in regions accept only the manifest_dir field.
	rec := httptest.NewRecorder()
	srv.Routes().ServeHTTP(rec, adminRegionRequest(http.MethodPut, "/api/regions/builtin:idc",
		[]byte(`{"manifest_dir":"/mnt/dataflux-manifests"}`)))
	if rec.Code != http.StatusOK {
		t.Fatalf("built-in update status=%d body=%s", rec.Code, rec.Body.String())
	}
	if got, err := srv.regionManifestDir("idc"); err != nil || got != "/mnt/dataflux-manifests" {
		t.Fatalf("regionManifestDir = %q, %v", got, err)
	}

	// A relative path is rejected.
	rec = httptest.NewRecorder()
	srv.Routes().ServeHTTP(rec, adminRegionRequest(http.MethodPut, "/api/regions/builtin:idc",
		[]byte(`{"manifest_dir":"relative/manifests"}`)))
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("relative manifest_dir status=%d body=%s", rec.Code, rec.Body.String())
	}

	// Clearing the value is allowed.
	rec = httptest.NewRecorder()
	srv.Routes().ServeHTTP(rec, adminRegionRequest(http.MethodPut, "/api/regions/builtin:idc",
		[]byte(`{"manifest_dir":""}`)))
	cleared, err := srv.regionManifestDir("idc")
	if rec.Code != http.StatusOK || err != nil || cleared != "" {
		t.Fatalf("clear status=%d dir=%q err=%v body=%s", rec.Code, cleared, err, rec.Body.String())
	}

	// Custom regions can set it on create and update.
	rec = httptest.NewRecorder()
	srv.Routes().ServeHTTP(rec, adminRegionRequest(http.MethodPost, "/api/regions",
		[]byte(`{"code":"custom_x","name":"自定义","manifest_dir":"/mnt/custom"}`)))
	if rec.Code != http.StatusCreated {
		t.Fatalf("create status=%d body=%s", rec.Code, rec.Body.String())
	}
	if got, err := srv.regionManifestDir("custom_x"); err != nil || got != "/mnt/custom" {
		t.Fatalf("custom dir = %q, %v", got, err)
	}
	// A name-only update (what `dmctl regions update --name` sends) must not
	// clear manifest_dir.
	customID := listedIDByCode(t, srv, "custom_x")
	rec = httptest.NewRecorder()
	srv.Routes().ServeHTTP(rec, adminRegionRequest(http.MethodPut, "/api/regions/"+customID,
		[]byte(`{"name":"自定义改名"}`)))
	if rec.Code != http.StatusOK {
		t.Fatalf("rename status=%d body=%s", rec.Code, rec.Body.String())
	}
	if got, err := srv.regionManifestDir("custom_x"); err != nil || got != "/mnt/custom" {
		t.Fatalf("rename cleared manifest_dir: %q, %v", got, err)
	}
	rec = httptest.NewRecorder()
	srv.Routes().ServeHTTP(rec, adminRegionRequest(http.MethodGet, "/api/regions", nil))
	var listed regionListResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &listed); err != nil {
		t.Fatal(err)
	}
	for _, item := range listed.Items {
		if item.Code == "custom_x" && item.ManifestDir != "/mnt/custom" {
			t.Fatalf("listed manifest_dir = %q", item.ManifestDir)
		}
	}
}

func listedIDByCode(t *testing.T, srv *Server, code string) string {
	t.Helper()
	rec := httptest.NewRecorder()
	srv.Routes().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/regions", nil))
	var listed regionListResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &listed); err != nil {
		t.Fatal(err)
	}
	for _, item := range listed.Items {
		if item.Code == code {
			return item.ID
		}
	}
	t.Fatalf("region %q not listed", code)
	return ""
}

// The manifest root names where the Agent writes sync-tasks/ and insight-tasks/
// and is fixed, so "/" would point them at the system root. Reject it at
// configuration time rather than relying on the Agent's suffix checks.
func TestRegionManifestDirRejectsFilesystemRoot(t *testing.T) {
	st := store.NewMemory()
	srv := &Server{Store: st}
	for _, root := range []string{"/", "//", "/./"} {
		rec := httptest.NewRecorder()
		srv.Routes().ServeHTTP(rec, adminRegionRequest(http.MethodPut, "/api/regions/builtin:idc",
			[]byte(`{"manifest_dir":"`+root+`"}`)))
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("manifest_dir %q status=%d body=%s, want 400", root, rec.Code, rec.Body.String())
		}
	}
	if got, err := srv.regionManifestDir("idc"); err != nil || got != "" {
		t.Fatalf("rejected values must not persist: regionManifestDir = %q, %v", got, err)
	}
}
