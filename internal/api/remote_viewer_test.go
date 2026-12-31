package api

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/microyahoo/dataflux/internal/auth"
	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/scheduler"
	"github.com/microyahoo/dataflux/internal/store"
)

func TestGetRemoteHidesCredentialsFromNonAdmins(t *testing.T) {
	st := store.NewMemory()
	if err := st.CreateRemote(&model.Remote{
		ID: "r1", Name: "box", Type: "s3",
		Params: map[string]string{"dm_region": "idc", "secret_access_key": "SECRET", "access_key_id": "AK"},
	}); err != nil {
		t.Fatal(err)
	}
	server := NewServer(st, scheduler.New(st), nil, nil, nil)

	fetch := func(user *auth.User) model.Remote {
		request := httptest.NewRequest(http.MethodGet, "/api/remotes/r1", nil)
		request = request.WithContext(auth.WithUser(request.Context(), user))
		recorder := httptest.NewRecorder()
		server.Routes().ServeHTTP(recorder, request)
		if recorder.Code != http.StatusOK {
			t.Fatalf("status=%d body=%s", recorder.Code, recorder.Body.String())
		}
		var got model.Remote
		if err := json.Unmarshal(recorder.Body.Bytes(), &got); err != nil {
			t.Fatal(err)
		}
		return got
	}

	user := fetch(&auth.User{Username: "bob"})
	if user.Name != "box" || user.Type != "s3" || user.Params["dm_region"] != "idc" {
		t.Fatalf("selector fields missing: %+v", user)
	}
	if len(user.Params) != 1 {
		t.Fatalf("non-admin saw credential params: %+v", user.Params)
	}
	admin := fetch(&auth.User{Username: "root", IsAdmin: true})
	if admin.Params["secret_access_key"] != "SECRET" {
		t.Fatalf("admin lost params: %+v", admin.Params)
	}
}
