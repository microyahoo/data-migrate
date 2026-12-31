package api

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"regexp"
	"strings"
	"testing"

	"github.com/microyahoo/dataflux/internal/auth"
	"github.com/microyahoo/dataflux/internal/store"
)

// TestEveryDocumentedRouteHasPermissionMapping guards the authorizeRequest
// table against newly registered routes. An unmapped route is rejected with
// 403 by the Guard before its handler runs, for every caller including
// admins, which is easy to miss when adding an endpoint (task manifest
// downloads and remote defaults both shipped that way).
func TestEveryDocumentedRouteHasPermissionMapping(t *testing.T) {
	server := &Server{Store: store.NewMemory()}
	recorder := httptest.NewRecorder()
	server.Routes().ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/openapi.json", nil))
	if recorder.Code != http.StatusOK {
		t.Fatalf("spec status = %d, body = %s", recorder.Code, recorder.Body.String())
	}
	var doc struct {
		Paths map[string]map[string]json.RawMessage `json:"paths"`
	}
	if err := json.Unmarshal(recorder.Body.Bytes(), &doc); err != nil {
		t.Fatalf("decode spec: %v", err)
	}
	// Login mints the token, so it is served without one.
	openPaths := map[string]bool{"/api/tokens": true}
	placeholder := regexp.MustCompile(`\{[^}]+\}`)
	for path, operations := range doc.Paths {
		if openPaths[path] {
			continue
		}
		for method := range operations {
			request := httptest.NewRequest(strings.ToUpper(method), placeholder.ReplaceAllString(path, "id"), nil)
			if _, mapped := auth.RoutePermission(request); !mapped {
				t.Errorf("%s %s has no permission mapping; the Guard rejects it with 403 before the handler runs",
					strings.ToUpper(method), path)
			}
		}
	}
}
