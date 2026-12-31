package api

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"unicode"

	"github.com/microyahoo/dataflux/internal/auth"
	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/store"
)

type boundedPoolStore struct {
	store.Store
	queryError error
}

func TestPoolPageRequiresAdminDirectly(testContext *testing.T) {
	for _, scenario := range []struct {
		name   string
		user   *auth.User
		status int
	}{
		{"anonymous", nil, http.StatusUnauthorized},
		{"non-admin", &auth.User{Username: "xxxx"}, http.StatusForbidden},
	} {
		for _, query := range []string{"page=1&size=10", "page=invalid"} {
			testContext.Run(scenario.name+"/"+query, func(testContext *testing.T) {
				server := &Server{Store: store.NewMemory()}
				request := httptest.NewRequest(http.MethodGet, "/api/pools?"+query, nil)
				if scenario.user != nil {
					request = request.WithContext(auth.WithUser(request.Context(), scenario.user))
				}
				response := httptest.NewRecorder()
				server.handlePoolPage(response, request)
				if response.Code != scenario.status {
					testContext.Fatalf("status=%d want=%d body=%s", response.Code, scenario.status, response.Body.String())
				}
			})
		}
	}
}

func (bounded *boundedPoolStore) ListPools() []*model.Pool {
	panic("paged pool queries must not enumerate all pools")
}

func (bounded *boundedPoolStore) ListWorkers() []*model.Worker {
	panic("pool detail must not enumerate all workers")
}

func (bounded *boundedPoolStore) ListPoolsPage(ctx context.Context, offset, limit int) ([]*model.Pool, int, error) {
	if bounded.queryError != nil {
		return nil, 0, bounded.queryError
	}
	return bounded.Store.ListPoolsPage(ctx, offset, limit)
}

// pagedPoolStore counts which worker queries a paged request makes. Paging must
// stay bounded: one batch query for the page's pools, never a per-pool query
// loop and never a full worker listing.
type pagedPoolStore struct {
	store.Store
	listWorkersCalls int
	singleCalls      int
	batchCalls       int
}

func (paged *pagedPoolStore) ListWorkers() []*model.Worker {
	paged.listWorkersCalls++
	return paged.Store.ListWorkers()
}

func (paged *pagedPoolStore) ListPoolWorkerIDs(ctx context.Context, code string) ([]string, error) {
	paged.singleCalls++
	return paged.Store.ListPoolWorkerIDs(ctx, code)
}

func (paged *pagedPoolStore) ListPoolWorkerIDsByCodes(ctx context.Context, codes []string) (map[string][]string, error) {
	paged.batchCalls++
	return paged.Store.ListPoolWorkerIDsByCodes(ctx, codes)
}

func TestPoolPageFetchesWorkersOnce(t *testing.T) {
	memory := store.NewMemory()
	for _, pool := range []*model.Pool{
		{ID: "pool-a", Code: "biz_a", Name: "test"},
		{ID: "pool-b", Code: "biz_b", Name: "test"},
	} {
		if err := memory.CreatePool(pool); err != nil {
			t.Fatal(err)
		}
	}
	for _, id := range []string{"worker-a", "worker-b", "worker-c"} {
		if err := memory.RegisterWorker(&model.Worker{ID: id}); err != nil {
			t.Fatal(err)
		}
	}
	if err := memory.SetWorkerPool("worker-a", "biz_a"); err != nil {
		t.Fatal(err)
	}
	if err := memory.SetWorkerPool("worker-b", "biz_b"); err != nil {
		t.Fatal(err)
	}
	paged := &pagedPoolStore{Store: memory}
	srv := &Server{Store: paged}

	rec := servePool(t, srv, poolAdmin, "GET", "/api/pools?page=1&size=10", "", 200)
	if paged.batchCalls != 1 || paged.singleCalls != 0 || paged.listWorkersCalls != 0 {
		t.Fatalf("batch=%d single=%d listWorkers=%d, want 1/0/0",
			paged.batchCalls, paged.singleCalls, paged.listWorkersCalls)
	}
	var page poolPageResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &page); err != nil {
		t.Fatal(err)
	}
	want := map[string][]string{
		"builtin:default": {"worker-c"},
		"pool-a":          {"worker-a"},
		"pool-b":          {"worker-b"},
	}
	for _, item := range page.Items {
		if !reflect.DeepEqual(item.WorkerIDs, want[item.ID]) {
			t.Fatalf("%s worker_ids = %v, want %v", item.ID, item.WorkerIDs, want[item.ID])
		}
		if item.ID == "builtin:default" && !item.BuiltIn {
			t.Fatal("default pool lost its built_in flag on a page")
		}
	}
}

func TestPoolPageAndDetailUseTargetedQueries(t *testing.T) {
	memory := store.NewMemory()
	for _, pool := range []*model.Pool{
		{ID: "pool-b", Code: "biz_b", Name: "test"},
		{ID: "pool-a", Code: "biz_a", Name: "test"},
	} {
		if err := memory.CreatePool(pool); err != nil {
			t.Fatal(err)
		}
	}
	if err := memory.SetPoolMembers("pool-a", []string{"xxxx"}); err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"worker-a", "worker-b"} {
		if err := memory.RegisterWorker(&model.Worker{ID: id}); err != nil {
			t.Fatal(err)
		}
	}
	if err := memory.SetWorkerPool("worker-a", "biz_a"); err != nil {
		t.Fatal(err)
	}
	srv := &Server{Store: &boundedPoolStore{Store: memory}}
	for _, scenario := range []struct {
		query      string
		page, size int
		ids        []string
	}{
		{"page=1&size=1", 1, 1, []string{"builtin:default"}},
		{"page=2&size=1", 2, 1, []string{"pool-a"}},
		{"page=3&size=1", 3, 1, []string{"pool-b"}},
		{"page=4&size=1", 4, 1, []string{}},
		{"page=1&size=2", 1, 2, []string{"builtin:default", "pool-a"}},
		{"page=2&size=2", 2, 2, []string{"pool-b"}},
		{"size=100", 1, 100, []string{"builtin:default", "pool-a", "pool-b"}},
		{"page=1", 1, 10, []string{"builtin:default", "pool-a", "pool-b"}},
	} {
		t.Run(scenario.query, func(t *testing.T) {
			rec := servePool(t, srv, poolAdmin, "GET", "/api/pools?"+scenario.query, "", 200)
			var page poolPageResponse
			if err := json.Unmarshal(rec.Body.Bytes(), &page); err != nil {
				t.Fatal(err)
			}
			ids := make([]string, 0, len(page.Items))
			for _, pool := range page.Items {
				ids = append(ids, pool.ID)
				if pool.ID == "pool-a" && (!reflect.DeepEqual(pool.Members, []string{"xxxx"}) || !reflect.DeepEqual(pool.WorkerIDs, []string{"worker-a"})) {
					t.Fatalf("missing membership: %+v", pool)
				}
			}
			if page.Page != scenario.page || page.Size != scenario.size || page.Total != 3 || !reflect.DeepEqual(ids, scenario.ids) {
				t.Fatalf("page=%+v ids=%v want=%v", page, ids, scenario.ids)
			}
		})
	}
	for id, worker := range map[string]string{"builtin:default": "worker-b", "pool-a": "worker-a"} {
		rec := servePool(t, srv, poolAdmin, "GET", "/api/pools/"+id, "", 200)
		var pool poolItem
		if err := json.Unmarshal(rec.Body.Bytes(), &pool); err != nil {
			t.Fatal(err)
		}
		if pool.ID != id || pool.BuiltIn != (id == "builtin:default") || !reflect.DeepEqual(pool.WorkerIDs, []string{worker}) {
			t.Fatalf("detail=%+v", pool)
		}
	}
	servePool(t, srv, poolAdmin, "GET", "/api/pools/missing", "", 404)
	for _, query := range []string{"page=0", "page=1000001", "page=no", "size=0", "size=101"} {
		servePool(t, srv, poolAdmin, "GET", "/api/pools?"+query, "", 400)
	}
	// An empty value means "not provided": it falls back to the compatibility
	// list instead of turning a previously valid request into a 400.
	compat := &Server{Store: memory}
	for _, query := range []string{"size=", "page=", "page=&size="} {
		rec := servePool(t, compat, poolAdmin, "GET", "/api/pools?"+query, "", 200)
		var list poolListResponse
		if err := json.Unmarshal(rec.Body.Bytes(), &list); err != nil {
			t.Fatal(err)
		}
		if len(list.Items) != 3 {
			t.Fatalf("%s items = %d, want the full list", query, len(list.Items))
		}
	}
	user := &auth.User{Username: "xxxx"}
	for _, path := range []string{"/api/pools?page=1&size=10", "/api/pools/pool-a", "/api/pools/builtin:default"} {
		servePool(t, srv, user, "GET", path, "", 403)
	}
	failed := &Server{Store: &boundedPoolStore{Store: memory, queryError: errors.New("query failed")}}
	servePool(t, failed, poolAdmin, "GET", "/api/pools?page=1&size=10", "", 500)
}

func TestOpenAPIDocumentsPoolManagement(t *testing.T) {
	srv := &Server{Store: store.NewMemory()}
	rec := servePool(t, srv, poolAdmin, "GET", "/openapi.json", "", http.StatusOK)
	var document struct {
		Paths map[string]map[string]struct {
			Security    []map[string][]string `json:"security"`
			Description string                `json:"description"`
			Responses   map[string]any        `json:"responses"`
			RequestBody map[string]any        `json:"requestBody"`
		} `json:"paths"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &document); err != nil {
		t.Fatal(err)
	}
	for path, methods := range map[string][]string{
		"/api/pools":              {"get", "post"},
		"/api/pools/{id}":         {"get", "put", "delete"},
		"/api/pools/{id}/members": {"put"},
		"/api/pools/{id}/workers": {"put"},
	} {
		for _, method := range methods {
			operation, ok := document.Paths[path][method]
			if !ok || len(operation.Security) != 2 || operation.Description == "" || operation.Responses["403"] == nil {
				t.Fatalf("missing pool contract: %s %s: %+v", method, path, operation)
			}
			if (method == "put" || method == "post") && operation.RequestBody == nil {
				t.Fatalf("missing request body: %s %s", method, path)
			}
		}
	}
}

func TestPoolOpenAPIDocumentationUsesEnglish(testContext *testing.T) {
	server := &Server{Store: store.NewMemory()}
	response := servePool(testContext, server, poolAdmin, http.MethodGet, "/openapi.json", "", http.StatusOK)
	var document struct {
		Paths      map[string]any `json:"paths"`
		Components struct {
			Schemas map[string]any `json:"schemas"`
		} `json:"components"`
	}
	if err := json.Unmarshal(response.Body.Bytes(), &document); err != nil {
		testContext.Fatal(err)
	}
	var checkDescriptions func(string, any)
	checkDescriptions = func(location string, value any) {
		switch value := value.(type) {
		case map[string]any:
			for key, child := range value {
				if key == "description" || key == "summary" {
					text, _ := child.(string)
					if strings.ContainsFunc(text, func(character rune) bool { return unicode.Is(unicode.Han, character) }) {
						testContext.Errorf("non-English pool documentation at %s/%s: %s", location, key, text)
					}
				}
				checkDescriptions(location+"/"+key, child)
			}
		case []any:
			for _, child := range value {
				checkDescriptions(location, child)
			}
		}
	}
	for path, operation := range document.Paths {
		if strings.HasPrefix(path, "/api/pools") {
			checkDescriptions(path, operation)
		}
	}
	schemasChecked := 0
	for name, schema := range document.Components.Schemas {
		if strings.HasPrefix(strings.ToLower(name), "pool") {
			schemasChecked++
			checkDescriptions(name, schema)
		}
	}
	if schemasChecked != 7 {
		testContext.Fatalf("checked %d pool schemas, want 7", schemasChecked)
	}
}
