package api

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"

	"github.com/microyahoo/dataflux/internal/auth"
	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/store"
)

// TestOpenAPISpecListsMigratedTaskPaths asserts the generated spec is served and
// documents every task operation migrated to Huma.
func TestOpenAPISpecListsMigratedTaskPaths(t *testing.T) {
	server := &Server{Store: store.NewMemory()}
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/openapi.json", nil)
	server.Routes().ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("spec status = %d, body = %s", rec.Code, rec.Body.String())
	}
	var doc struct {
		Paths map[string]any `json:"paths"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &doc); err != nil {
		t.Fatalf("decode spec: %v", err)
	}
	for _, path := range []string{
		"/api/tasks",
		"/api/tasks/stats",
		"/api/tasks/list/page",
		"/api/tasks/list/facets",
		"/api/tasks/sync",
		"/api/tasks/landing",
		"/api/tasks/warmup",
		"/api/tasks/insight",
		"/api/tasks/{id}",
		"/api/tasks/{id}/filter-paths",
		"/api/tasks/{id}/share",
		"/api/tasks/{id}/visibility",
		"/api/tasks/{id}/stop",
		"/api/tasks/{id}/scan",
		"/api/tasks/{id}/retry-failed-shards",
		"/api/tasks/{id}/shards",
		"/api/shards/{id}/resolve-rcd-assignment",
		"/api/tasks/{id}/errors",
		"/api/tasks/{id}/insight/history",
		"/api/tasks/{id}/paths-file",
		"/api/tasks/{id}/insight/export.csv",
		"/api/tasks/{id}/manifest-file",
	} {
		if _, ok := doc.Paths[path]; !ok {
			t.Errorf("spec missing path %q", path)
		}
	}
	for _, path := range []string{"/api/tasks/page", "/api/tasks/summary"} {
		if _, ok := doc.Paths[path]; ok {
			t.Errorf("spec exposes incompatible replacement route %q", path)
		}
	}
}

func TestTaskListFacetsContract(t *testing.T) {
	server := &Server{Store: store.NewMemory()}
	server.Routes()
	spec := server.HumaAPI.OpenAPI()
	for _, path := range []string{"/api/tasks", "/api/tasks/list/page"} {
		op := spec.Paths[path].Get
		for _, p := range op.Parameters {
			if p.Name == "omit_facets" {
				t.Fatalf("%s exposes a response-changing query parameter", path)
			}
		}
		ref := op.Responses["200"].Content["application/json"].Schema.Ref
		schema := spec.Components.Schemas.SchemaFromRef(ref)
		legacy := path == "/api/tasks"
		if (schema.Properties["facets"] != nil) != legacy || slices.Contains(schema.Required, "facets") != legacy {
			t.Errorf("%s unexpected facets contract: %v", path, schema.Required)
		}
	}
}

func TestRCDResolutionSchemasMatchHandlers(t *testing.T) {
	server := &Server{Store: store.NewMemory()}
	server.Routes()
	spec := server.HumaAPI.OpenAPI()
	const action = "resolve-rcd-assignment"
	op := spec.Paths["/api/shards/{id}/"+action].Post
	media := op.RequestBody.Content["application/json"]
	schema := spec.Components.Schemas.SchemaFromRef(media.Schema.Ref)
	for _, field := range []string{"task_id", "attempt_id", "assignment_version", "scheduler_epoch", "evidence", "disposition", "execution_fence"} {
		if !slices.Contains(schema.Required, field) {
			t.Errorf("%s is missing required field %s", action, field)
		}
	}
	if schema.Properties["state_store_lost"] == nil {
		t.Errorf("%s has incorrect lost-result fields", action)
	}
	if op.Responses["204"] == nil || op.Responses["409"] == nil {
		t.Errorf("%s is missing success or conflict response", action)
	}
}

func TestOpenAPISpecDocumentsTaskVisibilityOnCreate(t *testing.T) {
	server := &Server{Store: store.NewMemory()}
	rec := httptest.NewRecorder()
	server.Routes().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/openapi.json", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("spec status = %d, body = %s", rec.Code, rec.Body.String())
	}
	var doc struct {
		Paths map[string]map[string]struct {
			RequestBody struct {
				Content map[string]struct {
					Schema struct {
						Ref string `json:"$ref"`
					} `json:"schema"`
				} `json:"content"`
			} `json:"requestBody"`
		} `json:"paths"`
		Components struct {
			Schemas map[string]struct {
				Properties map[string]struct {
					Type json.RawMessage `json:"type"`
				} `json:"properties"`
				Required []string `json:"required"`
			} `json:"schemas"`
		} `json:"components"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &doc); err != nil {
		t.Fatalf("decode spec: %v", err)
	}
	for _, path := range []string{"/api/tasks/sync", "/api/tasks/landing"} {
		operation, ok := doc.Paths[path]["post"]
		if !ok {
			t.Fatalf("spec missing POST %s", path)
		}
		var schemaRef string
		for _, content := range operation.RequestBody.Content {
			if content.Schema.Ref != "" {
				schemaRef = content.Schema.Ref
				break
			}
		}
		if schemaRef == "" {
			t.Fatalf("%s create request schema is missing", path)
		}
		schemaName := schemaRef[strings.LastIndex(schemaRef, "/")+1:]
		property, ok := doc.Components.Schemas[schemaName].Properties["is_public"]
		if !ok {
			t.Fatalf("%s create schema %q is missing is_public", path, schemaName)
		}
		if string(property.Type) != `"boolean"` {
			t.Fatalf("%s is_public schema type = %s, want boolean", path, property.Type)
		}
		for _, required := range doc.Components.Schemas[schemaName].Required {
			if required == "is_public" {
				t.Fatalf("%s is_public must be optional so omission defaults to false", path)
			}
		}
	}
}

// TestOpenAPIPathsFileDocumentsListType asserts the multipart form that clients
// must send for paths-file is in the generated spec, including the list_type
// field that the server otherwise defaults silently to dir_list.
func TestOpenAPIPathsFileDocumentsListType(t *testing.T) {
	server := &Server{Store: store.NewMemory()}
	rec := httptest.NewRecorder()
	server.Routes().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/openapi.json", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("spec status = %d", rec.Code)
	}
	var doc struct {
		Paths map[string]struct {
			Post struct {
				RequestBody struct {
					Content map[string]struct {
						Schema struct {
							Required   []string                  `json:"required"`
							Properties map[string]map[string]any `json:"properties"`
						} `json:"schema"`
					} `json:"content"`
				} `json:"requestBody"`
			} `json:"post"`
		} `json:"paths"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &doc); err != nil {
		t.Fatalf("decode spec: %v", err)
	}
	form, ok := doc.Paths["/api/tasks/{id}/paths-file"].Post.RequestBody.Content["multipart/form-data"]
	if !ok {
		t.Fatal("paths-file has no multipart/form-data request body")
	}
	for _, field := range []string{"list_type", "file", "source_fs"} {
		if _, ok := form.Schema.Properties[field]; !ok {
			t.Errorf("paths-file form missing field %q", field)
		}
	}
	if !strings.Contains(strings.Join(form.Schema.Required, ","), "list_type") {
		t.Errorf("list_type is not marked required: %v", form.Schema.Required)
	}
}

// TestOpenAPIDocsServed confirms the browsable docs page renders.
func TestOpenAPIDocsServed(t *testing.T) {
	server := &Server{Store: store.NewMemory()}
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/api/docs", nil)
	server.Routes().ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("docs status = %d", rec.Code)
	}
	if ct := rec.Header().Get("Content-Type"); !strings.Contains(ct, "text/html") {
		t.Fatalf("docs content-type = %q, want html", ct)
	}
}

// TestHumaErrorBodyKeepsLegacyShape proves framework-generated errors still
// serialize as {"error": "..."} via the huma.NewError override.
func TestHumaErrorBodyKeepsLegacyShape(t *testing.T) {
	server := &Server{Store: store.NewMemory()}
	user := &auth.User{Provider: "iam", Subject: "user-1", Username: "alice"}

	req := httptest.NewRequest(http.MethodGet, "/api/tasks/missing", nil)
	req = req.WithContext(auth.WithUser(req.Context(), user))
	rec := httptest.NewRecorder()
	server.Routes().ServeHTTP(rec, req)

	if rec.Code != http.StatusNotFound {
		t.Fatalf("status = %d, want 404", rec.Code)
	}
	var body map[string]json.RawMessage
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode error body: %v", err)
	}
	if _, ok := body["error"]; !ok {
		t.Fatalf("error body missing \"error\" key: %s", rec.Body.String())
	}
}

// TestHumaRouteEndToEnd exercises a migrated route through the real mux to prove
// auth context propagation and response shape.
func TestHumaRouteEndToEnd(t *testing.T) {
	st := store.NewMemory()
	if err := st.CreateTask(&model.Task{ID: "task-1", Owner: "iam:user-1", Name: "e2e"}); err != nil {
		t.Fatal(err)
	}
	server := &Server{Store: st}
	user := &auth.User{Provider: "iam", Subject: "user-1", Username: "alice"}

	req := httptest.NewRequest(http.MethodGet, "/api/tasks/task-1", nil)
	req = req.WithContext(auth.WithUser(req.Context(), user))
	rec := httptest.NewRecorder()
	server.Routes().ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, body = %s", rec.Code, rec.Body.String())
	}
	var detail map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &detail); err != nil {
		t.Fatalf("decode task detail: %v", err)
	}
	if detail["id"] != "task-1" {
		t.Fatalf("task detail id = %v, want task-1", detail["id"])
	}
}

// TestCreateSyncTaskRouting verifies POST /api/tasks/sync routes correctly and
// doesn't get captured by GET /api/tasks/{id} pattern.
func TestCreateSyncTaskRouting(t *testing.T) {
	st := store.NewMemory()
	server := &Server{Store: st}
	user := &auth.User{Provider: "iam", Subject: "alice", Username: "alice"}

	body := strings.NewReader(`{
		"name": "routing-test-sync",
		"source_fs": "source:",
		"destination_fs": "dest:",
		"filter_type": "all"
	}`)
	req := httptest.NewRequest(http.MethodPost, "/api/tasks/sync", body)
	req = req.WithContext(auth.WithUser(req.Context(), user))
	rec := httptest.NewRecorder()
	server.Routes().ServeHTTP(rec, req)

	if rec.Code != http.StatusCreated {
		t.Fatalf("POST /api/tasks/sync status = %d, body = %s (expected 201)", rec.Code, rec.Body.String())
	}
	var created model.Task
	if err := json.Unmarshal(rec.Body.Bytes(), &created); err != nil {
		t.Fatalf("decode created task: %v", err)
	}
	if created.Name != "routing-test-sync" || created.TaskType != model.TaskTypeSync {
		t.Fatalf("created task = %+v", created)
	}
}

// TestOpenAPISpecDocumentsTokenEndpointAndBearerAuth asserts POST /api/tokens is
// registered once auth.Guard hooks into the Huma API, and that bearerAuth is
// offered next to cookieAuth so the docs UI shows a Bearer token input.
func TestOpenAPISpecDocumentsTokenEndpointAndBearerAuth(t *testing.T) {
	server := &Server{Store: store.NewMemory()}
	handler := server.Routes()
	guard := auth.NewGuard(nil, nil, 0, false, false)
	guard.RegisterOpenAPIOperations(server.HumaAPI)

	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/openapi.json", nil))
	var doc struct {
		Paths      map[string]map[string]struct{ Security []map[string][]string } `json:"paths"`
		Components struct {
			SecuritySchemes map[string]struct{ Scheme string } `json:"securitySchemes"`
		} `json:"components"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &doc); err != nil {
		t.Fatalf("decode spec: %v", err)
	}
	if _, ok := doc.Paths["/api/tokens"]["post"]; !ok {
		t.Fatal("spec missing POST /api/tokens")
	}
	if got := doc.Components.SecuritySchemes["bearerAuth"].Scheme; got != "bearer" {
		t.Fatalf("bearerAuth scheme = %q, want bearer", got)
	}
	if _, ok := doc.Components.SecuritySchemes["cookieAuth"]; !ok {
		t.Fatal("spec missing cookieAuth")
	}

	// IAM is not configured here, so a well-formed login must fail with 401
	// from the handler itself rather than being rejected by the auth middleware.
	req := httptest.NewRequest(http.MethodPost, "/api/tokens", strings.NewReader(`{"username":"u","password":"p"}`))
	req.Header.Set("Content-Type", "application/json")
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized || !strings.Contains(rec.Body.String(), "IAM authentication is not configured") {
		t.Fatalf("POST /api/tokens = %d %s", rec.Code, rec.Body.String())
	}
}

// TestOpenAPISpecDocumentsFsStat asserts that GET /api/fs/stat is a Huma
// operation (so it appears in the generated spec) and that its query
// parameters and response shape are documented.
func TestOpenAPISpecDocumentsFsStat(t *testing.T) {
	server := &Server{Store: store.NewMemory()}
	rec := httptest.NewRecorder()
	server.Routes().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/openapi.json", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("spec status = %d", rec.Code)
	}

	var doc struct {
		Paths map[string]struct {
			Get struct {
				OperationID string `json:"operationId"`
				Summary     string `json:"summary"`
				Parameters  []struct {
					Name     string `json:"name"`
					In       string `json:"in"`
					Required bool   `json:"required"`
					Schema   struct {
						Description string `json:"description"`
					} `json:"schema"`
				} `json:"parameters"`
				Responses map[string]struct {
					Content map[string]struct {
						Schema struct {
							Ref        string              `json:"$ref"`
							Properties map[string]struct{} `json:"properties"`
						} `json:"schema"`
					} `json:"content"`
				} `json:"responses"`
			} `json:"get"`
		} `json:"paths"`
		Components struct {
			Schemas map[string]struct {
				Properties map[string]struct{} `json:"properties"`
			} `json:"schemas"`
		} `json:"components"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &doc); err != nil {
		t.Fatalf("decode spec: %v", err)
	}

	stat, ok := doc.Paths["/api/fs/stat"]
	if !ok {
		t.Fatal("/api/fs/stat is not in the generated spec")
	}
	if stat.Get.OperationID != "statFs" {
		t.Errorf("operationId = %q, want statFs", stat.Get.OperationID)
	}

	params := map[string]struct {
		required bool
		desc     string
	}{}
	for _, p := range stat.Get.Parameters {
		if p.In != "query" {
			continue
		}
		params[p.Name] = struct {
			required bool
			desc     string
		}{p.Required, p.Schema.Description}
	}
	for _, name := range []string{"fs", "region", "remote"} {
		if _, ok := params[name]; !ok {
			t.Errorf("query parameter %q is not documented", name)
		}
	}
	// fs and region are required; remote is optional ("fs root + sub path").
	if !params["fs"].required || !params["region"].required {
		t.Errorf("fs/region must be required: %+v", params)
	}
	if params["remote"].required {
		t.Error("remote must be optional")
	}
	for name, p := range params {
		if strings.TrimSpace(p.desc) == "" {
			t.Errorf("query parameter %q has no description", name)
		}
	}

	// The response documents exists and is_dir.
	resp, ok := stat.Get.Responses["200"]
	if !ok {
		t.Fatal("200 response is not documented")
	}
	jsonBody, ok := resp.Content["application/json"]
	if !ok {
		t.Fatal("200 response has no application/json body")
	}
	// Huma emits a named model as a $ref into components.schemas; resolve it so
	// the assertion checks the real body shape rather than an empty inline schema.
	props := jsonBody.Schema.Properties
	if ref := jsonBody.Schema.Ref; ref != "" {
		name := ref[strings.LastIndex(ref, "/")+1:]
		schema, ok := doc.Components.Schemas[name]
		if !ok {
			t.Fatalf("response $ref %q is not defined in components.schemas", ref)
		}
		props = schema.Properties
	}
	for _, field := range []string{"exists", "is_dir"} {
		if _, ok := props[field]; !ok {
			t.Errorf("response schema missing %q", field)
		}
	}
}

// TestOpenAPIDocumentsSyncTaskParameters asserts the sync-task operation
// explains what its request fields mean, so clients do not have to read the
// server source to use them.
func TestOpenAPIDocumentsSyncTaskParameters(t *testing.T) {
	server := &Server{Store: store.NewMemory()}
	rec := httptest.NewRecorder()
	server.Routes().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/openapi.json", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("spec status = %d", rec.Code)
	}

	var doc struct {
		Paths map[string]struct {
			Post struct {
				Description string `json:"description"`
			} `json:"post"`
		} `json:"paths"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &doc); err != nil {
		t.Fatalf("decode spec: %v", err)
	}
	desc := doc.Paths["/api/tasks/sync"].Post.Description
	for _, want := range []string{
		"conflict_policy", "bw_limit", "transfers", "checkers",
		"filter_type", "manifest_mode", "list_first_copy", "diff_precheck",
		"schedule", "delay_hours", "priority", "pinned_workers",
		"max_shards_per_worker", "min_age_days", "min_age_date", "is_public",
		"dm_path_display", "dm_path_actual",
	} {
		if !strings.Contains(desc, want) {
			t.Errorf("sync task description does not explain %q", want)
		}
	}
}

// TestOpenAPIDocumentsScheduleSemantics guards the scheduling contract that is
// easy to lose when the description is edited: a cron task inherits the
// server's time zone, the supported field syntax is deliberately narrow, and
// manifest-driven tasks cannot be scheduled. Callers relied on reading the spec
// alone for this, so a silent removal would be a documentation regression.
func TestOpenAPIDocumentsScheduleSemantics(t *testing.T) {
	server := &Server{Store: store.NewMemory()}
	rec := httptest.NewRecorder()
	server.Routes().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/openapi.json", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("spec status = %d", rec.Code)
	}

	var doc struct {
		Paths map[string]struct {
			Post struct {
				Description string `json:"description"`
			} `json:"post"`
			Patch struct {
				Description string `json:"description"`
			} `json:"patch"`
		} `json:"paths"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &doc); err != nil {
		t.Fatalf("decode spec: %v", err)
	}

	createDesc := doc.Paths["/api/tasks/sync"].Post.Description
	for _, want := range []string{
		// Time zone contract.
		"Asia/Shanghai", "time zone", "TZ",
		// Supported syntax and the deliberate omissions.
		"5-field", "day-of-week", "@daily",
		// Run semantics callers must not assume away.
		"never overlaps itself", "next_run_at", "last_run_at", "dry_run",
		// Restrictions.
		"manifest_mode", "list_first_copy", "diff_precheck", "400",
	} {
		if !strings.Contains(createDesc, want) {
			t.Errorf("sync task description does not document scheduling detail %q", want)
		}
	}

	patchDesc := doc.Paths["/api/tasks/{id}"].Patch.Description
	for _, want := range []string{"Asia/Shanghai", "next_run_at", "400", "manifest_mode"} {
		if !strings.Contains(patchDesc, want) {
			t.Errorf("update task description does not document scheduling detail %q", want)
		}
	}
}

// TestFsStatRouteRequiresAuth guards the migration of GET /api/fs/stat from a
// stdlib mux handler to a Huma operation: the path must still be routed, and an
// unauthenticated call must still be rejected by the auth middleware rather
// than reaching the handler.
func TestFsStatRouteRequiresAuth(t *testing.T) {
	server := &Server{Store: store.NewMemory()}
	rec := httptest.NewRecorder()
	server.Routes().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/fs/stat?fs=x:y&region=z", nil))
	if rec.Code == http.StatusNotFound {
		t.Fatalf("/api/fs/stat is not routed: %d", rec.Code)
	}
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("unauthenticated status = %d, want 401", rec.Code)
	}
}

// TestOpenAPIDocumentsTaskListFields asserts the task list operation explains
// its query parameters and its response fields, so a client can learn how to
// poll a task's status from the docs instead of the source.
func TestOpenAPIDocumentsTaskListFields(t *testing.T) {
	server := &Server{Store: store.NewMemory()}
	rec := httptest.NewRecorder()
	server.Routes().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/openapi.json", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("spec status = %d", rec.Code)
	}

	var doc struct {
		Paths map[string]struct {
			Get struct {
				Description string `json:"description"`
				Parameters  []struct {
					Name   string `json:"name"`
					In     string `json:"in"`
					Schema struct {
						Description string `json:"description"`
					} `json:"schema"`
				} `json:"parameters"`
			} `json:"get"`
		} `json:"paths"`
		Components struct {
			Schemas map[string]struct {
				Properties map[string]struct {
					Description string `json:"description"`
				} `json:"properties"`
			} `json:"schemas"`
		} `json:"components"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &doc); err != nil {
		t.Fatalf("decode spec: %v", err)
	}

	op, ok := doc.Paths["/api/tasks"]
	if !ok {
		t.Fatal("/api/tasks is not in the generated spec")
	}

	// Every query parameter must explain itself.
	for _, p := range op.Get.Parameters {
		if p.In != "query" {
			continue
		}
		if strings.TrimSpace(p.Schema.Description) == "" {
			t.Errorf("query parameter %q has no description", p.Name)
		}
	}

	// The description must cover the polling workflow, which is the reason a
	// client reads this endpoint at all.
	for _, want := range []string{"status", "progress_pct", "updated_at", "last_error", "terminal"} {
		if !strings.Contains(op.Get.Description, want) {
			t.Errorf("listTasks description does not mention %q", want)
		}
	}

	// Fields a caller needs in order to judge status must be documented on the
	// response schema, including the view-only ones added by taskEventView.
	for _, schema := range []string{"TaskEventView", "Task", "ListTasksResponse"} {
		props, ok := doc.Components.Schemas[schema]
		if !ok {
			t.Fatalf("schema %q missing from components", schema)
		}
		for field, prop := range props.Properties {
			if strings.TrimSpace(prop.Description) == "" {
				t.Errorf("%s.%s has no description", schema, field)
			}
		}
	}
	for _, field := range []string{"status", "progress_pct", "shards_total", "shards_done", "last_error", "read_only"} {
		if _, ok := doc.Components.Schemas["TaskEventView"].Properties[field]; !ok {
			t.Errorf("TaskEventView does not expose %q", field)
		}
	}
}

// TestOpenAPIDescribesEverySchemaField keeps the generated spec useful: every
// response/request property must carry a description, and every operation must
// explain what it does beyond a one-line summary. The spec is what clients read
// instead of the source, so an undocumented field is a defect.
func TestOpenAPIDescribesEverySchemaField(t *testing.T) {
	server := &Server{Store: store.NewMemory()}
	rec := httptest.NewRecorder()
	server.Routes().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/openapi.json", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("spec status = %d", rec.Code)
	}

	var doc struct {
		Paths map[string]map[string]struct {
			Description string `json:"description"`
			Summary     string `json:"summary"`
		} `json:"paths"`
		Components struct {
			Schemas map[string]struct {
				Properties map[string]struct {
					Description string `json:"description"`
				} `json:"properties"`
			} `json:"schemas"`
		} `json:"components"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &doc); err != nil {
		t.Fatalf("decode spec: %v", err)
	}

	for name, schema := range doc.Components.Schemas {
		for field, prop := range schema.Properties {
			if strings.TrimSpace(prop.Description) == "" {
				t.Errorf("schema %s property %q has no description", name, field)
			}
		}
	}

	for path, ops := range doc.Paths {
		for method, op := range ops {
			if strings.TrimSpace(op.Description) == "" {
				t.Errorf("%s %s has no description", strings.ToUpper(method), path)
			}
		}
	}
}

// TestOpenAPICreatePriorityRemainsOptionalInteger pins the wire contract behind
// the per-type default: the create requests carry priority as a plain optional
// integer, not a nullable or required field. The Go side uses *int so it can
// tell "omitted" from "explicit 0", but that must not leak into the generated
// schema, or every generated client would change shape.
func TestOpenAPICreatePriorityRemainsOptionalInteger(t *testing.T) {
	server := &Server{Store: store.NewMemory()}
	rec := httptest.NewRecorder()
	server.Routes().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/openapi.json", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("spec status = %d, body = %s", rec.Code, rec.Body.String())
	}
	var doc struct {
		Components struct {
			Schemas map[string]struct {
				Required   []string `json:"required"`
				Properties map[string]struct {
					// Type is any because nullable properties elsewhere use the
					// JSON Schema array form (["string","null"]); priority itself
					// must stay the plain string "integer".
					Type        any    `json:"type"`
					Nullable    bool   `json:"nullable"`
					Description string `json:"description"`
				} `json:"properties"`
			} `json:"schemas"`
		} `json:"components"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &doc); err != nil {
		t.Fatalf("decode spec: %v", err)
	}

	cases := []struct {
		schema      string
		description string // the documented default for this task type
	}{
		{"CreateSyncTaskRequest", "sync default of 0"},
		{"CreateLandingTaskRequest", "landing default of -1"},
		{"CreateWarmupTaskRequest", "warmup default of -1"},
		{"CreateInsightTaskRequest", "insight default of 0"},
	}
	for _, tc := range cases {
		schema, ok := doc.Components.Schemas[tc.schema]
		if !ok {
			t.Fatalf("%s is missing from the spec", tc.schema)
		}
		priority, ok := schema.Properties["priority"]
		if !ok {
			t.Fatalf("%s has no priority property", tc.schema)
		}
		if priority.Type != "integer" || priority.Nullable {
			t.Errorf("%s priority = {type:%q nullable:%v}, want a non-nullable integer",
				tc.schema, priority.Type, priority.Nullable)
		}
		if slices.Contains(schema.Required, "priority") {
			t.Errorf("%s must not require priority", tc.schema)
		}
		if !strings.Contains(priority.Description, tc.description) {
			t.Errorf("%s priority description %q should document %q",
				tc.schema, priority.Description, tc.description)
		}
	}
}
