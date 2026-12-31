package api

import (
	"net/http"
	"reflect"
	"strconv"
	"strings"

	"github.com/danielgtaylor/huma/v2"
)

type poolUpdateRequest struct {
	Name string `json:"name" doc:"Resource pool display name, up to 64 characters."`
	Code string `json:"code,omitempty" doc:"Pool codes are immutable. If provided, this must match the existing code."`
}

type poolMembersRequest struct {
	Usernames []string `json:"usernames" doc:"Complete member list using usernames, not IAM IDs. An empty array removes all members. Usernames are case-insensitive, and each user can belong to only one dedicated pool."`
}

type poolWorkersRequest struct {
	WorkerIDs []string `json:"worker_ids" doc:"Complete Worker ID list. Existing Workers omitted from the list return to default; listed Workers move from their current pools. An empty array removes all Workers."`
}

func (s *Server) documentPoolOperations(api huma.API) {
	schemas := api.OpenAPI().Components.Schemas
	itemSchema := schemas.Schema(reflect.TypeFor[poolItem](), true, "")
	errorSchema := schemas.Schema(reflect.TypeFor[apiError](), true, "")
	listSchema := &huma.Schema{OneOf: []*huma.Schema{
		schemas.Schema(reflect.TypeFor[poolListResponse](), true, ""),
		schemas.Schema(reflect.TypeFor[poolPageResponse](), true, ""),
	}}
	for _, operation := range []struct {
		method, path, id, summary, description string
		status                                 int
		body                                   reflect.Type
	}{
		{http.MethodGet, "/api/pools", "listPools", "List resource pools", "Providing page or size enables pagination, with defaults page=1 and size=10 and a maximum page size of 100. The default pool is first, and total includes it. Omitting pagination parameters preserves the existing full-list response; automated clients should specify pagination parameters.", 200, nil},
		{http.MethodGet, "/api/pools/{id}", "getPool", "Get resource pool details", "Returns members and Workers by pool ID. The built-in default pool uses builtin:default. Users without a dedicated pool implicitly use the default pool and are not individually listed as its members.", 200, nil},
		{http.MethodPost, "/api/pools", "createPool", "Create a dedicated resource pool", "The pool code cannot be changed after creation. The code default is reserved.", 201, reflect.TypeFor[poolRequest]()},
		{http.MethodPut, "/api/pools/{id}", "updatePool", "Rename a dedicated resource pool", "Changes only the display name. The built-in default pool cannot be modified.", 200, reflect.TypeFor[poolUpdateRequest]()},
		{http.MethodDelete, "/api/pools/{id}", "deletePool", "Delete an empty resource pool", "Only dedicated pools with no members or Workers can be deleted. Non-empty pools return 409. The default pool cannot be deleted.", 204, nil},
		{http.MethodPut, "/api/pools/{id}/members", "setPoolMembers", "Replace all resource pool members", "Replaces the complete member list rather than appending. Omitted members are removed. Returns 409 if a user already belongs to another dedicated pool. Members cannot be set on the default pool.", 200, reflect.TypeFor[poolMembersRequest]()},
		{http.MethodPut, "/api/pools/{id}/workers", "setPoolWorkers", "Replace all resource pool Workers", "Replaces the complete Worker list rather than appending. Existing Workers omitted from the list return to default; listed Workers move from their current pools without stopping running shards. A failed write may be partially applied; inspect pool details before retrying. Workers cannot be replaced on the default pool. To move one Worker, pass a pool code in the pool field of POST /api/workers/{id}/scheduling.", 200, reflect.TypeFor[poolWorkersRequest]()},
	} {
		op := &huma.Operation{
			Method: operation.method, Path: operation.path, OperationID: operation.id,
			Summary: operation.summary, Description: "Administrator access is required; non-admin users receive 403. " + operation.description,
			Tags: []string{"pools"}, Security: []map[string][]string{{"cookieAuth": {}}, {"bearerAuth": {}}},
			Responses: map[string]*huma.Response{},
		}
		if strings.Contains(operation.path, "{id}") {
			op.Parameters = append(op.Parameters, &huma.Param{Name: "id", In: "path", Required: true, Description: "Resource pool ID, not its code or display name", Schema: &huma.Schema{Type: "string"}})
		}
		responseSchema := itemSchema
		if operation.id == "listPools" {
			responseSchema = listSchema
			minimum, maxPage, maxSize := float64(1), float64(1000000), float64(100)
			op.Parameters = []*huma.Param{
				{Name: "page", In: "query", Description: "1-based page number; returns only the requested page", Schema: &huma.Schema{Type: "integer", Minimum: &minimum, Maximum: &maxPage, Default: 1}},
				{Name: "size", In: "query", Description: "Items per page, up to 100", Schema: &huma.Schema{Type: "integer", Minimum: &minimum, Maximum: &maxSize, Default: 10}},
			}
		}
		response := &huma.Response{Description: http.StatusText(operation.status)}
		if operation.status != http.StatusNoContent {
			response.Content = map[string]*huma.MediaType{"application/json": {Schema: responseSchema}}
		}
		op.Responses[strconv.Itoa(operation.status)] = response
		for _, status := range []string{"400", "401", "403", "404", "409", "500"} {
			op.Responses[status] = &huma.Response{Description: "Request failed", Content: map[string]*huma.MediaType{"application/json": {Schema: errorSchema}}}
		}
		if operation.body != nil {
			op.RequestBody = &huma.RequestBody{Required: true, Content: map[string]*huma.MediaType{"application/json": {Schema: schemas.Schema(operation.body, true, "")}}}
		}
		api.OpenAPI().AddOperation(op)
	}
}
