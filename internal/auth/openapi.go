package auth

import (
	"context"
	"errors"
	"net/http"

	"github.com/danielgtaylor/huma/v2"
)

// getAccessTokenInput uses a typed Body so the docs UI renders username and
// password fields and includes the JSON body in the generated curl snippet.
type getAccessTokenInput struct {
	RequestID string `header:"X-Request-ID" doc:"Echoed back verbatim in the response body"`
	Body      struct {
		Username string `json:"username" doc:"IAM username (e.g. LDAP account)"`
		Password string `json:"password" doc:"IAM password"`
	}
}

type getAccessTokenOutput struct {
	Body *passwordTokenResult
}

// RegisterOpenAPIOperations registers POST /api/tokens on api, the same
// huma.API mounted by api.Server.Routes. It carries no security requirement:
// this endpoint is how a caller obtains the Bearer token in the first place.
func (g *Guard) RegisterOpenAPIOperations(api huma.API) {
	huma.Register(api, huma.Operation{
		OperationID: "getAccessToken",
		Method:      http.MethodPost,
		Path:        "/api/tokens",
		Summary:     "Log in and obtain a Bearer access token",
		Description: "Log in to IAM (iam /auth/login, LDAP) with username/password and " +
			"return the IAM access_token unchanged. Send it as Authorization: Bearer &lt;token&gt;. " +
			"Every business API is still authorized by IAM for that user; a token without " +
			"permission gets 403. DataFlux keeps no session for it, so logout does not revoke " +
			"it — it stays valid until expires_in.",
		Tags:     []string{"auth"},
		Security: []map[string][]string{},
	}, func(ctx context.Context, in *getAccessTokenInput) (*getAccessTokenOutput, error) {
		result, err := g.PasswordLoginToken(ctx, in.Body.Username, in.Body.Password, in.RequestID)
		if err != nil {
			var tokenErr *passwordTokenError
			if !errors.As(err, &tokenErr) {
				tokenErr = &passwordTokenError{status: http.StatusInternalServerError, message: err.Error()}
			}
			return nil, huma.NewError(tokenErr.status, tokenErr.message)
		}
		return &getAccessTokenOutput{Body: result}, nil
	})
}
