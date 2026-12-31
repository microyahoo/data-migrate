package auth

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
)

type authorizationRequest struct {
	Action   string `json:"action"`
	Resource string `json:"resource"`
}

type batchAuthorizationDecision struct {
	Allowed  bool   `json:"allowed"`
	Decision string `json:"decision"`
}

// AuthorizeBatch evaluates UI capabilities in one IAM request. Business API
// handlers remain protected by their normal per-request authorization checks.
func (c *IAMClient) AuthorizeBatch(ctx context.Context, user *User, requests []authorizationRequest) ([]bool, bool, error) {
	if user == nil || user.Provider != "iam" {
		return nil, false, fmt.Errorf("IAM authorization requires an IAM identity")
	}
	allowed := make([]bool, len(requests))
	missing := make([]authorizationRequest, 0, len(requests))
	missingIndexes := make([]int, 0, len(requests))
	for i, request := range requests {
		if decision, ok := c.cached(c.authorizationCacheKey(user, request)); ok {
			allowed[i] = decision
			continue
		}
		missing = append(missing, request)
		missingIndexes = append(missingIndexes, i)
	}
	if len(missing) == 0 {
		return allowed, false, nil
	}

	refreshable := user.IAMLoginFlow == "oauth" || user.IAMLoginFlow == ""
	tokenUpdated := false
	if refreshable && tokenNeedsRefresh(user) {
		if err := c.refreshOnce(ctx, user); err != nil {
			return nil, false, err
		}
		tokenUpdated = true
	}
	decisions, unauthorized, err := c.authorizeBatchOnce(ctx, user.IAMAccessToken, missing)
	if unauthorized && !tokenUpdated && refreshable {
		if err := c.refreshOnce(ctx, user); err != nil {
			return nil, false, err
		}
		tokenUpdated = true
		decisions, _, err = c.authorizeBatchOnce(ctx, user.IAMAccessToken, missing)
	}
	if err != nil {
		return nil, tokenUpdated, err
	}
	if len(decisions) != len(missing) {
		return nil, tokenUpdated, fmt.Errorf("IAM batch authorization returned %d decisions for %d requests", len(decisions), len(missing))
	}
	for i, decision := range decisions {
		index := missingIndexes[i]
		value := decision.Allowed && strings.EqualFold(decision.Decision, "Allow")
		allowed[index] = value
		c.storeDecision(c.authorizationCacheKey(user, missing[i]), value)
	}
	return allowed, tokenUpdated, nil
}

func (c *IAMClient) authorizationCacheKey(user *User, request authorizationRequest) string {
	return user.Subject + ":" + request.Action + ":" + request.Resource
}

func (c *IAMClient) authorizeBatchOnce(ctx context.Context, accessToken string, requests []authorizationRequest) ([]batchAuthorizationDecision, bool, error) {
	body, err := json.Marshal(map[string]any{"requests": requests})
	if err != nil {
		return nil, false, err
	}
	endpoint := strings.TrimRight(c.cfg.Issuer, "/") + "/authorization/batch-authorize"
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, strings.NewReader(string(body)))
	if err != nil {
		return nil, false, err
	}
	req.Header.Set("Authorization", "Bearer "+accessToken)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("x-tenant-name", c.cfg.TenantName)
	resp, err := c.http.Do(req)
	if err != nil {
		return nil, false, fmt.Errorf("IAM batch authorization: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusUnauthorized {
		return nil, true, nil
	}
	if resp.StatusCode != http.StatusOK {
		return nil, false, responseError("IAM batch authorization", resp)
	}
	var envelope struct {
		Body    []batchAuthorizationDecision `json:"body"`
		Status  string                       `json:"status"`
		Message string                       `json:"message"`
		TraceID string                       `json:"traceId"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&envelope); err != nil {
		return nil, false, fmt.Errorf("decode IAM batch authorization response: %w", err)
	}
	if strings.EqualFold(envelope.Status, "FAILED") {
		return nil, false, fmt.Errorf("IAM batch authorization failed: %s (trace_id=%s)", envelope.Message, envelope.TraceID)
	}
	return envelope.Body, false, nil
}
