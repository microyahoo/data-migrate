package agentserver

import (
	"encoding/json"
	"testing"
)

func TestCommandErrorMessage(t *testing.T) {
	tests := []struct {
		name    string
		payload string
		want    string
	}{
		{name: "SQL null", payload: `null`, want: "Agent command ended without error details; inspect the Worker Agent log"},
		{name: "empty", payload: ``, want: "Agent command ended without error details; inspect the Worker Agent log"},
		{name: "empty object", payload: `{}`, want: "Agent command ended without error details; inspect the Worker Agent log"},
		{name: "technical detail", payload: `{"user_message":"retry later","technical_message":"connection reset"}`, want: "connection reset"},
		{name: "user detail", payload: `{"user_message":"remote is unavailable"}`, want: "remote is unavailable"},
		{name: "wrapped detail", payload: `{"error":{"user_message":"invalid remote","technical_message":"config rejected"}}`, want: "config rejected"},
		{name: "reconciliation reason", payload: `{"reason":"primary changed"}`, want: "primary changed"},
		{name: "unknown payload", payload: `{"code":42}`, want: `{"code":42}`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if got := commandErrorMessage(json.RawMessage(test.payload)); got != test.want {
				t.Fatalf("commandErrorMessage() = %q, want %q", got, test.want)
			}
		})
	}
}
