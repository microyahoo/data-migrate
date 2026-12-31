package agentcontract

import (
	"encoding/json"
	"fmt"
)

// CommandErrorDetail is the failure payload of a command: the Agent's
// ErrorDetail rendered as JSON on a command_result event, or the text the
// Server writes when it closes a command itself. agentserver renders it for
// callers and store.GetAgentCommandOutcome uses Empty to decide whether a
// caller can be shown a failure at all. Both parse this one shape so a new
// field cannot make one side believe a detail exists while the other renders
// nothing — which would bring back the placeholder that hid the single-file
// signal on 2026-11-25.
type CommandErrorDetail struct {
	UserMessage      string              `json:"user_message"`
	TechnicalMessage string              `json:"technical_message"`
	Reason           string              `json:"reason"`
	Error            *CommandErrorFields `json:"error"`
}

// CommandErrorFields is the wrapped shape some writers use
// ({"error":{...}}), e.g. the ResultStream loss path.
type CommandErrorFields struct {
	UserMessage      string `json:"user_message"`
	TechnicalMessage string `json:"technical_message"`
	Reason           string `json:"reason"`
}

// ParseCommandErrorDetail decodes a command failure payload. ok is false when
// the payload is not a JSON object; callers then show the raw text instead of
// inventing a message.
func ParseCommandErrorDetail(payload []byte) (CommandErrorDetail, bool) {
	var detail CommandErrorDetail
	if len(payload) == 0 || json.Unmarshal(payload, &detail) != nil {
		return CommandErrorDetail{}, false
	}
	return detail, true
}

// Empty reports that the payload carries no text a caller could act on.
func (d CommandErrorDetail) Empty() bool { return d.Message() == "" }

// Message returns the most specific text the payload carries: the flat fields
// first, then the wrapped error object. It returns "" when the payload has
// none.
func (d CommandErrorDetail) Message() string {
	for _, candidate := range []string{d.TechnicalMessage, d.UserMessage, d.Reason} {
		if candidate != "" {
			return candidate
		}
	}
	if d.Error != nil {
		for _, candidate := range []string{d.Error.TechnicalMessage, d.Error.UserMessage, d.Error.Reason} {
			if candidate != "" {
				return candidate
			}
		}
	}
	return ""
}

// Reason codes carried in a command failure payload's "reason" field. They are
// part of the operator-facing contract (task errors, logs, dmctl, the API), so
// the store and its tests build them from here instead of copying text.
const (
	// ReasonCommandErrorDetailMissing marks a failure whose result event was
	// received but carried no usable detail.
	ReasonCommandErrorDetailMissing = "command_error_detail_missing"
	// ReasonCommandResultEventWaitExpired marks a command closed for its caller
	// before its result event arrived. The outcome is unknown, not a failure the
	// text can explain.
	ReasonCommandResultEventWaitExpired = "command_result_event_wait_expired"
)

// CommandErrorDetailMissing builds the failure payload for a command whose
// result event carried no usable detail. It names the command because the
// Worker Agent log is the only other place that detail may exist.
func CommandErrorDetailMissing(commandID string) json.RawMessage {
	return commandFailurePayload(ReasonCommandErrorDetailMissing,
		fmt.Sprintf("Agent command %s failed without a usable error detail; inspect the Worker Agent log using this command ID", commandID))
}

// CommandResultEventWaitExpired builds the failure payload for a command whose
// sequenced command_result event did not arrive within the wait window. The
// Agent did produce the result, so say it may still be queued rather than
// claiming the detail was lost.
func CommandResultEventWaitExpired(commandID string) json.RawMessage {
	return commandFailurePayload(ReasonCommandResultEventWaitExpired,
		fmt.Sprintf("Agent command %s produced no command_result event within the wait window; the outcome is unknown and the event may still be queued behind the Worker's durable outbox. Inspect the Worker Agent log using this command ID", commandID))
}

func commandFailurePayload(reason, technical string) json.RawMessage {
	payload, _ := json.Marshal(map[string]string{"reason": reason, "technical_message": technical})
	return payload
}
