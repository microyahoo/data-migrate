package api

import (
	"net/http"
	"sort"
	"strings"

	"github.com/microyahoo/dataflux/internal/store"
)

// userItem is one entry in the admin user picker directory.
type userItem struct {
	Username    string `json:"username"`
	DisplayName string `json:"display_name,omitempty"`
}

// userDirectoryResponse is the response body of GET /api/users.
type userDirectoryResponse struct {
	Items []userItem `json:"items"`
}

// handleListUsers returns the task-creator directory, so the remote form can
// autocomplete the allowed-users whitelist and flag entries that nobody has
// used before.
//
// The source is the same one the task list's 创建者 filter uses: the distinct
// owners recorded on tasks. That is deliberately NOT the session store — a
// session-derived list only covers whoever happens to be logged in right now,
// while the task table covers everyone who ever created work here and survives
// restarts.
//
// Admin-only: the directory exists purely to configure the whitelist.
func (s *Server) handleListUsers(w http.ResponseWriter, r *http.Request) {
	if _, ok := requireAdmin(w, r); !ok {
		return
	}
	owners, err := s.Store.ListTaskOwners(r.Context())
	if err != nil {
		writeError(w, http.StatusInternalServerError, err)
		return
	}
	items := taskOwnersToUsers(owners)

	if q := strings.ToLower(strings.TrimSpace(r.URL.Query().Get("q"))); q != "" {
		filtered := make([]userItem, 0, len(items))
		for _, item := range items {
			if strings.Contains(item.Username, q) || strings.Contains(strings.ToLower(item.DisplayName), q) {
				filtered = append(filtered, item)
			}
		}
		items = filtered
	}
	writeJSON(w, http.StatusOK, userDirectoryResponse{Items: items})
}

// taskOwnersToUsers maps owner facets to whitelist candidates.
//
// Owner keys are IAM ownership IDs ("iam:<sub>") for IAM users and plain
// usernames for legacy rows, but the whitelist compares against lowercase IAM
// usernames. The display name carried on the task is the same value the
// 创建者 filter renders, so it is the label we surface; a legacy username owner
// additionally contributes its own key. Deduplicated case-insensitively and
// sorted by username so the picker is stable.
func taskOwnersToUsers(owners []store.TaskFacet) []userItem {
	seen := make(map[string]struct{}, len(owners))
	items := make([]userItem, 0, len(owners))
	add := func(username, displayName string) {
		username = strings.ToLower(strings.TrimSpace(username))
		if username == "" {
			return
		}
		if _, dup := seen[username]; dup {
			return
		}
		seen[username] = struct{}{}
		items = append(items, userItem{Username: username, DisplayName: displayName})
	}
	for _, owner := range owners {
		label := strings.TrimSpace(owner.Label)
		if label == "" || label == owner.Value {
			label = ""
		}
		// Legacy rows store the username directly in owner.
		if !strings.HasPrefix(owner.Value, "iam:") {
			add(owner.Value, label)
			continue
		}
		// IAM rows only carry the opaque subject plus a display name.
		add(label, label)
	}
	sort.Slice(items, func(i, j int) bool { return items[i].Username < items[j].Username })
	return items
}
