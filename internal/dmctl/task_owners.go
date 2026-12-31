package dmctl

import "strings"

const maxTaskOwners = 1000

func normalizeTaskOwners(owners []string) ([]string, error) {
	if len(owners) > maxTaskOwners {
		return nil, failure(2, "too_many_task_owners")
	}
	result := make([]string, 0, len(owners))
	seen := map[string]bool{}
	for _, owner := range owners {
		if strings.ContainsAny(owner, "\x00\r\n") {
			return nil, failure(2, "invalid_owner_filter")
		}
		owner = strings.TrimSpace(owner)
		if owner == "" {
			return nil, failure(2, "invalid_owner_filter")
		}
		if !seen[owner] {
			seen[owner] = true
			result = append(result, owner)
		}
	}
	return result, nil
}

func resolveTaskOwners(requested []string, page map[string]any) ([]string, error) {
	names := []string{}
	for _, owner := range requested {
		if !strings.HasPrefix(owner, "iam:") {
			names = append(names, owner)
		}
	}
	if len(names) == 0 {
		return requested, nil
	}
	facets, _ := page["facets"].(map[string]any)
	owners, ok := facets["owners"].([]any)
	if !ok {
		return nil, failure(6, "owner_names_unavailable")
	}
	result := append([]string{}, requested...)
	seen := map[string]bool{}
	for _, owner := range result {
		seen[owner] = true
	}
	for _, item := range owners {
		owner, ok := item.(map[string]any)
		value, hasValue := owner["value"].(string)
		label, _ := owner["label"].(string)
		if !ok || !hasValue || value == "" {
			return nil, failure(6, "owner_names_unavailable")
		}
		for _, name := range names {
			if !strings.EqualFold(name, strings.TrimSpace(label)) && !strings.EqualFold(name, value) {
				continue
			}
			if !seen[value] {
				if len(result) >= maxTaskOwners {
					return nil, failure(2, "too_many_task_owners")
				}
				seen[value] = true
				result = append(result, value)
			}
		}
	}
	return result, nil
}

func unmatchedOwnerNames(requested []string, page map[string]any) []string {
	facets, _ := page["facets"].(map[string]any)
	owners, _ := facets["owners"].([]any)
	var missing []string
	for _, name := range requested {
		if strings.HasPrefix(name, "iam:") {
			continue
		}
		found := false
		for _, item := range owners {
			owner, _ := item.(map[string]any)
			value, _ := owner["value"].(string)
			label, _ := owner["label"].(string)
			if strings.EqualFold(name, strings.TrimSpace(label)) || strings.EqualFold(name, value) {
				found = true
				break
			}
		}
		if !found {
			missing = append(missing, name)
		}
	}
	return missing
}

func taskOwnerName(task map[string]any, metadata any) string {
	if name := readableOwnerName(task["owner_display_name"]); name != "" {
		return name
	}
	facets, _ := metadata.(map[string]any)
	owners, _ := facets["owners"].([]any)
	for _, item := range owners {
		owner, _ := item.(map[string]any)
		if owner["value"] == task["owner"] {
			if name := readableOwnerName(owner["label"]); name != "" {
				return name
			}
		}
	}
	if name := readableOwnerName(task["owner"]); name != "" {
		return name
	}
	return "未知"
}

func readableOwnerName(value any) string {
	name, _ := value.(string)
	name = strings.TrimSpace(name)
	if strings.HasPrefix(name, "iam:") {
		return ""
	}
	return name
}
