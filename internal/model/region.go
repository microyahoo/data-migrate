package model

import (
	"regexp"
	"time"
)

// Region is a user-managed scheduling region. Built-in regions are defined by
// the API and are not persisted; this model stores custom additions only.
type Region struct {
	ID        string    `json:"id"`
	Code      string    `json:"code"`
	Name      string    `json:"name"`
	CreatedAt time.Time `json:"created_at"`
	UpdatedAt time.Time `json:"updated_at"`
}

// RegionCodePattern is the single authoritative format rule for region codes.
// The Server's region API and the Agent's startup validation both enforce it,
// so a region accepted locally is always representable on the Server.
var RegionCodePattern = regexp.MustCompile(`^[a-z0-9][a-z0-9._-]{0,63}$`)

// ValidRegionCode reports whether code is a syntactically valid region code.
func ValidRegionCode(code string) bool {
	return RegionCodePattern.MatchString(code)
}
