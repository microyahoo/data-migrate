package agentcontract

import "regexp"

var releaseTag = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9._+-]{0,127}$`)

// ReleaseTag accepts a single bounded release identifier from latest/VERSION.
// The publisher may emit a commit hash when HEAD has no tag.
func ReleaseTag(tag string) string {
	if !releaseTag.MatchString(tag) {
		return ""
	}
	return tag
}
