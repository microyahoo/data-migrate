package e2e

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestParseStructuredLogs(t *testing.T) {
	entries := parseStructuredLogs([]byte(`plain text line
{"msg":"rclone copy starting","files":3,"transfers":4,"attempt_id":"a"}
{broken json
`))
	require.Len(t, entries, 1)
	require.Equal(t, "rclone copy starting", entries[0].message())
	require.Equal(t, float64(3), entries[0].numberField("files"))
	require.Equal(t, "a", entries[0].stringField("attempt_id"))
}
