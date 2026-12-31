package logging_test

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/microyahoo/dataflux/internal/logging"
)

func TestGlobalLoggerDefaultsToNop(t *testing.T) {
	restore := logging.SetLogger(logging.L())
	defer restore()
	require.NotNil(t, logging.L())
	require.False(t, logging.Configured())
}
