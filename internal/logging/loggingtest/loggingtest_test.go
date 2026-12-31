package loggingtest_test

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/microyahoo/dataflux/internal/logging"
	"github.com/microyahoo/dataflux/internal/logging/loggingtest"
)

func TestNewCapturesAndRestoresAtCleanup(t *testing.T) {
	previous := logging.L()
	t.Run("inner", func(t *testing.T) {
		logger, observed := loggingtest.New(t)
		logger.Info("captured")
		require.Len(t, observed.All(), 1)
		require.Equal(t, "captured", observed.All()[0].Message)
	})
	require.Same(t, previous, logging.L())
}
