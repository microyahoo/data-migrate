package logging_test

import (
	"errors"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"go.uber.org/zap/zapcore"

	"github.com/microyahoo/dataflux/internal/logging"
)

type fakeCause struct{ text string }

func (c fakeCause) Error() string { return c.text }

func TestErrorStagePreservesCauseAndFirstStageWins(t *testing.T) {
	cause := fakeCause{text: "database unavailable"}
	err := logging.WithErrorStage("business_snapshot",
		errors.Join(cause, logging.WithErrorStage("queues", cause)))
	require.ErrorIs(t, err, cause)
	require.Equal(t, "queues", logging.StageOf(err))
	require.Equal(t, "business_snapshot", logging.StageOf(logging.WithErrorStage("business_snapshot", cause)))
	require.Nil(t, logging.WithErrorStage("unused", nil))
}

func TestErrRedactsCredentials(t *testing.T) {
	err := fakeCause{text: `connect https://user:secret@example.com/x access_key=AKIA123 token=abc&sig=zzz`}
	field := logging.Err(err)
	require.Contains(t, field.String, "[REDACTED]")
	require.NotContains(t, field.String, "secret")
	require.NotContains(t, field.String, "AKIA123")
}

func TestOptStringSkipsEmpty(t *testing.T) {
	require.Equal(t, "", logging.OptString("k", "").Key)
	require.Equal(t, "k", logging.OptString("k", "v").Key)
}

func TestWithErrorStageSanitizesStage(t *testing.T) {
	cause := fakeCause{text: "boom"}
	require.Equal(t, "", logging.StageOf(logging.WithErrorStage("bad stage!", cause)))
	require.Equal(t, "", logging.StageOf(logging.WithErrorStage(strings.Repeat("x", 129), cause)))
}

func TestErrNilReturnsSkip(t *testing.T) {
	require.Equal(t, zapcore.SkipType, logging.Err(nil).Type)
}
