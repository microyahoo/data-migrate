package api

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"

	"github.com/microyahoo/dataflux/internal/logging"
	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/scheduler"
	"github.com/microyahoo/dataflux/internal/store"
)

// TestServerWithoutLoggerIsSilentBeforeSetup pins the pre-Setup fallback: in
// tests, NewServer without WithLogger uses Nop and never emits to the
// process-wide observer. After logging.Setup, the constructor requires an
// injected logger and panics instead of going silent.
func TestServerWithoutLoggerIsSilentBeforeSetup(t *testing.T) {
	core, observed := observer.New(zapcore.DebugLevel)
	restore := logging.SetLogger(zap.New(core))
	t.Cleanup(restore)

	st := store.NewMemory()
	srv := NewServer(st, scheduler.New(st), nil, nil, nil)
	require.NoError(t, st.CreateTask(&model.Task{
		ID: "task-silent", Status: model.TaskStatusImporting, ManifestMode: true,
		FilterType: model.FilterFileList, FilesPerShard: 10,
	}))

	// A log call the production path would emit through the injected logger.
	srv.logCtx(context.Background()).Warn("must not reach the global observer")
	// A real path that logs on failure: failing an unknown task.
	srv.failManifestImportEpoch("missing-task", nil, errManifestImport)

	require.Empty(t, observed.All(), "a Server built without WithLogger must stay silent")
}
