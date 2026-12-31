package api

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"

	"github.com/microyahoo/dataflux/internal/model"
)

// A cross-region fallback is not an error, so the success path stays quiet. The
// fields below are what the failure logs carry, and they are the only way to
// tell a failed fallback from a failed same-region call.
func TestBrowseSelectionFieldsReportRegionFallback(t *testing.T) {
	fallback := encodeFields(t, &listWorkerSelection{
		Region: "tencent",
		Worker: &model.Worker{ID: "worker-b", Region: "volcengine"},
	})
	require.Equal(t, true, fallback["region_fallback"])
	require.Equal(t, "tencent", fallback["requested_region"])
	require.Equal(t, "volcengine", fallback["worker_region"])
	require.Equal(t, "worker-b", fallback["worker_id"])

	sameRegion := encodeFields(t, &listWorkerSelection{
		Region: "volcengine",
		Worker: &model.Worker{ID: "worker-b", Region: "volcengine"},
	})
	require.Equal(t, false, sameRegion["region_fallback"])

	// No requested region means the caller had no preference; that is not a
	// fallback even when the Worker sits in some region.
	unrequested := encodeFields(t, &listWorkerSelection{
		Worker: &model.Worker{ID: "worker-b", Region: "volcengine"},
	})
	require.Equal(t, false, unrequested["region_fallback"])
}

func TestBrowseSelectionFieldsTolerateMissingWorker(t *testing.T) {
	require.Nil(t, browseSelectionFields(nil))
	require.Nil(t, browseSelectionFields(&listWorkerSelection{Region: "tencent"}))
}

// encodeFields renders zap fields the way a JSON encoder would, so the assertion
// reads the values an operator would actually see in the log.
func encodeFields(t *testing.T, selection *listWorkerSelection) map[string]any {
	t.Helper()
	encoder := zapcore.NewMapObjectEncoder()
	for _, field := range browseSelectionFields(selection) {
		field.AddTo(encoder)
	}
	return encoder.Fields
}

// A same-region 404 is ordinary browsing and stays silent. A 404 from a
// fallback Worker is the shape a missing mount there takes, so it gets a line.
func TestLogBrowseNotFoundOnlyReportsFallback(t *testing.T) {
	core, observed := observer.New(zapcore.DebugLevel)
	server := &Server{lg: zap.New(core)}
	ctx := context.Background()

	server.logBrowseNotFound(ctx, "fs list-files", &listWorkerSelection{
		Region: "volcengine", Worker: &model.Worker{ID: "worker-a", Region: "volcengine"},
	})
	require.Empty(t, observed.FilterMessage("fs list-files: not found via cross-region fallback").All())

	server.logBrowseNotFound(ctx, "fs list-files", &listWorkerSelection{
		Region: "tencent", Worker: &model.Worker{ID: "worker-b", Region: "volcengine"},
	})
	lines := observed.FilterMessage("fs list-files: not found via cross-region fallback").All()
	require.Len(t, lines, 1)
	fields := lines[0].ContextMap()
	require.Equal(t, true, fields["region_fallback"])
	require.Equal(t, "tencent", fields["requested_region"])
	require.Equal(t, "volcengine", fields["worker_region"])
}
