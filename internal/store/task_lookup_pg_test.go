package store

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestPostgresTaskLookupsPreserveErrors(t *testing.T) {
	storage := openIntegrationPG(t)
	lookups := []struct {
		name   string
		lookup func(context.Context, string) (bool, error)
	}{
		{name: "task", lookup: func(ctx context.Context, id string) (bool, error) {
			task, err := storage.LookupTask(ctx, id)
			return task != nil, err
		}},
		{name: "manifest", lookup: func(ctx context.Context, id string) (bool, error) {
			task, err := storage.LookupDiffManifestTask(ctx, id)
			return task != nil, err
		}},
	}
	identifier := fmt.Sprintf("missing-lookup-%d", time.Now().UnixNano())
	for _, lookup := range lookups {
		t.Run(lookup.name, func(t *testing.T) {
			found, err := lookup.lookup(context.Background(), identifier)
			require.NoError(t, err)
			require.False(t, found)
			ctx, cancel := context.WithCancel(context.Background())
			cancel()
			found, err = lookup.lookup(ctx, identifier)
			require.ErrorIs(t, err, context.Canceled)
			require.False(t, found)
			ctx, cancel = context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
			defer cancel()
			found, err = lookup.lookup(ctx, identifier)
			require.ErrorIs(t, err, context.DeadlineExceeded)
			require.False(t, found)
		})
	}
	storage.pool.Close()
	for _, lookup := range lookups {
		found, err := lookup.lookup(context.Background(), identifier)
		require.Error(t, err)
		require.False(t, found)
	}
}
