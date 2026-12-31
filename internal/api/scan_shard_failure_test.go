package api

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/scheduler"
	"github.com/microyahoo/dataflux/internal/store"
)

type scanShardFailureStore struct {
	store.Store
	calls  int
	failAt int
	err    error
}

func (memory *scanShardFailureStore) CreateShard(shard *model.Shard) error {
	memory.calls++
	if memory.calls == memory.failAt {
		return memory.err
	}
	return memory.Store.CreateShard(shard)
}

func TestScanShardFailureDoesNotSkipBatch(t *testing.T) {
	for _, kind := range []string{"directories", "files", "root_files"} {
		for _, failAt := range []int{1, 2} {
			t.Run(fmt.Sprintf("%s/fail_at_%d", kind, failAt), func(t *testing.T) {
				failure := &pgconn.PgError{Code: "40P01", Message: "deadlock detected"}
				base := store.NewMemory()
				memory := &scanShardFailureStore{Store: base, failAt: failAt, err: failure}
				task := &model.Task{ID: "scan-failure", SourceFS: "source:bucket", Status: model.TaskStatusRunning, FilterType: model.FilterDirList, FilterPaths: []string{"first", "second", "third"}, DirsPerShard: 1, FilesPerShard: 1}
				if kind == "files" {
					task.FilterType = model.FilterFileList
				}
				if kind == "root_files" {
					task.FilterPaths = nil
					if err := memory.CreateRemote(&model.Remote{ID: "source", Name: "source", Type: "s3", Params: map[string]string{dmRegionParamKey: "region-a"}}); err != nil {
						t.Fatal(err)
					}
					var requests atomic.Int32
					worker := newListWorkerServer(t, `{"list":[{"Name":"first","IsDir":false},{"Name":"second","IsDir":false},{"Name":"third","IsDir":false}]}`, &requests, nil)
					defer worker.Close()
					registerListWorker(t, base, "worker", "region-a", worker.URL)
				}
				if err := memory.CreateTask(task); err != nil {
					t.Fatal(err)
				}
				server := enableTestRCOperations(NewServer(memory, scheduler.New(memory), nil, nil, nil))
				summary, err := server.doScan(context.Background(), task)
				if !errors.Is(err, failure) || summary != nil {
					t.Fatalf("scan returned %v, %v instead of creation failure", summary, err)
				}
				persisted, ok := memory.GetTask(task.ID)
				if !ok || persisted.Status != model.TaskStatusFailed || !strings.Contains(persisted.LastError, "deadlock detected") {
					t.Fatalf("scan failure was not persisted: %+v", persisted)
				}
				if memory.calls != failAt || len(memory.ListShardsByTask(task.ID)) != failAt-1 {
					t.Fatalf("scan skipped failed batch and continued: %d calls", memory.calls)
				}
			})
		}
	}
}
