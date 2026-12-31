package api

import (
	"testing"

	"github.com/microyahoo/dataflux/internal/model"
)

func TestBusinessExecutionComplete(t *testing.T) {
	for _, test := range []struct {
		name     string
		task     model.Task
		phase    string
		shards   int64
		files    int64
		complete bool
	}{
		{"partial file list", model.Task{FilterType: model.FilterFileList, FilterPathsCount: 2, FilesPerShard: 1}, "running", 1, 1, false},
		{"inflated first shard", model.Task{FilterType: model.FilterFileList, FilterPathsCount: 2, FilesPerShard: 1}, "running", 1, 2, false},
		{"incomplete file coverage", model.Task{FilterType: model.FilterFileList, FilterPathsCount: 3, FilesPerShard: 2}, "running", 2, 2, false},
		{"complete file list", model.Task{FilterType: model.FilterFileList, FilterPathsCount: 3, FilesPerShard: 2}, "running", 2, 3, true},
		{"default batch size", model.Task{FilterType: model.FilterFileList, FilterPathsCount: defaultFilesPerShard + 1}, "running", 2, defaultFilesPerShard + 1, true},
		{"empty file list", model.Task{FilterType: model.FilterFileList}, "running", 0, 0, false},
		{"directory scan", model.Task{FilterType: model.FilterDirList, FilterPathsCount: 2, DirsPerShard: 1}, "running", 2, 100, false},
		{"uncommitted manifest", model.Task{ManifestMode: true}, "running", 1, 1, false},
		{"importing manifest", model.Task{ManifestMode: true, ManifestShards: 2}, "importing", 2, 2, false},
		{"partial manifest", model.Task{ManifestMode: true, ManifestShards: 2}, "running", 1, 1, false},
		{"complete manifest", model.Task{ManifestMode: true, ManifestShards: 2}, "running", 2, 2, true},
		{"retry subset", model.Task{FilterType: model.FilterFileList, FilterPathsCount: 2, FilesPerShard: 1}, "running", 1, 1, false},
		// batchPaths split one count batch into three by bytes.
		{"byte-split default batch", model.Task{FilterType: model.FilterFileList, FilterPathsCount: 30000}, "running", 3, 30000, true},
		{"more shards than paths", model.Task{FilterType: model.FilterFileList, FilterPathsCount: 2, FilesPerShard: 1}, "running", 3, 2, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			if actual := businessExecutionComplete(&test.task, test.phase, test.shards, test.files); actual != test.complete {
				t.Fatalf("complete=%v want %v", actual, test.complete)
			}
		})
	}
}
