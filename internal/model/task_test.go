package model

import "testing"

// ManifestFileTotal is the authoritative file denominator only for a
// committed file_list manifest. dir_list counts directories in ManifestLines,
// an unsettled split has no final total, and insight tasks keep their own scan
// semantics.
func TestManifestFileTotal(t *testing.T) {
	for _, tc := range []struct {
		name string
		task Task
		want int64
		ok   bool
	}{
		{
			name: "committed file_list manifest",
			task: Task{ManifestMode: true, FilterType: FilterFileList, ManifestState: ManifestStateCommitted, ManifestLines: 1262581},
			want: 1262581,
			ok:   true,
		},
		{
			name: "dir_list lines count directories",
			task: Task{ManifestMode: true, FilterType: FilterDirList, ManifestState: ManifestStateCommitted, ManifestLines: 12},
		},
		{
			name: "listing split has no final total",
			task: Task{ManifestMode: true, FilterType: FilterFileList, ManifestState: ManifestStateListing, ManifestLines: 100},
		},
		{
			name: "reverted split is not authoritative",
			task: Task{ManifestMode: true, FilterType: FilterFileList, ManifestState: ManifestStateReverted, ManifestLines: 100},
		},
		{
			name: "zero lines",
			task: Task{ManifestMode: true, FilterType: FilterFileList, ManifestState: ManifestStateCommitted},
		},
		{
			name: "not a manifest task",
			task: Task{FilterType: FilterFileList, ManifestLines: 100},
		},
		{
			name: "insight keeps scan semantics",
			task: Task{TaskType: TaskTypeInsight, ManifestMode: true, FilterType: FilterFileList, ManifestState: ManifestStateCommitted, ManifestLines: 100},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, ok := tc.task.ManifestFileTotal()
			if ok != tc.ok || got != tc.want {
				t.Fatalf("ManifestFileTotal = (%d, %v), want (%d, %v)", got, ok, tc.want, tc.ok)
			}
		})
	}
}
