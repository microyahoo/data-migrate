package model

// TaskTransferTotal sums one task's finished runs in task_runs.
type TaskTransferTotal struct {
	Runs  int64
	Bytes int64
	Files int64
}
