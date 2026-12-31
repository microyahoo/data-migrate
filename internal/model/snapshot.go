package model

import "time"

// InsightSnapshot captures directory-level file/byte counts for a single
// insight task run, enabling historical trend analysis.
type InsightSnapshot struct {
	ID         string    `json:"id" doc:"Snapshot identifier."`
	TaskID     string    `json:"task_id" doc:"Insight task this snapshot belongs to."`
	ShardID    string    `json:"shard_id" doc:"Shard that produced the snapshot."`
	PathPrefix string    `json:"path_prefix" doc:"Directory the snapshot covers, relative to the source root. Empty means the root itself."`
	BytesDone  int64     `json:"bytes_done" doc:"Total bytes under that directory for this run."`
	FilesDone  int64     `json:"files_done" doc:"Total files under that directory for this run."`
	RunAt      time.Time `json:"run_at" doc:"Run this snapshot belongs to; use it to select a run in the history endpoint."`
	CreatedAt  time.Time `json:"created_at" doc:"When the snapshot row was written."`
}
