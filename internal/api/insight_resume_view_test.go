package api

import (
	"testing"

	"github.com/microyahoo/dataflux/internal/model"
)

// The detail view has to carry the resume outcome: the checkpoint is the only
// explanation for why a run did not redo work (or redid all of it), and the store
// columns are not visible to the page without this projection.
func TestInsightTaskViewCarriesResumeOutcome(t *testing.T) {
	task := &model.DiffManifestTask{
		ID: "diff_resume", Name: "resumed", Owner: "alice", Status: model.DiffManifestCompleted,
		AttrsLines: 3000000, AttrsRowsDone: 3000000,
		AttrsResumed: true, AttrsResumedRow: 2110000, AttrsResumeReason: "partial_missing",
	}
	view := manifestInsightView(task)
	if !view.AttrsResumed || view.AttrsResumedRow != 2110000 {
		t.Fatalf("resumed = %v from %d", view.AttrsResumed, view.AttrsResumedRow)
	}
	if view.AttrsResumeReason != "partial_missing" {
		t.Fatalf("reason = %q", view.AttrsResumeReason)
	}
}
