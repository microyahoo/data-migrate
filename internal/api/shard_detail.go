package api

import (
	"context"
	"net/http"

	"github.com/microyahoo/dataflux/internal/errtext"
)

type getShardInput struct {
	ID    string `path:"id"`
	Share string `query:"share"`
}

type shardDetailOutput struct {
	Body shardView
}

func (s *Server) humaGetShard(ctx context.Context, in *getShardInput) (*shardDetailOutput, error) {
	shard, found := s.Store.GetShard(in.ID)
	if !found {
		return nil, &apiError{status: http.StatusNotFound, Message: "shard not found"}
	}
	task, _, _, err := s.loadTaskForReadCtx(ctx, shard.TaskID, in.Share)
	if err != nil {
		return nil, err
	}
	view := *shard
	view.Paths = nil
	view.Dirs = nil
	view.LastError = errtext.Redact(view.LastError)
	view.ErrorDetail = sanitizeErrorMap(view.ErrorDetail)
	return &shardDetailOutput{Body: shardView{Shard: &view, FullPath: s.shardFullPath(task, shard), DestFullPath: s.shardDestFullPath(task, shard)}}, nil
}
