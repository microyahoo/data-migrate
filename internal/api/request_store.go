package api

import (
	"context"

	"github.com/microyahoo/dataflux/internal/logging"
	"github.com/microyahoo/dataflux/internal/model"
)

func (server *Server) lookupTask(ctx context.Context, id string) (*model.Task, error) {
	ctx = logging.WithLogContext(ctx, logging.LogContext{TaskID: id})
	if reader, ok := server.Store.(interface {
		LookupTask(context.Context, string) (*model.Task, error)
	}); ok {
		return reader.LookupTask(ctx, id)
	}
	task, found := server.getTask(ctx, id)
	if !found {
		return nil, nil
	}
	return task, nil
}

func (server *Server) lookupDiffManifestTask(ctx context.Context, id string) (*model.DiffManifestTask, error) {
	ctx = logging.WithLogContext(ctx, logging.LogContext{TaskID: id})
	if reader, ok := server.Store.(interface {
		LookupDiffManifestTask(context.Context, string) (*model.DiffManifestTask, error)
	}); ok {
		return reader.LookupDiffManifestTask(ctx, id)
	}
	task, found := server.Store.GetDiffManifestTask(id)
	if !found {
		return nil, nil
	}
	return task, nil
}

func (server *Server) getTask(ctx context.Context, id string) (*model.Task, bool) {
	if reader, ok := server.Store.(interface {
		GetTaskContext(context.Context, string) (*model.Task, bool)
	}); ok {
		return reader.GetTaskContext(logging.WithLogContext(ctx, logging.LogContext{TaskID: id}), id)
	}
	return server.Store.GetTask(id)
}

func (server *Server) getTaskSummary(ctx context.Context, id string) (*model.Task, bool) {
	if reader, ok := server.Store.(interface {
		GetTaskSummaryContext(context.Context, string) (*model.Task, bool)
	}); ok {
		return reader.GetTaskSummaryContext(logging.WithLogContext(ctx, logging.LogContext{TaskID: id}), id)
	}
	return server.Store.GetTaskSummary(id)
}

func (server *Server) getShard(ctx context.Context, id string) (*model.Shard, bool) {
	if reader, ok := server.Store.(interface {
		GetShardContext(context.Context, string) (*model.Shard, bool)
	}); ok {
		return reader.GetShardContext(logging.WithLogContext(ctx, logging.LogContext{ShardID: id}), id)
	}
	return server.Store.GetShard(id)
}

func (server *Server) getWorker(ctx context.Context, id string) (*model.Worker, bool) {
	if reader, ok := server.Store.(interface {
		GetWorkerContext(context.Context, string) (*model.Worker, bool)
	}); ok {
		return reader.GetWorkerContext(ctx, id)
	}
	return server.Store.GetWorker(id)
}

func (server *Server) getRemote(ctx context.Context, id string) (*model.Remote, bool) {
	if reader, ok := server.Store.(interface {
		GetRemoteContext(context.Context, string) (*model.Remote, bool)
	}); ok {
		return reader.GetRemoteContext(ctx, id)
	}
	return server.Store.GetRemote(id)
}
