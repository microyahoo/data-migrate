package api

import (
	"encoding/json"
	"fmt"
	"net/http"

	agentv1 "github.com/microyahoo/dataflux/gen/dataflux/agent/v1"
)

// Internal handoffs have no HTTP caller to display admission errors to. Keep
// them on the parent task instead of silently leaving it importing forever.
type manifestSplitResponse struct {
	server   *Server
	taskID   string
	delegate http.ResponseWriter
	status   int
	header   http.Header
}

func (w *manifestSplitResponse) Header() http.Header {
	if w.delegate != nil {
		return w.delegate.Header()
	}
	if w.header == nil {
		w.header = make(http.Header)
	}
	return w.header
}

func (w *manifestSplitResponse) WriteHeader(status int) {
	w.status = status
	if w.delegate != nil {
		w.delegate.WriteHeader(status)
	}
}

func (w *manifestSplitResponse) Write(data []byte) (int, error) {
	if w.status >= http.StatusBadRequest {
		var response struct {
			Error string `json:"error"`
		}
		if err := json.Unmarshal(data, &response); err != nil || response.Error == "" {
			response.Error = string(data)
		}
		w.server.failManifestImport(w.taskID, fmt.Errorf("admit manifest split: %s", response.Error))
	}
	if w.delegate != nil {
		return w.delegate.Write(data)
	}
	return len(data), nil
}

// Progress events are best-effort. The durable completion result is the final
// authority for which shards were published; never commit only an expected
// count and leave missing shards waiting forever. CreateManifestShard fences
// stale producer versions, cancellation and duplicate events.
func (s *Server) reconcileManifestShards(taskID, version string, shards []*agentv1.ManifestShard) error {
	var lines, bytes uint64
	for i, shard := range shards {
		if shard == nil || shard.Path == "" || shard.Lines == 0 {
			return fmt.Errorf("invalid manifest shard summary at index %d", i+1)
		}
		lines += shard.Lines
		bytes += shard.Bytes
		s.HandleManifestShardWritten(&agentv1.ManifestShardWritten{
			TaskId: taskID, ManifestVersion: version, ShardIndex: uint32(i + 1),
			Shard: shard, TotalLinesProcessed: lines, TotalBytesProcessed: bytes,
		})
	}
	if got := len(s.Store.ListShardsByTask(taskID)); got != len(shards) {
		return fmt.Errorf("manifest shard reconciliation incomplete: persisted=%d expected=%d", got, len(shards))
	}
	return nil
}
