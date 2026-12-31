package agentserver

import (
	"io"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	agentv1 "github.com/microyahoo/dataflux/gen/dataflux/agent/v1"
)

// ManifestUploadReader opens an uploaded manifest the import registered for
// the requesting Worker. The returned channel is closed when the upload ends.
type ManifestUploadReader interface {
	OpenUploadedManifest(workerID, taskID, uploadID string) (io.ReaderAt, int64, <-chan struct{}, error)
}

// SetManifestUploads wires the upload registry served by FetchManifest.
func (s *Server) SetManifestUploads(reader ManifestUploadReader) { s.manifestUploads = reader }

const (
	fetchManifestChunkBytes = 1 << 20
	// fetchManifestBytesPerSecond paces the stream so a large fetch cannot
	// starve heartbeats on the shared HTTP/2 connection.
	fetchManifestBytesPerSecond = 64 << 20
)

// FetchManifest streams one uploaded manifest to the Worker that splits it.
// Only the primary serves it; only the session that owns the Worker and the
// upload may read it.
func (s *Server) FetchManifest(request *agentv1.FetchManifestRequest, stream agentv1.AgentControlService_FetchManifestServer) error {
	serverEpoch := s.epoch.Load()
	if serverEpoch == 0 {
		return status.Error(codes.Unavailable, "Server is standby")
	}
	if request.GetWorkerId() == "" || request.GetAgentEpoch() == "" ||
		request.GetTaskId() == "" || request.GetUploadId() == "" {
		return status.Error(codes.InvalidArgument, "worker_id, agent_epoch, task_id and upload_id are required")
	}
	s.mu.Lock()
	current := s.sessions[request.GetWorkerId()]
	s.mu.Unlock()
	if current == nil || current.agentEpoch != request.GetAgentEpoch() {
		return status.Error(codes.Unavailable, "control stream is not connected for worker")
	}
	if s.manifestUploads == nil {
		return status.Error(codes.Unavailable, "manifest uploads are not served by this Server")
	}
	reader, size, done, err := s.manifestUploads.OpenUploadedManifest(request.GetWorkerId(), request.GetTaskId(), request.GetUploadId())
	if err != nil {
		return status.Error(codes.NotFound, err.Error())
	}

	section := io.NewSectionReader(reader, 0, size)
	buf := make([]byte, fetchManifestChunkBytes)
	started := time.Now()
	var sent int64
	for {
		select {
		case <-done:
			return status.Error(codes.Canceled, "manifest upload ended")
		default:
		}
		n, readErr := section.Read(buf)
		if n > 0 {
			if s.epoch.Load() != serverEpoch {
				return status.Error(codes.Unavailable, "primary generation changed")
			}
			if err := stream.Send(&agentv1.FetchManifestResponse{Data: buf[:n]}); err != nil {
				return err
			}
			sent += int64(n)
			if expected := time.Duration(float64(sent) / float64(fetchManifestBytesPerSecond) * float64(time.Second)); expected > time.Since(started) {
				time.Sleep(expected - time.Since(started))
			}
		}
		if readErr == io.EOF {
			return nil
		}
		if readErr != nil {
			return status.Error(codes.Internal, readErr.Error())
		}
	}
}
