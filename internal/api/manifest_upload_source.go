package api

import (
	"fmt"
	"io"
	"os"
	"sync"
)

// manifestUploadSource is one in-flight uploaded manifest the Split Worker may
// fetch. The file is the import's open descriptor: the archive upload may
// unlink its path at any time, so it must never be reopened by name.
type manifestUploadSource struct {
	uploadID string
	taskID   string
	workerID string
	file     *os.File
	size     int64
	done     chan struct{}
	once     sync.Once
}

// markDone ends any in-flight fetch. The import calls it before its deferred
// descriptor close so the stream cannot read a closed file.
func (s *manifestUploadSource) markDone() { s.once.Do(func() { close(s.done) }) }

// registerManifestUploadSource makes the upload fetchable by its Split Worker.
func (s *Server) registerManifestUploadSource(src *manifestUploadSource) error {
	if _, loaded := s.manifestUploadSources.LoadOrStore(src.uploadID, src); loaded {
		return fmt.Errorf("manifest upload %s is already registered", src.uploadID)
	}
	return nil
}

func (s *Server) unregisterManifestUploadSource(uploadID string) {
	if value, ok := s.manifestUploadSources.LoadAndDelete(uploadID); ok {
		value.(*manifestUploadSource).markDone()
	}
}

// OpenUploadedManifest serves the FetchManifest RPC. It rejects a request that
// names a different task or Worker than the one the upload was registered for.
func (s *Server) OpenUploadedManifest(workerID, taskID, uploadID string) (io.ReaderAt, int64, <-chan struct{}, error) {
	value, ok := s.manifestUploadSources.Load(uploadID)
	if !ok {
		return nil, 0, nil, fmt.Errorf("manifest upload %s is not available", uploadID)
	}
	src := value.(*manifestUploadSource)
	if src.taskID != taskID || src.workerID != workerID {
		return nil, 0, nil, fmt.Errorf("manifest upload %s does not belong to this Worker and task", uploadID)
	}
	return src.file, src.size, src.done, nil
}
