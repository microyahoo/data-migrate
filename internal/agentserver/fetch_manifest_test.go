package agentserver

import (
	"bytes"
	"context"
	"io"
	"sync"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	agentv1 "github.com/microyahoo/dataflux/gen/dataflux/agent/v1"
)

type fakeFetchStream struct {
	grpc.ServerStream
	ctx    context.Context
	mu     sync.Mutex
	chunks [][]byte
}

func (f *fakeFetchStream) Send(response *agentv1.FetchManifestResponse) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.chunks = append(f.chunks, append([]byte(nil), response.GetData()...))
	return nil
}

func (f *fakeFetchStream) Context() context.Context { return f.ctx }

type fakeUploads struct {
	data  []byte
	done  chan struct{}
	task  string
	work  string
	found bool
}

func (f *fakeUploads) OpenUploadedManifest(workerID, taskID, uploadID string) (io.ReaderAt, int64, <-chan struct{}, error) {
	if !f.found || workerID != f.work || taskID != f.task {
		return nil, 0, nil, status.Error(codes.NotFound, "no upload")
	}
	return bytes.NewReader(f.data), int64(len(f.data)), f.done, nil
}

func newFetchServer(epoch uint64) *Server {
	s := &Server{sessions: make(map[string]*session)}
	s.sessions["worker-1"] = &session{agentEpoch: "epoch-1"}
	s.epoch.Store(epoch)
	return s
}

func TestFetchManifestRejectsStandby(t *testing.T) {
	srv := newFetchServer(0)
	err := srv.FetchManifest(&agentv1.FetchManifestRequest{
		WorkerId: "worker-1", AgentEpoch: "epoch-1", TaskId: "task", UploadId: "upload",
	}, &fakeFetchStream{ctx: context.Background()})
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("standby fetch err = %v, want Unavailable", err)
	}
}

func TestFetchManifestRejectsStaleSession(t *testing.T) {
	srv := newFetchServer(1)
	srv.SetManifestUploads(&fakeUploads{found: true, work: "worker-1", task: "task", data: []byte("x"), done: make(chan struct{})})
	err := srv.FetchManifest(&agentv1.FetchManifestRequest{
		WorkerId: "worker-1", AgentEpoch: "other-epoch", TaskId: "task", UploadId: "upload",
	}, &fakeFetchStream{ctx: context.Background()})
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("stale session err = %v, want Unavailable", err)
	}
}

func TestFetchManifestStreamsUpload(t *testing.T) {
	srv := newFetchServer(1)
	data := bytes.Repeat([]byte("a"), 3*fetchManifestChunkBytes+17)
	done := make(chan struct{})
	srv.SetManifestUploads(&fakeUploads{found: true, work: "worker-1", task: "task", data: data, done: done})
	stream := &fakeFetchStream{ctx: context.Background()}
	err := srv.FetchManifest(&agentv1.FetchManifestRequest{
		WorkerId: "worker-1", AgentEpoch: "epoch-1", TaskId: "task", UploadId: "upload",
	}, stream)
	if err != nil {
		t.Fatal(err)
	}
	var got []byte
	for _, chunk := range stream.chunks {
		got = append(got, chunk...)
	}
	if !bytes.Equal(got, data) {
		t.Fatalf("streamed %d bytes, want %d", len(got), len(data))
	}
}

func TestFetchManifestStopsWhenUploadEnds(t *testing.T) {
	srv := newFetchServer(1)
	done := make(chan struct{})
	close(done)
	srv.SetManifestUploads(&fakeUploads{
		found: true, work: "worker-1", task: "task",
		data: bytes.Repeat([]byte("a"), 2*fetchManifestChunkBytes), done: done,
	})
	err := srv.FetchManifest(&agentv1.FetchManifestRequest{
		WorkerId: "worker-1", AgentEpoch: "epoch-1", TaskId: "task", UploadId: "upload",
	}, &fakeFetchStream{ctx: context.Background()})
	if status.Code(err) != codes.Canceled {
		t.Fatalf("ended upload err = %v, want Canceled", err)
	}
}
