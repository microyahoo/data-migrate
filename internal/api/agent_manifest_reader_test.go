package api

import (
	"context"
	"io"
	"testing"
)

func TestAgentManifestReaderReadsDurableChunks(t *testing.T) {
	content := []byte("one\ntwo\nthree\n")
	reads := 0
	r := &agentManifestReader{
		ctx: context.Background(),
		read: func(_ context.Context, offset int64) ([]byte, int64, bool, error) {
			reads++
			if offset >= int64(len(content)) {
				return nil, offset, true, nil
			}
			end := offset + 4
			if end > int64(len(content)) {
				end = int64(len(content))
			}
			return content[offset:end], end, end == int64(len(content)), nil
		},
	}
	got, err := io.ReadAll(r)
	if err != nil {
		t.Fatalf("ReadAll: %v", err)
	}
	if string(got) != string(content) || reads < 3 {
		t.Fatalf("got %q in %d reads, want %q across multiple chunks", got, reads, content)
	}
}
