package agent

import (
	"context"
	"fmt"
	"net"
	"strings"
	"testing"

	agentv1 "github.com/microyahoo/dataflux/gen/dataflux/agent/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
)

// The Server's publish guard can only protect what it sends. gRPC's client
// default receive limit is 4 MiB, so an Agent configured for a larger Server
// envelope limit must set MaxCallRecvMsgSize on the dial options or the
// over-limit command is rejected locally and the session drops.
func TestDialOptionsHonourMaxEnvelopeBytes(t *testing.T) {
	tests := []struct {
		name    string
		limit   int64
		wantErr bool
	}{
		{name: "default client limit rejects an over-limit message", limit: 0, wantErr: true},
		{name: "configured limit accepts it", limit: 16 << 20},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			lis := bufconn.Listen(1 << 20)
			server := grpc.NewServer(grpc.MaxSendMsgSize(16<<20), grpc.UnknownServiceHandler(
				func(_ any, stream grpc.ServerStream) error {
					return stream.SendMsg(overLimitEnvelope())
				},
			))
			go func() { _ = server.Serve(lis) }()
			defer server.Stop()

			client := &Client{cfg: ClientConfig{MaxEnvelopeBytes: tc.limit}}
			options := append(client.dialOptions(), grpc.WithContextDialer(
				func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) },
			))
			conn, err := grpc.NewClient("passthrough:///bufnet", options...)
			if err != nil {
				t.Fatal(err)
			}
			defer conn.Close()

			stream, err := conn.NewStream(context.Background(), &grpc.StreamDesc{ServerStreams: true}, "/test.S/Stream")
			if err != nil {
				t.Fatal(err)
			}
			err = stream.RecvMsg(&agentv1.Envelope{})
			if tc.wantErr {
				if status.Code(err) != codes.ResourceExhausted {
					t.Fatalf("RecvMsg error = %v, want ResourceExhausted", err)
				}
				return
			}
			if err != nil {
				t.Fatalf("RecvMsg with a raised limit: %v", err)
			}
		})
	}
}

func TestMaxEnvelopeBytesUsesEffectiveDefault(t *testing.T) {
	tests := []struct {
		name       string
		configured int64
		want       int64
	}{
		{name: "zero uses the gRPC default", configured: 0, want: defaultRecvEnvelopeBytes},
		{name: "negative uses the gRPC default", configured: -1, want: defaultRecvEnvelopeBytes},
		{name: "configured value wins", configured: 16 << 20, want: 16 << 20},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			client := &Client{cfg: ClientConfig{MaxEnvelopeBytes: tc.configured}}
			if got := client.maxEnvelopeBytes(); got != tc.want {
				t.Fatalf("maxEnvelopeBytes() = %d, want %d", got, tc.want)
			}
		})
	}
}

// The warning must use the effective limit: an explicit --max-envelope-bytes 0
// still leaves gRPC's 4 MiB default in force.
func TestReceiveLimitTooSmallUsesEffectiveLimit(t *testing.T) {
	if !receiveLimitTooSmall(8<<20, defaultRecvEnvelopeBytes) {
		t.Fatal("a Server limit above the 4 MiB default must warn")
	}
	if receiveLimitTooSmall(defaultRecvEnvelopeBytes, defaultRecvEnvelopeBytes) {
		t.Fatal("equal limits must not warn")
	}
	if receiveLimitTooSmall(0, defaultRecvEnvelopeBytes) {
		t.Fatal("an unadvertised limit must not warn")
	}
	if receiveLimitTooSmall(8<<20, 16<<20) {
		t.Fatal("a smaller advertised limit must not warn")
	}
}

func overLimitEnvelope() *agentv1.Envelope {
	paths := make([]string, 30_000)
	filler := strings.Repeat("p", 180)
	for i := range paths {
		paths[i] = fmt.Sprintf("d/%06d-%s.mp4", i, filler)
	}
	envelope := &agentv1.Envelope{
		MessageId: "over-limit",
		Payload: &agentv1.Envelope_Command{Command: &agentv1.Command{
			Action: &agentv1.Command_StartCopy{StartCopy: &agentv1.StartCopy{Paths: paths}},
		}},
	}
	if size := len(filler) * len(paths); size <= 4<<20 {
		panic(fmt.Sprintf("fixture is only %d bytes; it must exceed the 4 MiB default", size))
	}
	return envelope
}
