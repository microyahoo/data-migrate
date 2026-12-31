package observability

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"testing"
	"time"

	agentv1 "github.com/microyahoo/dataflux/gen/dataflux/agent/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/stats"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/proto"
)

func TestGRPCMetricsBoundedConcurrentLifecycle(t *testing.T) {
	metrics := NewGRPCMetrics(&agentv1.AgentControlService_ServiceDesc)
	var workers sync.WaitGroup
	for index := 0; index < 40; index++ {
		workers.Add(1)
		go func(index int) {
			defer workers.Done()
			ctx := metrics.TagRPC(context.Background(), &stats.RPCTagInfo{FullMethodName: fmt.Sprintf("/private-service-%d/private-method", index)})
			metrics.HandleRPC(ctx, &stats.Begin{})
			metrics.HandleRPC(ctx, &stats.Begin{})
			metrics.HandleRPC(ctx, &stats.InPayload{Length: 12, WireLength: 17})
			metrics.HandleRPC(ctx, &stats.OutPayload{Length: 20, WireLength: 25})
			end := &stats.End{BeginTime: time.Now().Add(-time.Second), EndTime: time.Now(), Error: context.Canceled}
			metrics.HandleRPC(ctx, end)
			metrics.HandleRPC(ctx, end)
		}(index)
	}
	workers.Wait()
	labels := map[string]string{"service": "unknown", "method": "unknown", "rpc_type": "unknown"}
	if value := runtimeMetric(t, metrics, "dataflux_grpc_active", labels).GetGauge().GetValue(); value != 0 {
		t.Fatal(value)
	}
	labels["code"] = "Canceled"
	if value := runtimeMetric(t, metrics, "dataflux_grpc_completed_total", labels).GetCounter().GetValue(); value != 40 {
		t.Fatal(value)
	}
	for name, family := range runtimeFamilies(t, metrics) {
		if len(family.Metric) > 2 {
			t.Fatalf("unbounded %s: %d", name, len(family.Metric))
		}
	}
	clientCtx := metrics.TagRPC(context.Background(), &stats.RPCTagInfo{FullMethodName: agentv1.AgentControlService_Connect_FullMethodName})
	metrics.HandleRPC(clientCtx, &stats.Begin{Client: true})
	metrics.HandleRPC(clientCtx, &stats.End{Client: true})
}

type metricsAgentServer struct {
	agentv1.UnimplementedAgentControlServiceServer
}

func (server *metricsAgentServer) Connect(stream grpc.BidiStreamingServer[agentv1.ConnectRequest, agentv1.ConnectResponse]) error {
	for {
		request, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
		if request.GetEnvelope().GetMessageId() == "fail" {
			return status.Error(codes.Unavailable, "test rejection")
		}
		if err := stream.Send(&agentv1.ConnectResponse{Envelope: request.Envelope}); err != nil {
			return err
		}
	}
}

func TestGRPCMetricsRealStreamingTraffic(t *testing.T) {
	metrics := NewGRPCMetrics(&agentv1.AgentControlService_ServiceDesc)
	listener := bufconn.Listen(1 << 20)
	server := grpc.NewServer(grpc.StatsHandler(metrics))
	agentv1.RegisterAgentControlServiceServer(server, &metricsAgentServer{})
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(func() { server.Stop(); _ = listener.Close() })
	connection, err := grpc.NewClient("passthrough:///metrics-test", grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return listener.DialContext(ctx) }))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = connection.Close() })
	client := agentv1.NewAgentControlServiceClient(connection)
	labels := map[string]string{"service": "dataflux.agent.v1.AgentControlService", "method": "Connect", "rpc_type": "bidi_stream"}
	for _, outcome := range []string{"OK", "Canceled", "Unavailable"} {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		stream, err := client.Connect(ctx)
		if err != nil {
			cancel()
			t.Fatal(err)
		}
		request := &agentv1.ConnectRequest{Envelope: &agentv1.Envelope{WorkerId: "private-worker", MessageId: "hello"}}
		if outcome == "Unavailable" {
			request.Envelope.MessageId = "fail"
		}
		if err := stream.Send(request); err != nil {
			cancel()
			t.Fatal(err)
		}
		response, err := stream.Recv()
		if outcome == "Unavailable" {
			if status.Code(err) != codes.Unavailable {
				cancel()
				t.Fatal(err)
			}
		} else {
			if err != nil || !proto.Equal(request.Envelope, response.Envelope) {
				cancel()
				t.Fatal(response, err)
			}
			if value := runtimeMetric(t, metrics, "dataflux_grpc_active", labels).GetGauge().GetValue(); value != 1 {
				cancel()
				t.Fatal(value)
			}
			payloadLabels := map[string]string{"service": labels["service"], "method": "Connect", "rpc_type": "bidi_stream", "direction": "receive"}
			if value := runtimeMetric(t, metrics, "dataflux_grpc_message_bytes_total", payloadLabels).GetCounter().GetValue(); value < float64(proto.Size(request)) {
				cancel()
				t.Fatal(value)
			}
			if outcome == "OK" {
				if err := stream.CloseSend(); err != nil {
					cancel()
					t.Fatal(err)
				}
				if _, err := stream.Recv(); !errors.Is(err, io.EOF) {
					cancel()
					t.Fatal(err)
				}
			}
		}
		cancel()
		waitForTest(t, func() bool {
			return runtimeMetric(t, metrics, "dataflux_grpc_active", labels).GetGauge().GetValue() == 0
		})
		resultLabels := map[string]string{"service": labels["service"], "method": "Connect", "rpc_type": "bidi_stream", "code": outcome}
		if value := runtimeMetric(t, metrics, "dataflux_grpc_completed_total", resultLabels).GetCounter().GetValue(); value != 1 {
			t.Fatal(value)
		}
	}
	if value := runtimeMetric(t, metrics, "dataflux_grpc_connections", map[string]string{}).GetGauge().GetValue(); value != 1 {
		t.Fatal(value)
	}
	_ = connection.Close()
	waitForTest(t, func() bool {
		return runtimeMetric(t, metrics, "dataflux_grpc_connections", map[string]string{}).GetGauge().GetValue() == 0
	})
}
