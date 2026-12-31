package observability

import (
	"context"
	"errors"
	"sync/atomic"

	"github.com/prometheus/client_golang/prometheus"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/stats"
	"google.golang.org/grpc/status"
)

type GRPCMetrics struct {
	methods         map[string][]string
	started         *prometheus.CounterVec
	completed       *prometheus.CounterVec
	active          *prometheus.GaugeVec
	duration        *prometheus.HistogramVec
	messages        *prometheus.CounterVec
	bytes           *prometheus.CounterVec
	wireBytes       *prometheus.CounterVec
	connections     prometheus.Gauge
	connectionsSeen prometheus.Counter
}

type grpcObservationKey struct{}
type grpcObservation struct {
	labels  []string
	started atomic.Bool
	ended   atomic.Bool
}

func NewGRPCMetrics(services ...*grpc.ServiceDesc) *GRPCMetrics {
	labels := []string{"service", "method", "rpc_type"}
	resultLabels := []string{"service", "method", "rpc_type", "code"}
	messageLabels := []string{"service", "method", "rpc_type", "direction"}
	metrics := &GRPCMetrics{
		methods:   make(map[string][]string),
		started:   prometheus.NewCounterVec(prometheus.CounterOpts{Name: "dataflux_grpc_started_total", Help: "Server RPCs started, including long-lived streams."}, labels),
		completed: prometheus.NewCounterVec(prometheus.CounterOpts{Name: "dataflux_grpc_completed_total", Help: "Server RPCs ended by gRPC status; cancellation does not necessarily indicate a server failure."}, resultLabels),
		active:    prometheus.NewGaugeVec(prometheus.GaugeOpts{Name: "dataflux_grpc_active", Help: "Server RPCs or streams that have begun and not ended."}, labels),
		duration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name: "dataflux_grpc_duration_seconds", Help: "Entire RPC or stream lifetime, not per-message processing latency.",
			Buckets: []float64{0.005, 0.01, 0.05, 0.1, 0.5, 1, 5, 10, 30, 60, 300, 900, 3600},
		}, resultLabels),
		messages:        prometheus.NewCounterVec(prometheus.CounterOpts{Name: "dataflux_grpc_messages_total", Help: "Messages received or successfully sent by the server, including within active streams."}, messageLabels),
		bytes:           prometheus.NewCounterVec(prometheus.CounterOpts{Name: "dataflux_grpc_message_bytes_total", Help: "Uncompressed protobuf message bytes, excluding framing and transport headers."}, messageLabels),
		wireBytes:       prometheus.NewCounterVec(prometheus.CounterOpts{Name: "dataflux_grpc_wire_bytes_total", Help: "Compressed message bytes plus gRPC framing; excludes HTTP/2, TLS and TCP overhead."}, messageLabels),
		connections:     prometheus.NewGauge(prometheus.GaugeOpts{Name: "dataflux_grpc_connections", Help: "Active server gRPC transport connections, not Worker or RPC count."}),
		connectionsSeen: prometheus.NewCounter(prometheus.CounterOpts{Name: "dataflux_grpc_connections_total", Help: "Server gRPC transport connections opened."}),
	}
	for _, service := range services {
		for _, method := range service.Methods {
			metrics.methods["/"+service.ServiceName+"/"+method.MethodName] = []string{service.ServiceName, method.MethodName, "unary"}
		}
		for _, stream := range service.Streams {
			kind := "server_stream"
			if stream.ClientStreams && stream.ServerStreams {
				kind = "bidi_stream"
			} else if stream.ClientStreams {
				kind = "client_stream"
			}
			metrics.methods["/"+service.ServiceName+"/"+stream.StreamName] = []string{service.ServiceName, stream.StreamName, kind}
		}
	}
	return metrics
}

func (metrics *GRPCMetrics) collectors() []prometheus.Collector {
	return []prometheus.Collector{metrics.started, metrics.completed, metrics.active, metrics.duration, metrics.messages, metrics.bytes, metrics.wireBytes, metrics.connections, metrics.connectionsSeen}
}
func (metrics *GRPCMetrics) Describe(descriptors chan<- *prometheus.Desc) {
	for _, collector := range metrics.collectors() {
		collector.Describe(descriptors)
	}
}
func (metrics *GRPCMetrics) Collect(samples chan<- prometheus.Metric) {
	for _, collector := range metrics.collectors() {
		collector.Collect(samples)
	}
}
func (metrics *GRPCMetrics) TagRPC(ctx context.Context, info *stats.RPCTagInfo) context.Context {
	labels, exists := metrics.methods[info.FullMethodName]
	if !exists {
		labels = []string{"unknown", "unknown", "unknown"}
	}
	return context.WithValue(ctx, grpcObservationKey{}, &grpcObservation{labels: labels})
}
func (metrics *GRPCMetrics) HandleRPC(ctx context.Context, event stats.RPCStats) {
	if event.IsClient() {
		return
	}
	observation, ok := ctx.Value(grpcObservationKey{}).(*grpcObservation)
	if !ok {
		return
	}
	labels := observation.labels
	switch event := event.(type) {
	case *stats.Begin:
		if observation.started.CompareAndSwap(false, true) {
			metrics.started.WithLabelValues(labels...).Inc()
			metrics.active.WithLabelValues(labels...).Inc()
		}
	case *stats.End:
		if !observation.started.Load() || !observation.ended.CompareAndSwap(false, true) {
			return
		}
		code := status.Code(event.Error)
		if errors.Is(event.Error, context.Canceled) {
			code = codes.Canceled
		}
		if errors.Is(event.Error, context.DeadlineExceeded) {
			code = codes.DeadlineExceeded
		}
		if code > codes.Unauthenticated {
			code = codes.Unknown
		}
		resultLabels := append(append([]string(nil), labels...), code.String())
		metrics.completed.WithLabelValues(resultLabels...).Inc()
		elapsed := event.EndTime.Sub(event.BeginTime).Seconds()
		if !event.BeginTime.IsZero() && elapsed >= 0 {
			metrics.duration.WithLabelValues(resultLabels...).Observe(elapsed)
		}
		metrics.active.WithLabelValues(labels...).Dec()
	case *stats.InPayload:
		metrics.message(labels, "receive", event.Length, event.WireLength)
	case *stats.OutPayload:
		metrics.message(labels, "transmit", event.Length, event.WireLength)
	}
}
func (metrics *GRPCMetrics) message(labels []string, direction string, bytes, wireBytes int) {
	messageLabels := append(append([]string(nil), labels...), direction)
	metrics.messages.WithLabelValues(messageLabels...).Inc()
	if bytes >= 0 {
		metrics.bytes.WithLabelValues(messageLabels...).Add(float64(bytes))
	}
	if wireBytes >= 0 {
		metrics.wireBytes.WithLabelValues(messageLabels...).Add(float64(wireBytes))
	}
}
func (metrics *GRPCMetrics) TagConn(ctx context.Context, _ *stats.ConnTagInfo) context.Context {
	return ctx
}
func (metrics *GRPCMetrics) HandleConn(_ context.Context, event stats.ConnStats) {
	if event.IsClient() {
		return
	}
	switch event.(type) {
	case *stats.ConnBegin:
		metrics.connections.Inc()
		metrics.connectionsSeen.Inc()
	case *stats.ConnEnd:
		metrics.connections.Dec()
	}
}

var _ stats.Handler = (*GRPCMetrics)(nil)
