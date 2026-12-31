package observability

import (
	"bufio"
	"context"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"go.uber.org/zap"

	"github.com/microyahoo/dataflux/internal/logging"
)

type HTTPMetrics struct {
	apiInFlight    atomic.Int64
	requests       *prometheus.CounterVec
	responseErrors *prometheus.CounterVec
	duration       *prometheus.HistogramVec
	inFlight       *prometheus.GaugeVec
	logger         *zap.Logger
}

// logger defaults to logging.L(); construct metrics after logging.Setup and
// override this field in tests instead of swapping the global logger.
func NewHTTPMetrics() *HTTPMetrics {
	labels := []string{"method", "route", "request_kind", "status_code"}
	return &HTTPMetrics{
		logger: logging.L(),
		requests: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "dataflux_http_requests_total",
			Help: "Completed HTTP handlers including authentication and readiness rejections; aborted means a panic, not an HTTP response code.",
		}, labels),
		responseErrors: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "dataflux_http_response_errors_total",
			Help: "HTTP handlers with a response write, copy, flush or encoding failure, counted once per request without changing the sent status code.",
		}, []string{"method", "route", "request_kind", "stage", "error_type"}),
		duration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "dataflux_http_request_duration_seconds",
			Help:    "HTTP handler duration including authentication, readiness checks and response writes; streaming and transfer requests have separate request_kind values.",
			Buckets: []float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60},
		}, labels),
		inFlight: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "dataflux_http_requests_in_flight",
			Help: "HTTP handlers currently executing, including requests awaiting authentication and open streams.",
		}, []string{"method", "route", "request_kind"}),
	}
}

func (metrics *HTTPMetrics) Describe(descriptors chan<- *prometheus.Desc) {
	metrics.requests.Describe(descriptors)
	metrics.responseErrors.Describe(descriptors)
	metrics.duration.Describe(descriptors)
	metrics.inFlight.Describe(descriptors)
}

func (metrics *HTTPMetrics) Collect(samples chan<- prometheus.Metric) {
	metrics.requests.Collect(samples)
	metrics.responseErrors.Collect(samples)
	metrics.duration.Collect(samples)
	metrics.inFlight.Collect(samples)
}

func (metrics *HTTPMetrics) Wrap(mux *http.ServeMux, next http.Handler) http.Handler {
	return http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		started := time.Now()
		method := httpMetricMethod(request.Method)
		route := httpMetricRoute(mux, request)
		kind := httpRequestKind(route, request)
		fields := logging.LogContext{RequestID: uuid.NewString()}
		segments := strings.Split(strings.Trim(request.URL.EscapedPath(), "/"), "/")
		if len(segments) >= 3 {
			identifier, _ := url.PathUnescape(segments[2])
			if strings.HasPrefix(route, "/api/tasks/{id}") {
				fields.TaskID = identifier
			} else if strings.HasPrefix(route, "/api/shards/{id}") {
				fields.ShardID = identifier
			}
		}
		if len(segments) >= 4 && (strings.HasPrefix(route, "/api/insight/tasks/{id}") ||
			strings.HasPrefix(route, "/api/insight/manifests/{id}") || strings.HasPrefix(route, "/api/admin/diff-manifests/{id}")) {
			fields.TaskID, _ = url.PathUnescape(segments[3])
		}
		state := &requestLogState{}
		ctx := context.WithValue(logging.WithLogContext(request.Context(), fields), requestStateKey{}, state)
		request = request.WithContext(ctx)
		writer.Header().Set("X-Request-ID", fields.RequestID)
		inFlight := metrics.inFlight.WithLabelValues(method, route, kind)
		inFlight.Inc()
		if kind == "api" {
			metrics.apiInFlight.Add(1)
			defer metrics.apiInFlight.Add(-1)
		}
		response := &httpResponseObservation{ResponseWriter: writer, requestContext: ctx}
		completed := false
		defer func() {
			inFlight.Dec()
			status := strconv.Itoa(response.status)
			switch {
			case !completed:
				status = "aborted"
			case response.hijacked && response.status == 0:
				status = "hijacked"
			case response.status == 0:
				status = "200"
			}
			metrics.requests.WithLabelValues(method, route, kind, status).Inc()
			metrics.duration.WithLabelValues(method, route, kind, status).Observe(time.Since(started).Seconds())
			state.mu.Lock()
			failure, expected := state.failure, state.expected
			state.mu.Unlock()
			responseFailed := response.responseFailure != nil
			if responseFailed || kind != "probe" && !expected && (!completed || response.status >= 500) {
				details := describeError(failure)
				if responseFailed {
					details = describeError(response.responseFailure)
					details.stage = response.failureStage
					metrics.responseErrors.WithLabelValues(method, route, kind, details.stage, details.category).Inc()
				}
				fields := logging.LogContextFrom(ctx)
				metrics.logger.Error("http request failed", append([]zap.Field{
					logging.OptString("request_id", fields.RequestID),
					zap.String("method", method),
					zap.String("route", route),
					zap.String("status", status),
					zap.Bool("response_failed", responseFailed),
					zap.Float64("duration_ms", float64(time.Since(started))/float64(time.Millisecond)),
					logging.OptString("task_id", fields.TaskID),
					logging.OptString("shard_id", fields.ShardID),
				}, errorFields(details)...)...)
			}
		}()
		next.ServeHTTP(response.wrap(), request)
		completed = true
	})
}

func httpMetricMethod(method string) string {
	switch method {
	case http.MethodGet, http.MethodHead, http.MethodPost, http.MethodPut, http.MethodDelete,
		http.MethodPatch, http.MethodOptions, http.MethodConnect, http.MethodTrace:
		return method
	default:
		return "OTHER"
	}
}

func httpMetricRoute(mux *http.ServeMux, request *http.Request) string {
	if request.Method == http.MethodConnect {
		return "__unmatched__"
	}
	_, pattern := mux.Handler(request)
	if _, path, found := strings.Cut(pattern, " "); found {
		pattern = path
	}
	if index := strings.IndexByte(pattern, '/'); index >= 0 {
		pattern = pattern[index:]
	}
	if pattern == "" || (pattern == "/" && request.URL.Path != "/") {
		return "__unmatched__"
	}
	return pattern
}

func httpRequestKind(route string, request *http.Request) string {
	switch route {
	case "/healthz", "/readyz":
		return "probe"
	case "/api/events":
		if request.URL.Query().Get("probe") == "1" {
			return "probe"
		}
		return "stream"
	case "/api/tasks/{id}/paths-file", "/api/tasks/{id}/insight/export.csv":
		return "transfer"
	case "/static/":
		return "static"
	default:
		if strings.HasPrefix(route, "/api/") || (route == "__unmatched__" && strings.HasPrefix(request.URL.Path, "/api/")) {
			return "api"
		}
		return "other"
	}
}

type httpResponseObservation struct {
	http.ResponseWriter
	status          int
	hijacked        bool
	requestContext  context.Context
	responseFailure error
	failureStage    string
}

func (response *httpResponseObservation) RecordError(err error) {
	if response.requestContext != nil {
		RecordRequestError(response.requestContext, err)
	}
}

func (response *httpResponseObservation) RecordEncodingError(err error) {
	response.recordFailure("response_encode", err)
}

func (response *httpResponseObservation) recordFailure(stage string, err error) {
	if err != nil && response.responseFailure == nil {
		response.responseFailure, response.failureStage = err, stage
	}
}

func (response *httpResponseObservation) Unwrap() http.ResponseWriter {
	return response.ResponseWriter
}

func (response *httpResponseObservation) WriteHeader(status int) {
	response.ResponseWriter.WriteHeader(status)
	if response.status == 0 && (status >= 200 || status == http.StatusSwitchingProtocols) {
		response.status = status
	}
}

func (response *httpResponseObservation) Write(data []byte) (int, error) {
	if response.status == 0 && !response.hijacked {
		response.WriteHeader(http.StatusOK)
	}
	written, err := response.ResponseWriter.Write(data)
	if err == nil && written < len(data) {
		err = io.ErrShortWrite
	}
	response.recordFailure("response_write", err)
	return written, err
}

func (response *httpResponseObservation) ReadFrom(reader io.Reader) (int64, error) {
	if response.status == 0 && !response.hijacked {
		response.WriteHeader(http.StatusOK)
	}
	if target, ok := response.ResponseWriter.(io.ReaderFrom); ok {
		written, err := target.ReadFrom(reader)
		response.recordFailure("response_copy", err)
		return written, err
	}
	written, err := io.Copy(struct{ io.Writer }{response.ResponseWriter}, reader)
	response.recordFailure("response_copy", err)
	return written, err
}

type httpFlusher struct{ *httpResponseObservation }

func (response httpFlusher) Flush() {
	_ = response.FlushError()
}

func (response httpFlusher) FlushError() error {
	if response.status == 0 && !response.hijacked {
		response.WriteHeader(http.StatusOK)
	}
	err := http.NewResponseController(response.ResponseWriter).Flush()
	response.recordFailure("response_flush", err)
	return err
}

type httpHijacker struct{ *httpResponseObservation }

func (response httpHijacker) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	connection, buffer, err := response.ResponseWriter.(http.Hijacker).Hijack()
	if err == nil {
		response.hijacked = true
	}
	return connection, buffer, err
}

func (response *httpResponseObservation) wrap() http.ResponseWriter {
	_, canFlush := response.ResponseWriter.(http.Flusher)
	hijacker, canHijack := response.ResponseWriter.(http.Hijacker)
	pusher, canPush := response.ResponseWriter.(http.Pusher)
	if canHijack {
		hijacker = httpHijacker{response}
	}
	switch {
	case canFlush && canHijack && canPush:
		return struct {
			*httpResponseObservation
			httpFlusher
			http.Hijacker
			http.Pusher
		}{response, httpFlusher{response}, hijacker, pusher}
	case canFlush && canHijack:
		return struct {
			*httpResponseObservation
			httpFlusher
			http.Hijacker
		}{response, httpFlusher{response}, hijacker}
	case canFlush && canPush:
		return struct {
			*httpResponseObservation
			httpFlusher
			http.Pusher
		}{response, httpFlusher{response}, pusher}
	case canHijack && canPush:
		return struct {
			*httpResponseObservation
			http.Hijacker
			http.Pusher
		}{response, hijacker, pusher}
	case canFlush:
		return httpFlusher{response}
	case canHijack:
		return httpHijacker{response}
	case canPush:
		return struct {
			*httpResponseObservation
			http.Pusher
		}{response, pusher}
	default:
		return response
	}
}

func (exporter *Exporter) InstrumentHTTP(mux *http.ServeMux, next http.Handler) http.Handler {
	return exporter.httpMetrics.Wrap(mux, next)
}
