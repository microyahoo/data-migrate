package agent

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"time"

	"go.uber.org/zap"

	"github.com/microyahoo/dataflux/internal/logging"
)

type AdminServer struct {
	addr     string
	executor *Executor
	ready    func() bool
	server   *http.Server
}

func NewAdminServer(addr string, executor *Executor, ready ...func() bool) (*AdminServer, error) {
	if addr == "" || executor == nil {
		return nil, fmt.Errorf("admin address and executor are required")
	}
	admin := &AdminServer{addr: addr, executor: executor}
	if len(ready) > 0 {
		admin.ready = ready[0]
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"status":"ok"}`))
	})
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, _ *http.Request) {
		if invocation := os.Getenv("INVOCATION_ID"); invocation != "" {
			w.Header().Set("X-DataFlux-Invocation", invocation)
		}
		w.Header().Set("Content-Type", "application/json")
		if admin.ready != nil && !admin.ready() {
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte(`{"status":"disconnected"}`))
			return
		}
		_, _ = w.Write([]byte(`{"status":"ready"}`))
	})
	mux.HandleFunc("POST /drain", func(w http.ResponseWriter, _ *http.Request) {
		admin.executor.Drain()
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"draining": true})
	})
	mux.HandleFunc("GET /log-level", func(w http.ResponseWriter, _ *http.Request) {
		if !logging.Configured() {
			writeAdminError(w, http.StatusServiceUnavailable, logging.ErrNotConfigured.Error())
			return
		}
		writeAdminJSON(w, http.StatusOK, map[string]any{"level": logging.Level().String()})
	})
	mux.HandleFunc("PUT /log-level", func(w http.ResponseWriter, r *http.Request) {
		var request struct {
			Level string `json:"level"`
		}
		if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1024)).Decode(&request); err != nil {
			writeAdminError(w, http.StatusBadRequest, "decode log level request: "+err.Error())
			return
		}
		previous, err := logging.SetOperationalLevel(request.Level)
		if err != nil {
			status := http.StatusBadRequest
			if errors.Is(err, logging.ErrNotConfigured) {
				status = http.StatusServiceUnavailable
			}
			writeAdminError(w, status, err.Error())
			return
		}
		level := logging.Level()
		logging.L().Info("log level changed",
			zap.String("previous", previous.String()),
			zap.String("level", level.String()))
		writeAdminJSON(w, http.StatusOK, map[string]any{"previous": previous.String(), "level": level.String()})
	})
	admin.server = &http.Server{Addr: addr, Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	return admin, nil
}

func (s *AdminServer) SetMetricsHandler(handler http.Handler) {
	if handler == nil {
		return
	}
	if mux, ok := s.server.Handler.(*http.ServeMux); ok {
		mux.Handle("GET /metrics", handler)
	}
}

func (s *AdminServer) Run(ctx context.Context) error {
	errCh := make(chan error, 1)
	go func() { errCh <- s.server.ListenAndServe() }()
	select {
	case err := <-errCh:
		if err == http.ErrServerClosed {
			return nil
		}
		return err
	case <-ctx.Done():
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		return s.server.Shutdown(shutdownCtx)
	}
}

func (s *AdminServer) Handler() http.Handler { return s.server.Handler }

func writeAdminJSON(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body)
}

func writeAdminError(w http.ResponseWriter, status int, message string) {
	writeAdminJSON(w, status, map[string]string{"error": message})
}
