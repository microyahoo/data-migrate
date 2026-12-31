package api

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"

	"go.uber.org/zap"

	"github.com/microyahoo/dataflux/internal/logging"
)

type logLevelView struct {
	Level string `json:"level"`
}

type logLevelChangeView struct {
	Previous string `json:"previous"`
	Level    string `json:"level"`
}

type logLevelRequest struct {
	Level string `json:"level"`
}

func (s *Server) handleGetLogLevel(w http.ResponseWriter, r *http.Request) {
	if _, ok := requireAdmin(w, r); !ok {
		return
	}
	if !logging.Configured() {
		writeError(w, http.StatusServiceUnavailable, logging.ErrNotConfigured)
		return
	}
	writeJSON(w, http.StatusOK, logLevelView{Level: logging.Level().String()})
}

func (s *Server) handlePutLogLevel(w http.ResponseWriter, r *http.Request) {
	if _, ok := requireAdmin(w, r); !ok {
		return
	}
	var request logLevelRequest
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1024)).Decode(&request); err != nil {
		writeError(w, http.StatusBadRequest, fmt.Errorf("decode log level request: %w", err))
		return
	}
	previous, err := logging.SetOperationalLevel(request.Level)
	if err != nil {
		status := http.StatusBadRequest
		if errors.Is(err, logging.ErrNotConfigured) {
			status = http.StatusServiceUnavailable
		}
		writeError(w, status, err)
		return
	}
	level := logging.Level()
	logging.L().Info("log level changed",
		zap.String("previous", previous.String()),
		zap.String("level", level.String()))
	writeJSON(w, http.StatusOK, logLevelChangeView{Previous: previous.String(), Level: level.String()})
}
