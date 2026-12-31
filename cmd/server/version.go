package main

import (
	"encoding/json"
	"net/http"
	"strings"
)

func registerVersionRoute(mux *http.ServeMux, version string) {
	version = strings.TrimSpace(version)
	if version == "" {
		version = "dev"
	}
	mux.HandleFunc("GET /api/version", func(writer http.ResponseWriter, _ *http.Request) {
		writer.Header().Set("Content-Type", "application/json")
		writer.Header().Set("Cache-Control", "no-store")
		json.NewEncoder(writer).Encode(map[string]string{"version": version})
	})
}
