package dmctl

import (
	"context"
	"net/http"
	"strings"
	"time"

	"github.com/spf13/cobra"
)

var Version = "devel"

func (app *application) versionCommand(cmd *cobra.Command, _ []string) error {
	meta, _ := cmd.Flags().GetBool("meta")
	if meta {
		return app.moduleMetadata()
	}
	result := record{"version": Version}
	if app.jsonOutput {
		return app.emitJSON(result)
	}
	clientOnly, _ := cmd.Flags().GetBool("client-only")
	if clientOnly {
		return app.emit(result, "brief")
	}
	_, environment, client, err := app.target(cmd.Context())
	if err == nil {
		ctx, cancel := context.WithTimeout(cmd.Context(), 5*time.Second)
		defer cancel()
		var response struct {
			Version string `json:"version"`
		}
		if err := client.call(ctx, http.MethodGet, "/api/version", "", nil, 16<<10, &response); err == nil && strings.TrimSpace(response.Version) != "" {
			result["server_version"] = response.Version
			result["environment"] = environment
			result["server"] = client.server
		}
	}
	return app.emit(result, "brief")
}
