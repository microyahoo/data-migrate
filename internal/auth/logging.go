package auth

import (
	"context"
	"errors"
	"net"

	"github.com/microyahoo/dataflux/internal/logging"
	"go.uber.org/zap"
)

// logAuthFailure records one authentication/authorization failure. extra lets a
// caller add context it alone holds (for an IAM authorization denial: the
// action, the resource and who asked) without widening every other call site.
//
// status is the HTTP status this failure produces for the caller — 401 for a
// rejected bearer token, 403 for a denied permission, 302 for the OAuth
// redirect — not the IAM upstream status. upstream_status carries the upstream
// answer, and stays 0 when the denial came from a successful decision response
// rather than an HTTP error.
func logAuthFailure(ctx context.Context, stage string, status int, err error, extra ...zap.Field) {
	category := "authentication"
	upstreamStatus := 0
	var upstream *iamResponseError
	var network net.Error
	switch {
	case errors.Is(err, context.Canceled):
		category = "canceled"
	case errors.Is(err, context.DeadlineExceeded):
		category = "timeout"
	case errors.As(err, &upstream):
		category = "upstream_http"
		upstreamStatus = upstream.status
	case errors.As(err, &network):
		category = "network"
		if network.Timeout() {
			category = "timeout"
		}
	case errors.Is(err, errIAMDenied):
		category = "denied"
	}
	fields := []zap.Field{
		zap.String("stage", stage),
		zap.Int("status", status),
		zap.String("error_type", category),
		zap.Int("upstream_status", upstreamStatus),
	}
	logging.FromContext(ctx).Warn("auth failed", append(fields, extra...)...)
}
