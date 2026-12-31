package agent

import (
	"crypto/tls"
	"fmt"
	"net"
	"net/url"
	"strings"

	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
)

type ServerEndpoint struct {
	Target      string
	Credentials credentials.TransportCredentials
	Secure      bool
}

// ResolveServerEndpoint accepts conventional URLs for bare-metal installs and
// raw host:port targets for trusted in-cluster deployments.
func ResolveServerEndpoint(address string) (ServerEndpoint, error) {
	address = strings.TrimSpace(address)
	if address == "" {
		return ServerEndpoint{}, fmt.Errorf("Server address is required")
	}
	if !strings.Contains(address, "://") {
		return ServerEndpoint{Target: address, Credentials: insecure.NewCredentials()}, nil
	}
	parsed, err := url.Parse(address)
	if err != nil {
		return ServerEndpoint{}, fmt.Errorf("parse Server URL: %w", err)
	}
	if parsed.Scheme != "http" && parsed.Scheme != "https" {
		return ServerEndpoint{}, fmt.Errorf("unsupported Server URL scheme %q", parsed.Scheme)
	}
	if parsed.User != nil || parsed.RawQuery != "" || parsed.Fragment != "" || (parsed.Path != "" && parsed.Path != "/") {
		return ServerEndpoint{}, fmt.Errorf("Server URL must not contain credentials, path, query, or fragment")
	}
	hostname := parsed.Hostname()
	if hostname == "" {
		return ServerEndpoint{}, fmt.Errorf("Server URL host is required")
	}
	port := parsed.Port()
	if port == "" {
		if parsed.Scheme == "https" {
			port = "443"
		} else {
			port = "80"
		}
	}
	target := net.JoinHostPort(hostname, port)
	if parsed.Scheme == "http" {
		return ServerEndpoint{Target: target, Credentials: insecure.NewCredentials()}, nil
	}
	return ServerEndpoint{
		Target: target,
		Credentials: credentials.NewTLS(&tls.Config{
			MinVersion: tls.VersionTLS12,
			ServerName: hostname,
		}),
		Secure: true,
	}, nil
}
