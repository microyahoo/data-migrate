package agent

import "testing"

func TestResolveServerEndpoint(t *testing.T) {
	tests := []struct {
		name    string
		address string
		target  string
		secure  bool
		wantErr bool
	}{
		{name: "in-cluster", address: "dataflux.dataflux.svc.cluster.local:9090", target: "dataflux.dataflux.svc.cluster.local:9090"},
		{name: "HTTPS default port", address: "https://dataflux.example.com", target: "dataflux.example.com:443", secure: true},
		{name: "HTTPS explicit port", address: "https://server.example:9443/", target: "server.example:9443", secure: true},
		{name: "HTTP", address: "http://127.0.0.1:9090", target: "127.0.0.1:9090"},
		{name: "reject path", address: "https://server.example/grpc", wantErr: true},
		{name: "reject query", address: "https://server.example?token=x", wantErr: true},
		{name: "reject scheme", address: "ftp://server.example", wantErr: true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			endpoint, err := ResolveServerEndpoint(test.address)
			if (err != nil) != test.wantErr {
				t.Fatalf("ResolveServerEndpoint() error=%v wantErr=%t", err, test.wantErr)
			}
			if err == nil && (endpoint.Target != test.target || endpoint.Secure != test.secure || endpoint.Credentials == nil) {
				t.Fatalf("unexpected endpoint: %+v", endpoint)
			}
		})
	}
}
