//go:build linux || darwin

package main

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	serverapi "github.com/microyahoo/dataflux/internal/api"
	"github.com/microyahoo/dataflux/internal/auth"
	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/scheduler"
	"github.com/microyahoo/dataflux/internal/store"
)

func TestBrokenPipeProcess(testContext *testing.T) {
	if os.Getenv("DMCTL_TEST_MAIN") == "1" {
		certificate, err := os.ReadFile(os.Getenv("DMCTL_TEST_CERT"))
		if err != nil {
			testContext.Fatal(err)
		}
		roots := x509.NewCertPool()
		if !roots.AppendCertsFromPEM(certificate) {
			testContext.Fatal("invalid fixture certificate")
		}
		x509.SetFallbackRoots(roots)
		separator := slices.Index(os.Args, "--")
		if separator < 0 {
			testContext.Fatal("missing CLI arguments")
		}
		os.Args = append([]string{"dmctl"}, os.Args[separator+1:]...)
		main()
		return
	}

	memory := store.NewMemory()
	router := serverapi.NewServer(memory, scheduler.New(memory), nil, nil, nil).Routes()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	sessions := auth.NewMemorySessions(ctx)
	token, err := sessions.Create(ctx, &auth.User{Provider: "iam", Username: "fixture-admin", IsAdmin: true}, time.Hour)
	if err != nil {
		testContext.Fatal(err)
	}
	iam, err := auth.NewIAMClient(auth.IAMConfig{Issuer: "https://iam.invalid", ClientID: "fixture", ClientSecret: "fixture", TenantName: "fixture", TenantID: "fixture"})
	if err != nil {
		testContext.Fatal(err)
	}
	guarded := auth.NewGuard(sessions, iam, time.Hour, false, false).Middleware(router)
	var calls atomic.Int32
	proxyURL, certificateFile := processAPIProxy(testContext, http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		calls.Add(1)
		if request.Header.Get("Authorization") != "Bearer fixture-token" {
			testContext.Error("missing fixture token")
			writer.WriteHeader(http.StatusUnauthorized)
			return
		}
		request.AddCookie(&http.Cookie{Name: auth.SessionCookie, Value: token})
		guarded.ServeHTTP(writer, request)
	}))
	for _, scenario := range []struct {
		name, stdout, stderr, message string
		args                          []string
		status                        int
		mutated                       bool
		requests                      int32
	}{
		{"success", "capture", "capture", "", []string{"workers", "disable", "--worker-id", "worker-pipe", "--yes"}, 0, true, 1},
		{"stdout-closed", "closed", "capture", "write_succeeded_output_failed_do_not_retry", []string{"workers", "disable", "--worker-id", "worker-pipe", "--yes"}, 8, true, 1},
		{"stderr-closed-after-write", "readonly", "closed", "", []string{"workers", "disable", "--worker-id", "worker-pipe", "--yes"}, 8, true, 1},
		{"both-closed", "closed", "closed", "", []string{"workers", "disable", "--worker-id", "worker-pipe", "--yes"}, 8, true, 1},
		{"read-output-failed", "closed", "capture", "output_failed", []string{"workers", "detail", "--worker-id", "worker-pipe"}, 6, false, 1},
		{"stderr-closed-usage-error", "capture", "closed", "", []string{"workers", "detail"}, 2, false, 0},
	} {
		testContext.Run(scenario.name, func(testContext *testing.T) {
			if err := memory.RegisterWorker(&model.Worker{ID: "worker-pipe", SchedulingState: "enabled"}); err != nil {
				testContext.Fatal(err)
			}
			calls.Store(0)
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()
			args := append([]string{"-test.run=^TestBrokenPipeProcess$", "--"}, scenario.args...)
			args = append(args, "--token=fixture-token", "-o=json")
			command := exec.CommandContext(ctx, os.Args[0], args...)
			command.Env = append(os.Environ(), "DMCTL_TEST_MAIN=1", "DMCTL_TEST_CERT="+certificateFile,
				"HOME="+testContext.TempDir(), "DMCTL_LOCAL_SERVER=https://pipe.example.com", "DMCTL_USERNAME=", "DMCTL_PASSWORD=", "HTTPS_PROXY="+proxyURL,
				"NO_PROXY=", "no_proxy=", "GODEBUG=x509usefallbackroots=1")
			var stdout, stderr bytes.Buffer
			command.Stdout, command.Stderr = &stdout, &stderr
			if scenario.stdout == "closed" {
				command.Stdout = closedOutputPipe(testContext)
			} else if scenario.stdout == "readonly" {
				file, err := os.Open(certificateFile)
				if err != nil {
					testContext.Fatal(err)
				}
				defer file.Close()
				command.Stdout = file
			}
			if scenario.stderr == "closed" {
				command.Stderr = closedOutputPipe(testContext)
			}
			err := command.Run()
			if ctx.Err() != nil {
				testContext.Fatalf("CLI process timed out: %v stderr=%s", err, stderr.String())
			}
			status := 0
			if err != nil {
				var exitError *exec.ExitError
				if !errors.As(err, &exitError) {
					testContext.Fatal(err)
				}
				status = exitError.ExitCode()
			}
			worker, found := memory.GetWorker("worker-pipe")
			if !found || worker.SchedulingDisabled != scenario.mutated || calls.Load() != scenario.requests {
				testContext.Fatalf("unexpected API effects: worker=%+v calls=%d stderr=%s", worker, calls.Load(), stderr.String())
			}
			if status != scenario.status || !strings.Contains(stderr.String(), scenario.message) {
				testContext.Fatalf("status=%d want=%d err=%v stdout=%s stderr=%s", status, scenario.status, err, stdout.String(), stderr.String())
			}
		})
	}
}

func closedOutputPipe(testContext *testing.T) *os.File {
	testContext.Helper()
	reader, writer, err := os.Pipe()
	if err != nil {
		testContext.Fatal(err)
	}
	if err := reader.Close(); err != nil {
		testContext.Fatal(err)
	}
	testContext.Cleanup(func() { _ = writer.Close() })
	return writer
}

func processAPIProxy(testContext *testing.T, handler http.Handler) (string, string) {
	testContext.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		testContext.Fatal(err)
	}
	certificate := &x509.Certificate{
		SerialNumber: big.NewInt(1), DNSNames: []string{"pipe.example.com"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		KeyUsage: x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		IsCA: true, BasicConstraintsValid: true,
	}
	encoded, err := x509.CreateCertificate(rand.Reader, certificate, certificate, &key.PublicKey, key)
	if err != nil {
		testContext.Fatal(err)
	}
	certificateFile := filepath.Join(testContext.TempDir(), "ca.pem")
	if err := os.WriteFile(certificateFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: encoded}), 0600); err != nil {
		testContext.Fatal(err)
	}
	server := httptest.NewUnstartedServer(handler)
	server.TLS = &tls.Config{Certificates: []tls.Certificate{{Certificate: [][]byte{encoded}, PrivateKey: key}}, MinVersion: tls.VersionTLS12}
	server.StartTLS()
	testContext.Cleanup(server.Close)
	proxy := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		if request.Method != http.MethodConnect || request.Host != "pipe.example.com:443" {
			testContext.Errorf("unexpected proxy request: %s %s", request.Method, request.Host)
			writer.WriteHeader(http.StatusForbidden)
			return
		}
		upstream, err := net.DialTimeout("tcp", server.Listener.Addr().String(), 3*time.Second)
		if err != nil {
			testContext.Error(err)
			writer.WriteHeader(http.StatusBadGateway)
			return
		}
		defer upstream.Close()
		downstream, buffered, err := writer.(http.Hijacker).Hijack()
		if err != nil {
			testContext.Error(err)
			return
		}
		defer downstream.Close()
		if _, err := buffered.WriteString("HTTP/1.1 200 Connection Established\r\n\r\n"); err != nil {
			testContext.Error(err)
			return
		}
		if err := buffered.Flush(); err != nil {
			testContext.Error(err)
			return
		}
		go func() {
			_, _ = io.Copy(upstream, buffered)
			_ = upstream.Close()
		}()
		_, _ = io.Copy(downstream, upstream)
	}))
	testContext.Cleanup(proxy.Close)
	return proxy.URL, certificateFile
}
