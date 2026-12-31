package dmctlscripts

import (
	"bytes"
	"crypto/tls"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sync/atomic"
	"testing"
)

func TestInstallerDownloadHTTP(testContext *testing.T) {
	if _, err := exec.LookPath("curl"); err != nil {
		testContext.Skip("curl is required for real HTTPS installer tests")
	}
	for _, scenario := range []struct {
		name       string
		status     int
		incomplete bool
		message    string
	}{
		{name: "not found", status: http.StatusNotFound, message: "下载返回了非预期状态：404"},
		{name: "server error", status: http.StatusInternalServerError, message: "下载返回了非预期状态：500"},
		{name: "redirect", status: http.StatusFound, message: "下载返回了非预期状态：302"},
		{name: "incomplete response", status: http.StatusOK, incomplete: true, message: "下载失败"},
	} {
		testContext.Run(scenario.name, func(testContext *testing.T) {
			root := scriptFixture(testContext)
			if err := os.Remove(filepath.Join(root, "bin", "curl")); err != nil {
				testContext.Fatal(err)
			}
			testContext.Setenv("CURL_HOME", root)
			writeFixture(testContext, filepath.Join(root, ".curlrc"), "location\n", 0600)
			binary := filepath.Join(root, "installed", "dmctl")
			writeFixture(testContext, binary, "original-binary\n", 0700)
			var requests atomic.Int32
			expectedPath := "/prod/" + os.Getenv("VERSION") + "/dmctl-linux-" + runtime.GOARCH
			caPEM, serverCertificate := newPublishTestCertificate(testContext)
			server := httptest.NewUnstartedServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
				requests.Add(1)
				if request.Method != http.MethodGet || request.URL.Path != expectedPath {
					testContext.Error("installer fetched an unexpected path or followed a redirect")
					http.NotFound(writer, request)
					return
				}
				if scenario.incomplete {
					writer.Header().Set("Content-Length", "128")
				}
				if scenario.status == http.StatusFound {
					writer.Header().Set("Location", "/redirect-target")
				}
				writer.WriteHeader(scenario.status)
				writer.Write([]byte("fixture-response"))
			}))
			server.TLS = &tls.Config{Certificates: []tls.Certificate{serverCertificate}}
			server.StartTLS()
			defer server.Close()
			certificate := filepath.Join(root, "test-ca.pem")
			if err := os.WriteFile(certificate, caPEM, 0600); err != nil {
				testContext.Fatal(err)
			}
			testContext.Setenv("DMCTL_RELEASE_BASE", server.URL+"/prod")
			testContext.Setenv("CURL_CA_BUNDLE", certificate)
			testContext.Setenv("NO_PROXY", "127.0.0.1,localhost")
			testContext.Setenv("no_proxy", "127.0.0.1,localhost")
			output, err := scriptRun(root, "install.sh")
			if err == nil || err.(*exec.ExitError).ExitCode() != 2 || !bytes.Contains(output, []byte(scenario.message)) {
				testContext.Fatalf("missing installer download error: %v %s", err, output)
			}
			if content, err := os.ReadFile(binary); err != nil || string(content) != "original-binary\n" {
				testContext.Fatal("failed download replaced the existing binary")
			}
			if requests.Load() != 1 {
				testContext.Fatalf("failed download retried or followed a redirect: requests=%d", requests.Load())
			}
		})
	}
}
