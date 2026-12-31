package dmctlscripts

import (
	"bytes"
	"crypto/rand"
	"crypto/rsa"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestPublishLatestArtifacts(testContext *testing.T) {
	root := scriptFixture(testContext)
	latest := filepath.Join(root, "remote", "prod", "latest")
	if err := os.MkdirAll(latest, 0700); err != nil {
		testContext.Fatal(err)
	}
	var artifacts []string
	for _, target := range []string{"linux-amd64", "linux-arm64", "darwin-amd64", "darwin-arm64", "windows-amd64.exe"} {
		artifacts = append(artifacts, "dmctl-"+target, "dmctl-"+target+".sha256")
	}
	for _, artifact := range artifacts {
		writeFixture(testContext, filepath.Join(latest, artifact), "previous-release\n", 0600)
	}
	if output, err := scriptRun(root, "publish.sh"); err != nil {
		testContext.Fatalf("stable publish: %v %s", err, output)
	}
	uploads, err := os.ReadFile(filepath.Join(root, "uploads"))
	if err != nil {
		testContext.Fatal(err)
	}
	downloads, err := os.ReadFile(filepath.Join(root, "download-urls"))
	if err != nil {
		testContext.Fatal(err)
	}
	for _, artifact := range artifacts {
		archived, err := os.ReadFile(filepath.Join(root, "remote", "prod", os.Getenv("VERSION"), artifact))
		if err != nil {
			testContext.Fatal(err)
		}
		current, err := os.ReadFile(filepath.Join(latest, artifact))
		if err != nil || !bytes.Equal(current, archived) {
			testContext.Fatalf("latest artifact was not updated: %s %v", artifact, err)
		}
		expectedUpload := "file upload " + artifact + " dmctl:/prod/latest/ --override\n"
		expectedDownload := os.Getenv("DMCTL_RELEASE_BASE") + "/latest/" + artifact + "\n"
		if bytes.Count(uploads, []byte(expectedUpload)) != 1 || bytes.Count(downloads, []byte(expectedDownload)) != 1 {
			testContext.Fatalf("latest artifact was not uploaded and verified exactly once: %s", artifact)
		}
	}
}

func TestMakePublish(testContext *testing.T) {
	for _, scenario := range []struct {
		name            string
		version         string
		tag             string
		existingPackage bool
		dirty           bool
		stable          bool
	}{
		{name: "default version"},
		{name: "dirty default version", dirty: true},
		{name: "dmctl release tag", tag: "dmctl-v0.1.0", stable: true},
		{name: "dmctl build metadata tag", tag: "dmctl-v1.2.3+build.1", stable: true},
		{name: "dmctl prerelease tag", tag: "dmctl-v1.2.3-rc.1"},
		{name: "dirty dmctl release tag", tag: "dmctl-v1.2.3", dirty: true},
		{name: "existing tagged package without Go", tag: "dmctl-v1.2.3", existingPackage: true, stable: true},
		{name: "temporary version", version: "dev-test.1"},
		{name: "dirty temporary version", version: "dev-test.1", dirty: true},
		{name: "dirty prerelease", version: "v1.2.3-rc.1", dirty: true},
		{name: "official version", version: "v1.2.3", stable: true},
		{name: "explicit dmctl version", version: "dmctl-v1.2.3", stable: true},
		{name: "existing package without Go", version: "v1.2.3", existingPackage: true, stable: true},
		{name: "existing temporary package without Go", version: "dev-test.1", existingPackage: true},
	} {
		testContext.Run(scenario.name, func(testContext *testing.T) {
			root := scriptFixture(testContext)
			testContext.Setenv("SOURCE_TAG", scenario.tag)
			version := scenario.version
			if version == "" {
				version = scenario.tag
				if version == "" {
					version = "012345678901"
				}
				if scenario.dirty {
					version += "-dirty"
				}
			}
			version = strings.TrimPrefix(version, "dmctl-")
			if scenario.dirty {
				testContext.Setenv("SOURCE_DIRTY", "yes")
			}
			if scenario.existingPackage {
				testContext.Setenv("VERSION", version)
				if output, err := scriptRun(root, "build.sh", "package"); err != nil {
					testContext.Fatalf("fixture package: %v %s", err, output)
				}
				testContext.Setenv("GO", "missing-go")
			}
			if err := os.Unsetenv("VERSION"); err != nil {
				testContext.Fatal(err)
			}
			arguments := []string{"dmctl-publish"}
			if scenario.version != "" {
				arguments = append(arguments, "VERSION="+scenario.version)
			}
			command := exec.Command("make", arguments...)
			command.Dir = root
			if output, err := command.CombinedOutput(); err != nil {
				testContext.Fatalf("single-command publish: %v %s", err, output)
			}
			builds, err := os.ReadFile(filepath.Join(root, "builds"))
			if err != nil || string(builds) != "linux/amd64\nlinux/arm64\ndarwin/amd64\ndarwin/arm64\nwindows/amd64\n" {
				testContext.Fatalf("package was not built exactly once: %v %q", err, builds)
			}
			buildArguments, err := os.ReadFile(filepath.Join(root, "build-arguments"))
			if err != nil || bytes.Count(buildArguments, []byte("github.com/microyahoo/dataflux/internal/dmctl.Version="+version+" -o ")) != 5 {
				testContext.Fatalf("incorrect binary versions: %v %s", err, buildArguments)
			}
			packageDirectory := filepath.Join(root, "dist", "dmctl", version)
			sourceState, err := os.ReadFile(filepath.Join(packageDirectory, "source-state"))
			expectedState := "clean\n"
			if scenario.dirty {
				expectedState = "dirty\n"
			}
			if err != nil || string(sourceState) != expectedState {
				testContext.Fatalf("incorrect package source state: %v %q", err, sourceState)
			}
			files, err := os.ReadDir(packageDirectory)
			if err != nil || len(files) != 16 {
				testContext.Fatalf("incomplete package: %v %v", err, files)
			}
			for _, file := range files {
				local, err := os.ReadFile(filepath.Join(packageDirectory, file.Name()))
				if err != nil {
					testContext.Fatal(err)
				}
				remote, err := os.ReadFile(filepath.Join(root, "remote", "prod", version, file.Name()))
				if err != nil || !bytes.Equal(local, remote) {
					testContext.Fatalf("incorrect published file %s: %v", file.Name(), err)
				}
			}
			latest := filepath.Join(root, "remote", "prod", "latest")
			if scenario.stable {
				for _, name := range []string{"install.sh", "install.ps1", "version"} {
					content, err := os.ReadFile(filepath.Join(latest, name))
					if err != nil || (name == "version" && string(content) != version+"\n") {
						testContext.Fatalf("incorrect latest file %s: %v %q", name, err, content)
					}
				}
			} else if _, err := os.Stat(latest); !os.IsNotExist(err) {
				testContext.Fatalf("temporary release touched latest: %v", err)
			}
		})
	}
}

func TestMakeDMCTLVersion(testContext *testing.T) {
	for _, scenario := range []struct{ version, want string }{
		{"dmctl-v0.1.0", "v0.1.0"},
		{"dmctl-v1.2.3+build.1", "v1.2.3+build.1"},
		{"dmctl-v1.2.3-rc.1", "v1.2.3-rc.1"},
		{"dmctl-v0.1.0-dirty", "v0.1.0-dirty"},
		{"v0.1.0", "v0.1.0"},
		{"dev-test.1", "dev-test.1"},
	} {
		testContext.Run(scenario.version, func(testContext *testing.T) {
			root := scriptFixture(testContext)
			for _, target := range []string{"dmctl-build", "dmctl-package", "dmctl-verify-package", "dmctl-publish"} {
				command := exec.Command("make", "-n", target, "VERSION="+scenario.version)
				command.Dir = root
				output, err := command.CombinedOutput()
				if err != nil || !strings.Contains(string(output), `VERSION="`+scenario.want+`"`) {
					testContext.Fatalf("%s version mismatch: %v %s", target, err, output)
				}
			}
			command := exec.Command("make", "-n", "agent", "VERSION="+scenario.version)
			command.Dir = root
			output, err := command.CombinedOutput()
			if err != nil || !strings.Contains(string(output), "main.buildVersion="+scenario.version+`"`) {
				testContext.Fatalf("dmctl normalization changed Agent version: %v %s", err, output)
			}
		})
	}
}

func TestPublishRejectsStaleTemporaryPackage(testContext *testing.T) {
	for _, scenario := range []string{"dirty package", "dirty checkout"} {
		testContext.Run(scenario, func(testContext *testing.T) {
			root := scriptFixture(testContext)
			testContext.Setenv("VERSION", "dev-test.1")
			if scenario == "dirty package" {
				testContext.Setenv("SOURCE_DIRTY", "yes")
			}
			if output, err := scriptRun(root, "build.sh", "package"); err != nil {
				testContext.Fatalf("fixture package: %v %s", err, output)
			}
			testContext.Setenv("SOURCE_DIRTY", "")
			if scenario == "dirty checkout" {
				testContext.Setenv("SOURCE_DIRTY", "yes")
			}
			if output, err := scriptRun(root, "publish.sh"); err == nil || !bytes.Contains(output, []byte("choose a new temporary VERSION")) {
				testContext.Fatalf("stale temporary package was not rejected: %v %s", err, output)
			}
			if _, err := os.Stat(filepath.Join(root, "requests")); !os.IsNotExist(err) {
				testContext.Fatalf("stale package reached remote storage: %v", err)
			}
		})
	}
}

func TestPublishAutoBuildFailure(testContext *testing.T) {
	for _, scenario := range []string{"build failure", "dirty checkout", "source status failure", "dirty temporary build failure", "temporary source status failure"} {
		testContext.Run(scenario, func(testContext *testing.T) {
			root := scriptFixture(testContext)
			switch scenario {
			case "build failure":
				testContext.Setenv("BUILD_FAIL", "darwin/amd64")
			case "dirty checkout":
				testContext.Setenv("SOURCE_DIRTY", "yes")
			case "source status failure":
				testContext.Setenv("SOURCE_STATUS_FAIL", "yes")
			case "dirty temporary build failure":
				testContext.Setenv("VERSION", "dev-test.1")
				testContext.Setenv("SOURCE_DIRTY", "yes")
				testContext.Setenv("BUILD_FAIL", "darwin/amd64")
			case "temporary source status failure":
				testContext.Setenv("VERSION", "dev-test.1")
				testContext.Setenv("SOURCE_STATUS_FAIL", "yes")
			}
			if output, err := scriptRun(root, "publish.sh"); err == nil {
				testContext.Fatalf("unsafe automatic build published: %s", output)
			}
			for _, name := range []string{"requests", "uploads", filepath.Join("dist", "dmctl", os.Getenv("VERSION"))} {
				if _, err := os.Stat(filepath.Join(root, name)); !os.IsNotExist(err) {
					testContext.Fatalf("failed preflight or build left %s: %v", name, err)
				}
			}
		})
	}
}

func TestPublishReleaseBase(testContext *testing.T) {
	for _, scenario := range []struct{ name, base, expectedBase string }{
		{"unset", "", "https://downloads.example.com/dmctl/prod"},
		{"empty", "", "https://downloads.example.com/dmctl/prod"},
		{"override", "https://release.invalid/dmctl/prod", "https://release.invalid/dmctl/prod"},
	} {
		testContext.Run(scenario.name, func(testContext *testing.T) {
			root := scriptFixture(testContext)
			if scenario.name == "unset" {
				if err := os.Unsetenv("DMCTL_RELEASE_BASE"); err != nil {
					testContext.Fatal(err)
				}
			} else {
				testContext.Setenv("DMCTL_RELEASE_BASE", scenario.base)
			}
			testContext.Setenv("DMCTL_FIXTURE_RELEASE_BASE", scenario.expectedBase)
			if output, err := scriptRun(root, "build.sh", "package"); err != nil {
				testContext.Fatalf("fixture package: %v %s", err, output)
			}
			if output, err := scriptRun(root, "publish.sh"); err != nil {
				testContext.Fatalf("fixture publish: %v %s", err, output)
			}
			data, err := os.ReadFile(filepath.Join(root, "download-urls"))
			if err != nil {
				testContext.Fatal(err)
			}
			urls := strings.Fields(string(data))
			if len(urls) != 29 || urls[26] != scenario.expectedBase+"/latest/install.sh" || urls[27] != scenario.expectedBase+"/latest/install.ps1" || urls[28] != scenario.expectedBase+"/latest/version" {
				testContext.Fatalf("unexpected read-back URLs: %v", urls)
			}
			for _, url := range urls[:16] {
				if !strings.HasPrefix(url, scenario.expectedBase+"/"+os.Getenv("VERSION")+"/") {
					testContext.Fatalf("unexpected read-back URL: %s", url)
				}
			}
			for _, url := range urls[16:26] {
				if !strings.HasPrefix(url, scenario.expectedBase+"/latest/dmctl-") {
					testContext.Fatalf("unexpected latest artifact read-back URL: %s", url)
				}
			}
		})
	}
}

// newPublishTestCertificate creates a CA and a 127.0.0.1 server leaf signed
// by it. httptest's built-in certificate is a leaf, and curl builds using NSS
// (for example the RHEL 7 curl) refuse to use a non-CA certificate as a trust
// anchor ("Certificate type not approved for application"), so the read-back
// test must hand curl a real CA.
func newPublishTestCertificate(t *testing.T) (caPEM []byte, server tls.Certificate) {
	t.Helper()
	now := time.Now()
	caKey, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatalf("generate CA key: %v", err)
	}
	caTemplate := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "dataflux dmctl test CA"},
		NotBefore:             now.Add(-time.Hour),
		NotAfter:              now.Add(24 * time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTemplate, caTemplate, &caKey.PublicKey, caKey)
	if err != nil {
		t.Fatalf("create CA certificate: %v", err)
	}
	caCertificate, err := x509.ParseCertificate(caDER)
	if err != nil {
		t.Fatalf("parse CA certificate: %v", err)
	}

	serverKey, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatalf("generate server key: %v", err)
	}
	serverTemplate := &x509.Certificate{
		SerialNumber: big.NewInt(2),
		Subject:      pkix.Name{CommonName: "dataflux dmctl test server"},
		NotBefore:    now.Add(-time.Hour),
		NotAfter:     now.Add(24 * time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		DNSNames:     []string{"localhost"},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1"), net.ParseIP("::1")},
	}
	serverDER, err := x509.CreateCertificate(rand.Reader, serverTemplate, caCertificate, &serverKey.PublicKey, caKey)
	if err != nil {
		t.Fatalf("create server certificate: %v", err)
	}
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER}),
		tls.Certificate{Certificate: [][]byte{serverDER}, PrivateKey: serverKey}
}

func TestPublishReadBackHTTP(testContext *testing.T) {
	if _, err := exec.LookPath("curl"); err != nil {
		testContext.Skip("curl is required for real HTTPS read-back tests")
	}
	caPEM, serverCertificate := newPublishTestCertificate(testContext)
	for _, scenario := range []string{"success", "corrupt", "oversized chunked", "redirect"} {
		testContext.Run(scenario, func(testContext *testing.T) {
			root := scriptFixture(testContext)
			testContext.Setenv("CURL_HOME", root)
			writeFixture(testContext, filepath.Join(root, ".curlrc"), "location\n", 0600)
			if err := os.Remove(filepath.Join(root, "bin", "curl")); err != nil {
				testContext.Fatal(err)
			}
			if output, err := scriptRun(root, "build.sh", "package"); err != nil {
				testContext.Fatalf("fixture package: %v %s", err, output)
			}
			version := os.Getenv("VERSION")
			files := []string{"commit", "version", "source-state", "install.sh", "install.ps1", "SHA256SUMS"}
			for _, target := range []string{"linux-amd64", "linux-arm64", "darwin-amd64", "darwin-arm64", "windows-amd64.exe"} {
				files = append(files, "dmctl-"+target, "dmctl-"+target+".sha256")
			}
			allowed := map[string]bool{"/prod/latest/version": true, "/prod/latest/install.sh": true, "/prod/latest/install.ps1": true}
			for _, file := range files {
				allowed["/prod/"+version+"/"+file] = true
				if strings.HasPrefix(file, "dmctl-") {
					allowed["/prod/latest/"+file] = true
				}
			}
			var requests atomic.Int32
			server := httptest.NewUnstartedServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
				requests.Add(1)
				if request.Method != http.MethodGet || !allowed[request.URL.Path] || request.URL.RawQuery != "" {
					testContext.Errorf("publisher fetched an unexpected path %q or followed a redirect", request.URL.Path)
					http.NotFound(writer, request)
					return
				}
				if request.URL.Path == "/prod/"+version+"/commit" {
					switch scenario {
					case "corrupt":
						writer.Write([]byte("corrupt"))
						return
					case "oversized chunked":
						writer.(http.Flusher).Flush()
						chunk := bytes.Repeat([]byte("x"), 4096)
						for index := 0; index < 512; index++ {
							if _, err := writer.Write(chunk); err != nil {
								return
							}
						}
						return
					case "redirect":
						writer.Header().Set("Location", "/unexpected")
						writer.WriteHeader(http.StatusFound)
						return
					}
				}
				http.ServeFile(writer, request, filepath.Join(root, "remote", strings.TrimPrefix(request.URL.Path, "/")))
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
			output, err := scriptRun(root, "publish.sh")
			if (scenario == "success") != (err == nil) {
				testContext.Fatalf("unexpected publication result: %v %s", err, output)
			}
			uploads, err := os.ReadFile(filepath.Join(root, "uploads"))
			if err != nil {
				testContext.Fatal(err)
			}
			latestWrites := bytes.Count(uploads, []byte("version dmctl:/prod/latest/ --override"))
			if scenario == "success" {
				if requests.Load() != int32(len(files)+13) || latestWrites != 1 {
					testContext.Fatalf("incorrect verification scope: requests=%d latest=%d", requests.Load(), latestWrites)
				}
			} else if requests.Load() != 1 || latestWrites != 0 {
				testContext.Fatal("publisher continued after failed verification")
			}
		})
	}
}
