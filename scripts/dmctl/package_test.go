package dmctlscripts

import (
	"bytes"
	"crypto/tls"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
)

func TestPackagedInstall(testContext *testing.T) {
	directory := os.Getenv("DMCTL_PACKAGE_DIR")
	if directory == "" {
		testContext.Skip("set DMCTL_PACKAGE_DIR to a locally built release directory")
	}
	if runtime.GOOS != "linux" && runtime.GOOS != "darwin" {
		testContext.Skip("native Unix installer test")
	}
	if _, err := exec.LookPath("curl"); err != nil {
		testContext.Fatal("curl is required for the native installation test")
	}
	metadata, err := os.ReadFile(filepath.Join(directory, "version"))
	if err != nil {
		testContext.Fatal(err)
	}
	version := strings.TrimSpace(string(metadata))
	name := "dmctl-" + runtime.GOOS + "-" + runtime.GOARCH
	var requests atomic.Int32
	caPEM, serverCertificate := newPublishTestCertificate(testContext)
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		requests.Add(1)
		if request.Method == http.MethodGet && request.URL.Path == "/prod/latest/install.sh" {
			http.ServeFile(writer, request, filepath.Join(directory, "install.sh"))
			return
		}
		prefix := "/prod/" + version + "/"
		if request.Method != http.MethodGet || (request.URL.Path != prefix+name && request.URL.Path != prefix+name+".sha256") {
			testContext.Error("installer requested an unexpected resource")
			http.NotFound(writer, request)
			return
		}
		http.ServeFile(writer, request, filepath.Join(directory, strings.TrimPrefix(request.URL.Path, prefix)))
	}))
	server.TLS = &tls.Config{Certificates: []tls.Certificate{serverCertificate}}
	server.StartTLS()
	defer server.Close()
	workspace := testContext.TempDir()
	certificate := filepath.Join(workspace, "test-ca.pem")
	if err := os.WriteFile(certificate, caPEM, 0600); err != nil {
		testContext.Fatal(err)
	}
	destination := filepath.Join(workspace, "bin")
	testContext.Setenv("DMCTL_INSTALL_DIR", destination)
	testContext.Setenv("DMCTL_RELEASE_BASE", server.URL+"/prod")
	testContext.Setenv("VERSION", "")
	testContext.Setenv("CURL_CA_BUNDLE", certificate)
	testContext.Setenv("NO_PROXY", "127.0.0.1,localhost")
	testContext.Setenv("no_proxy", "127.0.0.1,localhost")
	testContext.Setenv("HOME", workspace)
	testContext.Setenv("USERPROFILE", workspace)
	testContext.Setenv("SHELL", "/bin/bash")
	testContext.Setenv("ZDOTDIR", "")
	loginProfile := filepath.Join(workspace, ".bash_profile")
	originalLoginProfile := ": preserve existing login settings\n"
	writeFixture(testContext, loginProfile, originalLoginProfile, 0600)
	installer := exec.Command("bash", "-c", `curl -q -fsS "$DMCTL_RELEASE_BASE/latest/install.sh" | bash && source "$HOME/.dmctl/env" && {
printf 'path=%s\n' "$(command -v dmctl)"
complete -p dmctl
COMP_WORDS=(dmctl task l); COMP_CWORD=2; COMP_LINE='dmctl task l'; COMP_POINT=${#COMP_LINE}
__start_dmctl
printf 'candidate=%s\n' "${COMPREPLY[@]}"
}`)
	if output, err := installer.CombinedOutput(); err != nil || !bytes.Contains(output, []byte("path="+filepath.Join(destination, "dmctl")+"\n")) || !bytes.Contains(output, []byte("-F __start_dmctl dmctl")) || !bytes.Contains(output, []byte("candidate=list\n")) {
		testContext.Fatalf("native install and immediate completion: %v %s", err, output)
	}
	if requests.Load() != 3 {
		testContext.Fatalf("expected installer, binary and checksum downloads, got %d", requests.Load())
	}
	binary := filepath.Join(destination, "dmctl")
	testContext.Run("zsh immediate activation", func(testContext *testing.T) {
		executable := os.Getenv("DMCTL_ZSH")
		if executable == "" {
			var err error
			executable, err = exec.LookPath("zsh")
			if err != nil {
				testContext.Skip("set DMCTL_ZSH or install zsh for native activation validation")
			}
		}
		command := exec.Command(executable, "-f", "-c", `source "$HOME/.dmctl/env" && {
printf 'path=%s\ncompletion=%s\n' "$(command -v dmctl)" "${_comps[dmctl]}"
dmctl __complete task l
}`)
		if output, err := command.CombinedOutput(); err != nil || !bytes.Contains(output, []byte("path="+binary+"\ncompletion=_dmctl\n")) || !bytes.Contains(output, []byte("list\t")) {
			testContext.Fatalf("native zsh activation and completion: %v %s", err, output)
		}
	})
	testContext.Run("PowerShell immediate activation", func(testContext *testing.T) {
		executable := os.Getenv("DMCTL_PWSH")
		if executable == "" {
			var err error
			executable, err = exec.LookPath("pwsh")
			if err != nil {
				testContext.Skip("set DMCTL_PWSH or install pwsh for native activation validation")
			}
		}
		script, err := filepath.Abs("profile_test.ps1")
		if err != nil {
			testContext.Fatal(err)
		}
		command := exec.Command(executable, "-NoLogo", "-NoProfile", "-NonInteractive", "-File", script, "-Installer", filepath.Join(directory, "install.ps1"), "-Workspace", testContext.TempDir(), "-CompletionBinary", binary)
		if output, err := command.CombinedOutput(); err != nil || !bytes.Contains(output, []byte("PowerShell current-session completion returns list")) {
			testContext.Fatalf("native PowerShell activation and completion: %v %s", err, output)
		}
	})
	output, err := exec.Command(binary, "version", "--json").Output()
	var result struct {
		Version string `json:"version"`
	}
	if err != nil || json.Unmarshal(output, &result) != nil || result.Version != version {
		testContext.Fatalf("installed version mismatch: %v", err)
	}
	metadataOutput, err := exec.Command(binary, "version", "--meta").Output()
	expectedModuleVersion := strings.TrimPrefix(version, "v")
	if !regexp.MustCompile(`^\d+\.\d+\.\d+([-+][A-Za-z0-9.-]+)?$`).MatchString(expectedModuleVersion) {
		expectedModuleVersion = "0.0.0-dev+" + expectedModuleVersion
	}
	var module struct {
		ProtocolVersion string `json:"protocol_version"`
		Name            string `json:"name"`
		Binary          string `json:"binary"`
		Version         string `json:"version"`
	}
	if err != nil || json.Unmarshal(metadataOutput, &module) != nil || module.ProtocolVersion != "1" || module.Name != "dataflux" || module.Binary != "dmctl" || module.Version != expectedModuleVersion {
		testContext.Fatalf("installed CLI metadata mismatch: %v %s", err, metadataOutput)
	}
	if output, err := exec.Command(binary, "healthcheck").CombinedOutput(); err != nil || len(output) != 0 {
		testContext.Fatalf("installed healthcheck failed: %v %s", err, output)
	}
	for _, shell := range []string{"bash", "zsh", "fish", "powershell"} {
		completion, err := exec.Command(binary, "completion", shell).Output()
		if err != nil || !bytes.Contains(completion, []byte("dmctl")) {
			testContext.Fatalf("installed completion failed: %s %v", shell, err)
		}
		if shell == "bash" {
			check := exec.Command("bash", "-n")
			check.Stdin = bytes.NewReader(completion)
			if output, err := check.CombinedOutput(); err != nil {
				testContext.Fatalf("Bash completion syntax: %v %s", err, output)
			}
		}
	}
	if _, err := os.Stat(filepath.Join(workspace, ".dmctl", "config.yaml")); !os.IsNotExist(err) {
		testContext.Fatal("offline commands accessed configuration")
	}
	entries, err := os.ReadDir(destination)
	if err != nil || len(entries) != 1 || entries[0].Name() != "dmctl" {
		testContext.Fatal("installer left unexpected files")
	}
	profile := filepath.Join(workspace, ".bashrc")
	checkProfile := exec.Command("bash", "-c", `source "$HOME/.bashrc"; command -v dmctl`)
	if output, err := checkProfile.CombinedOutput(); err != nil || strings.TrimSpace(string(output)) != binary {
		testContext.Fatalf("installed PATH/completion profile: %v %s", err, output)
	}
	checkLogin := exec.Command("bash", "--login", "-ic", `printf 'path=%s\n' "$(command -v dmctl)"; complete -p dmctl`)
	checkLogin.Env = append(os.Environ(), "PATH=/usr/bin:/bin", "HISTFILE=/dev/null")
	if output, err := checkLogin.CombinedOutput(); err != nil || !bytes.Contains(output, []byte("path="+binary+"\n")) || !bytes.Contains(output, []byte("-F __start_dmctl dmctl")) {
		testContext.Fatalf("installed login PATH/completion: %v %s", err, output)
	}
	configuration := filepath.Join(workspace, ".dmctl")
	if err := os.MkdirAll(configuration, 0700); err != nil {
		testContext.Fatal(err)
	}
	writeFixture(testContext, filepath.Join(configuration, "config.yaml"), "fixture-session\n", 0600)
	testContext.Setenv("DMCTL_RELEASE_BASE", "invalid-unused-address")
	for iteration := 0; iteration < 2; iteration++ {
		uninstaller := exec.Command("bash", filepath.Join(directory, "install.sh"), "uninstall")
		if output, err := uninstaller.CombinedOutput(); err != nil {
			testContext.Fatalf("native uninstall: %v %s", err, output)
		}
	}
	for _, path := range []string{binary, configuration, filepath.Join(workspace, ".bash_completion.d", "dmctl")} {
		if _, err := os.Lstat(path); !os.IsNotExist(err) {
			testContext.Fatalf("native uninstall left %s: %v", path, err)
		}
	}
	if content, err := os.ReadFile(profile); err != nil || len(content) != 0 || requests.Load() != 3 {
		testContext.Fatalf("native uninstall left profile configuration or accessed the network: %v %s", err, content)
	}
	if content, err := os.ReadFile(loginProfile); err != nil || string(content) != originalLoginProfile {
		testContext.Fatalf("native uninstall left login configuration or changed user settings: %v %s", err, content)
	}
	testContext.Logf("native_install_uninstall=%s/%s version=%s requests=%d immediate_completion=list bash_login=passed uninstall_idempotent=passed", runtime.GOOS, runtime.GOARCH, version, requests.Load())
}
