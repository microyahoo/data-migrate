package dmctlscripts

import (
	"bytes"
	"crypto/sha256"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

func writeFixture(testContext *testing.T, path, content string, mode os.FileMode) {
	testContext.Helper()
	if err := os.WriteFile(path, []byte(content), mode); err != nil {
		testContext.Fatal(err)
	}
}

func scriptFixture(testContext *testing.T) string {
	testContext.Helper()
	if runtime.GOOS != "linux" {
		testContext.Skip("Linux shell regression suite; other platforms require native validation")
	}
	root := testContext.TempDir()
	for _, directory := range []string{"scripts/dmctl", "bin", "download", "installed", "home"} {
		if err := os.MkdirAll(filepath.Join(root, directory), 0700); err != nil {
			testContext.Fatal(err)
		}
	}
	for _, name := range []string{"build.sh", "publish.sh", "install.sh", "install.ps1", "common.sh", "verify.sh"} {
		data, err := os.ReadFile(name)
		if err != nil {
			testContext.Fatal(err)
		}
		writeFixture(testContext, filepath.Join(root, "scripts/dmctl", name), string(data), 0600)
	}
	makefile, err := os.ReadFile(filepath.Join("..", "..", "Makefile"))
	if err != nil {
		testContext.Fatal(err)
	}
	writeFixture(testContext, filepath.Join(root, "Makefile"), string(makefile), 0600)
	testContext.Setenv("PATH", filepath.Join(root, "bin")+string(os.PathListSeparator)+os.Getenv("PATH"))
	testContext.Setenv("DMCTL_FIXTURE", root)
	testContext.Setenv("DMCTL_RELEASE_BASE", "https://release.invalid/dmctl/prod")
	testContext.Setenv("DMCTL_FIXTURE_RELEASE_BASE", "https://release.invalid/dmctl/prod")
	testContext.Setenv("DMCTL_INSTALL_DIR", filepath.Join(root, "installed"))
	testContext.Setenv("HOME", filepath.Join(root, "home"))
	testContext.Setenv("USERPROFILE", filepath.Join(root, "home"))
	testContext.Setenv("SHELL", "/bin/bash")
	testContext.Setenv("ZDOTDIR", "")
	testContext.Setenv("DMCTL_WEBFILE_NAMESPACE", "dmctl")
	testContext.Setenv("VERSION", "v1.2.3+test")
	testContext.Setenv("GO", "go-fixture")
	testContext.Setenv("DOWNLOAD_STATUS", "200")
	testContext.Setenv("DOWNLOAD_FAIL", "")
	testContext.Setenv("BUILD_FAIL", "")
	testContext.Setenv("SOURCE_TAG", "")
	testContext.Setenv("SOURCE_DIRTY", "")
	testContext.Setenv("SOURCE_STATUS_FAIL", "")
	testContext.Setenv("UPLOAD_FAIL", "")
	testContext.Setenv("VERIFY_CORRUPT", "")
	testContext.Setenv("EXIST_RESPONSE", "")
	writeFixture(testContext, filepath.Join(root, "bin", "git"), `#!/usr/bin/env bash
set -euo pipefail
case $1 in
  describe)
    [[ -n ${SOURCE_TAG:-} ]] || exit 1
    printf '%s\n' "$SOURCE_TAG";;
  rev-parse)
    if [[ ${2:-} == --short=12 ]]; then printf '012345678901\n'
    else printf '0123456789012345678901234567890123456789\n'; fi;;
  status)
    [[ ${SOURCE_STATUS_FAIL:-} != yes ]] || exit 128
    if [[ ${SOURCE_DIRTY:-} == yes ]]; then printf ' M source.go\n'; fi;;
  *) exit 1;;
esac
`, 0700)
	writeFixture(testContext, filepath.Join(root, "bin", "webfile"), `#!/usr/bin/env bash
set -euo pipefail
printf '%s\n' "$*" >> "$DMCTL_FIXTURE/requests"
[[ $1 == --env && $2 == prod ]] || exit 1
shift 2
[[ $1 == file ]] || exit 1
case $2 in
  exist)
    if [[ -n ${EXIST_RESPONSE:-} ]]; then printf '%s' "$EXIST_RESPONSE"
    elif [[ -e $DMCTL_FIXTURE/remote/${3#dmctl:} ]]; then printf '{"exist":true}'
    else printf '{"exist":false}'; fi;;
  mkdir)
    printf '%s\n' "$*" >> "$DMCTL_FIXTURE/uploads"
    mkdir -p "$DMCTL_FIXTURE/remote/${3#dmctl:}";;
  upload)
    printf '%s\n' "$*" >> "$DMCTL_FIXTURE/uploads"
    target="$DMCTL_FIXTURE/remote/${4#dmctl:}/${3##*/}"
    [[ ! -e $target || ${5:-} == --override ]] || exit 1
    cp "$3" "$target"
    [[ ${UPLOAD_FAIL:-} != "${3##*/}" && ${UPLOAD_FAIL:-} != "${4%/}/${3##*/}" && !( ${UPLOAD_FAIL:-} == latest && $4 == */latest/ && $3 == version ) ]] || exit 1;;
  *) exit 1;;
esac
`, 0700)
	writeFixture(testContext, filepath.Join(root, "bin", "go-fixture"), `#!/usr/bin/env bash
set -euo pipefail
printf '%s/%s\n' "$GOOS" "$GOARCH" >> "$DMCTL_FIXTURE/builds"
printf '%s\n' "$*" >> "$DMCTL_FIXTURE/build-arguments"
[[ ${BUILD_FAIL:-} != "$GOOS/$GOARCH" ]] || exit 1
while [[ $# -gt 0 ]]; do
  if [[ $1 == -o ]]; then printf '%s/%s\n' "$GOOS" "$GOARCH" > "$2"; exit; fi
  shift
done
exit 1
`, 0700)
	writeFixture(testContext, filepath.Join(root, "bin", "curl"), `#!/usr/bin/env bash
set -euo pipefail
[[ $1 == -q ]] || exit 2
[[ -z ${DOWNLOAD_FAIL:-} ]] || exit 28
output= url=
while [[ $# -gt 0 ]]; do
  case $1 in
    -o) output=$2; shift;;
    https://*) url=$1;;
  esac
  shift
done
printf '%s\n' "$url" >> "$DMCTL_FIXTURE/download-urls"
if [[ -z $output ]]; then
  prefix="${DMCTL_FIXTURE_RELEASE_BASE%/prod}/"
  [[ $url == "$prefix"* ]] || exit 2
  path=${url#"$prefix"}
  printf '%s\n' "$path" >> "$DMCTL_FIXTURE/downloads"
  cat "$DMCTL_FIXTURE/remote/$path"
  [[ ${VERIFY_CORRUPT:-} != "$path" ]] || printf 'corrupt'
else
  prefix="${DMCTL_FIXTURE_RELEASE_BASE%/prod}/"
  path=${url#"$prefix"}
  if [[ $url == "$prefix"* && -f $DMCTL_FIXTURE/remote/$path ]]; then
    cp "$DMCTL_FIXTURE/remote/$path" "$output"
  else
    cp "$DMCTL_FIXTURE/download/${url##*/}" "$output"
  fi
fi
printf '%s' "$DOWNLOAD_STATUS"
`, 0700)
	return root
}

func scriptRun(root, name string, args ...string) ([]byte, error) {
	command := exec.Command("bash", append([]string{filepath.Join(root, "scripts/dmctl", name)}, args...)...)
	command.Dir = root
	return command.CombinedOutput()
}

func TestInstallerPreservesExistingBinary(testContext *testing.T) {
	for _, scenario := range []string{"success", "checksum mismatch", "download failure", "redirect", "directory"} {
		testContext.Run(scenario, func(testContext *testing.T) {
			root := scriptFixture(testContext)
			payload := "new-binary\n"
			name := "dmctl-linux-" + runtime.GOARCH
			writeFixture(testContext, filepath.Join(root, "download", name), payload, 0600)
			checksum := fmt.Sprintf("%x  %s\n", sha256.Sum256([]byte(payload)), name)
			if scenario == "checksum mismatch" {
				checksum = strings.Repeat("0", 64) + "  " + name + "\n"
			}
			writeFixture(testContext, filepath.Join(root, "download", name+".sha256"), checksum, 0600)
			target := filepath.Join(root, "installed", "dmctl")
			if scenario == "directory" {
				if err := os.Mkdir(target, 0700); err != nil {
					testContext.Fatal(err)
				}
			} else {
				writeFixture(testContext, target, "old-binary\n", 0700)
			}
			if scenario == "download failure" {
				testContext.Setenv("DOWNLOAD_FAIL", "yes")
			}
			if scenario == "redirect" {
				testContext.Setenv("DOWNLOAD_STATUS", "302")
			}
			output, err := scriptRun(root, "install.sh")
			if (scenario == "success") != (err == nil) {
				testContext.Fatalf("unexpected install result: %v %s", err, output)
			}
			entries, err := os.ReadDir(filepath.Join(root, "installed"))
			if err != nil || len(entries) != 1 || entries[0].Name() != "dmctl" {
				testContext.Fatal("installer left temporary files")
			}
			if scenario == "directory" {
				entries, err = os.ReadDir(target)
				if err != nil || len(entries) != 0 {
					testContext.Fatal("installer wrote inside target directory")
				}
				return
			}
			got, err := os.ReadFile(target)
			want := "old-binary\n"
			if scenario == "success" {
				want = payload
			}
			if err != nil || string(got) != want {
				testContext.Fatal("incorrect installed binary")
			}
			info, err := os.Stat(target)
			if err != nil || info.Mode().Perm()&0111 == 0 {
				testContext.Fatal("installed binary is not executable")
			}
		})
	}
}

func installerPayload(testContext *testing.T, root string) {
	testContext.Helper()
	name := "dmctl-linux-" + runtime.GOARCH
	payload := "#!/usr/bin/env bash\nif [[ ${1:-} == completion ]]; then printf ': dmctl completion %s\\n' \"$2\"; fi\n"
	writeFixture(testContext, filepath.Join(root, "download", name), payload, 0700)
	writeFixture(testContext, filepath.Join(root, "download", name+".sha256"), fmt.Sprintf("%x  %s\n", sha256.Sum256([]byte(payload)), name), 0600)
}

func TestInstallerActivateCurrentShell(testContext *testing.T) {
	for _, scenario := range []struct{ name, shell, defaultShell string }{
		{"bash", "bash", "bash"},
		{"bash with zsh default", "bash", "zsh"},
		{"bash custom destination", "bash", "bash"},
		{"zsh", "zsh", "zsh"},
		{"zsh with bash default", "zsh", "bash"},
		{"zsh custom ZDOTDIR", "zsh", "zsh"},
	} {
		testContext.Run(scenario.name, func(testContext *testing.T) {
			root := scriptFixture(testContext)
			executable := scenario.shell
			if scenario.shell == "zsh" {
				if configured := os.Getenv("DMCTL_ZSH"); configured != "" {
					executable = configured
				} else if _, err := exec.LookPath(executable); err != nil {
					testContext.Skip("set DMCTL_ZSH or install zsh for native activation validation")
				}
			}
			testContext.Setenv("SHELL", "/bin/"+scenario.defaultShell)
			if scenario.name == "bash custom destination" {
				testContext.Setenv("DMCTL_INSTALL_DIR", filepath.Join(root, "installed with spaces"))
			}
			if scenario.name == "zsh custom ZDOTDIR" {
				testContext.Setenv("ZDOTDIR", filepath.Join(root, "custom zsh configuration"))
			}
			payload := `#!/usr/bin/env bash
if [[ ${1:-} == completion ]]; then
  printf 'export DMCTL_ACTIVE_COMPLETION=%s\n' "$2"
  printf '_dmctl_fixture_complete() { :; }\n'
  if [[ $2 == bash ]]; then printf 'complete -F _dmctl_fixture_complete dmctl\n'
  else printf 'compdef _dmctl_fixture_complete dmctl\n'; fi
fi
`
			name := "dmctl-linux-" + runtime.GOARCH
			writeFixture(testContext, filepath.Join(root, "download", name), payload, 0700)
			writeFixture(testContext, filepath.Join(root, "download", name+".sha256"), fmt.Sprintf("%x  %s\n", sha256.Sum256([]byte(payload)), name), 0600)
			command := exec.Command(executable, "-f", "-c", `cat "$DMCTL_FIXTURE/scripts/dmctl/install.sh" | bash && source "$HOME/.dmctl/env" && source "$HOME/.dmctl/env" && {
printf 'path=%s\ncompletion=%s\n' "$(command -v dmctl)" "$DMCTL_ACTIVE_COMPLETION"
if [ -n "${ZSH_VERSION:-}" ]; then [ "${_comps[dmctl]}" = _dmctl_fixture_complete ]; else complete -p dmctl; fi
}`)
			output, err := command.CombinedOutput()
			expected := "path=" + filepath.Join(os.Getenv("DMCTL_INSTALL_DIR"), "dmctl") + "\ncompletion=" + scenario.shell + "\n"
			if err != nil || !bytes.Contains(output, []byte(expected)) {
				testContext.Fatalf("install and immediate activation: %v %s", err, output)
			}
			if output, err := scriptRun(root, "install.sh", "uninstall"); err != nil {
				testContext.Fatalf("uninstall: %v %s", err, output)
			}
			if _, err := os.Stat(filepath.Join(os.Getenv("HOME"), ".dmctl", "env")); !os.IsNotExist(err) {
				testContext.Fatalf("uninstall left the activation file: %v", err)
			}
		})
	}
}

func TestInstallerUninstallRoundTrip(testContext *testing.T) {
	for _, shell := range []string{"bash", "zsh"} {
		testContext.Run(shell, func(testContext *testing.T) {
			root := scriptFixture(testContext)
			installerPayload(testContext, root)
			testContext.Setenv("SHELL", "/bin/"+shell)
			home := filepath.Join(root, "home")
			profile := filepath.Join(home, "."+shell+"rc")
			original := "export EXISTING_SETTING=unchanged\n: other-tool completion\n"
			writeFixture(testContext, profile, original, 0600)
			for iteration := 0; iteration < 2; iteration++ {
				output, err := scriptRun(root, "install.sh")
				if err != nil {
					testContext.Fatalf("install: %v %s", err, output)
				}
				if string(output) != "[dmctl-install] dmctl v1.2.3+test 安装成功，运行 dmctl login 开始使用\n" {
					testContext.Fatalf("unexpected installation output: %s", output)
				}
			}
			content, err := os.ReadFile(profile)
			if err != nil || bytes.Count(content, []byte("# >>> dmctl installer >>>")) != 1 || !bytes.HasPrefix(content, []byte(original)) {
				testContext.Fatalf("profile was duplicated or unrelated content changed: %v %s", err, content)
			}
			completion := filepath.Join(home, ".bash_completion.d", "dmctl")
			if shell == "zsh" {
				completion = filepath.Join(home, ".zsh", "completion", "_dmctl")
			}
			if content, err := os.ReadFile(completion); err != nil || !bytes.Contains(content, []byte("dmctl completion "+shell)) {
				testContext.Fatalf("completion missing: %v %s", err, content)
			}
			config := filepath.Join(home, ".dmctl")
			if err := os.MkdirAll(config, 0700); err != nil {
				testContext.Fatal(err)
			}
			writeFixture(testContext, filepath.Join(config, "config.yaml"), "fixture-session\n", 0600)
			writeFixture(testContext, filepath.Join(root, "installed", "other-tool"), "keep\n", 0600)
			before, err := os.ReadFile(filepath.Join(root, "download-urls"))
			if err != nil {
				testContext.Fatal(err)
			}
			testContext.Setenv("VERSION", "")
			testContext.Setenv("DMCTL_RELEASE_BASE", "invalid-unused-address")
			testContext.Setenv("DOWNLOAD_FAIL", "yes")
			testContext.Setenv("SHELL", "/bin/other-shell")
			for iteration := 0; iteration < 2; iteration++ {
				output, err := scriptRun(root, "install.sh", "uninstall")
				if err != nil {
					testContext.Fatalf("uninstall: %v %s", err, output)
				}
				if !bytes.Contains(output, []byte("当前终端可能仍保留补全和命令缓存，请重新打开终端")) {
					testContext.Fatalf("missing current-session cleanup instructions: %s", output)
				}
			}
			for _, path := range []string{filepath.Join(root, "installed", "dmctl"), config, completion} {
				if _, err := os.Lstat(path); !os.IsNotExist(err) {
					testContext.Fatalf("uninstall left %s: %v", path, err)
				}
			}
			if content, err := os.ReadFile(profile); err != nil || string(content) != original {
				testContext.Fatalf("uninstall changed unrelated profile content: %v %s", err, content)
			}
			if content, err := os.ReadFile(filepath.Join(root, "installed", "other-tool")); err != nil || string(content) != "keep\n" {
				testContext.Fatal("uninstall removed an unrelated tool")
			}
			after, err := os.ReadFile(filepath.Join(root, "download-urls"))
			if err != nil || !bytes.Equal(before, after) {
				testContext.Fatal("uninstall accessed the network")
			}
		})
	}
}

func TestInstallerBashLoginProfiles(testContext *testing.T) {
	for _, scenario := range []string{".bash_profile", ".bash_login", ".profile", "none", "sources bashrc"} {
		testContext.Run(scenario, func(testContext *testing.T) {
			root := scriptFixture(testContext)
			installerPayload(testContext, root)
			home := filepath.Join(root, "home")
			selected := scenario
			if scenario == "none" || scenario == "sources bashrc" {
				selected = ".bash_profile"
			}
			originals := map[string]string{".bashrc": "export DMCTL_EXISTING_RC=preserved\n"}
			found := false
			for _, name := range []string{".bash_profile", ".bash_login", ".profile"} {
				if name == selected {
					found = true
				}
				if found && scenario != "none" {
					originals[name] = ": preserve " + name + "\n"
				}
			}
			if scenario == "sources bashrc" {
				originals[selected] += `. "$HOME/.bashrc"` + "\n"
			}
			for name, content := range originals {
				writeFixture(testContext, filepath.Join(home, name), content, 0600)
			}
			for iteration := 0; iteration < 2; iteration++ {
				if output, err := scriptRun(root, "install.sh"); err != nil {
					testContext.Fatalf("install: %v %s", err, output)
				}
			}
			completion := filepath.Join(home, ".bash_completion.d", "dmctl")
			content, err := os.ReadFile(completion)
			if err != nil {
				testContext.Fatal(err)
			}
			writeFixture(testContext, completion, string(content)+"DMCTL_COMPLETION_VALUES=()\nexport DMCTL_COMPLETION_LOADED=loaded\n", 0600)
			check := exec.Command("bash", "--login", "-ic", `printf 'path=%s\ncompletion=%s\n' "$(command -v dmctl)" "${DMCTL_COMPLETION_LOADED:-missing}"`)
			check.Env = append(os.Environ(), "PATH=/usr/bin:/bin", "HISTFILE=/dev/null", "DMCTL_COMPLETION_LOADED=")
			output, err := check.CombinedOutput()
			binary := filepath.Join(root, "installed", "dmctl")
			if err != nil || !bytes.Contains(output, []byte("path="+binary+"\ncompletion=loaded\n")) {
				testContext.Fatalf("login shell did not load PATH and completion: %v %s", err, output)
			}
			for _, name := range []string{".bashrc", ".bash_profile", ".bash_login", ".profile"} {
				content, err := os.ReadFile(filepath.Join(home, name))
				if name == ".bashrc" || name == selected {
					if err != nil || bytes.Count(content, []byte("# >>> dmctl installer >>>")) != 1 {
						testContext.Fatalf("missing or duplicate block in %s: %v %s", name, err, content)
					}
				} else if original, exists := originals[name]; exists {
					if err != nil || string(content) != original {
						testContext.Fatalf("inactive profile changed: %s %v %s", name, err, content)
					}
				} else if !os.IsNotExist(err) {
					testContext.Fatalf("installer created a higher-priority profile: %s", name)
				}
			}
			if scenario == ".profile" {
				check := exec.Command("/bin/sh", "-c", `. "$HOME/.profile"`)
				if output, err := check.CombinedOutput(); err != nil {
					testContext.Fatalf("shared profile no longer loads in sh: %v %s", err, output)
				}
			}
			for iteration := 0; iteration < 2; iteration++ {
				if output, err := scriptRun(root, "install.sh", "uninstall"); err != nil {
					testContext.Fatalf("uninstall: %v %s", err, output)
				}
			}
			for name, original := range originals {
				if content, err := os.ReadFile(filepath.Join(home, name)); err != nil || string(content) != original {
					testContext.Fatalf("uninstall changed %s: %v %s", name, err, content)
				}
			}
			if content, err := os.ReadFile(filepath.Join(home, selected)); err != nil || bytes.Contains(content, []byte("dmctl installer")) {
				testContext.Fatalf("uninstall left login block: %v %s", err, content)
			}
		})
	}
}

func TestPowerShellInstallerASCII(testContext *testing.T) {
	checkASCII := func(testContext *testing.T, path string) {
		testContext.Helper()
		content, err := os.ReadFile(path)
		if err != nil {
			testContext.Fatal(err)
		}
		for offset, character := range content {
			if character > 0x7f {
				testContext.Fatalf("%s contains non-ASCII byte %#x at offset %d; keep the installer ASCII for Windows PowerShell 5.1", path, character, offset)
			}
		}
	}
	testContext.Run("source", func(testContext *testing.T) {
		checkASCII(testContext, "install.ps1")
	})
	testContext.Run("packaged", func(testContext *testing.T) {
		root := scriptFixture(testContext)
		if output, err := scriptRun(root, "build.sh", "package"); err != nil {
			testContext.Fatalf("build: %v %s", err, output)
		}
		checkASCII(testContext, filepath.Join(root, "dist/dmctl", os.Getenv("VERSION"), "install.ps1"))
	})
}

func TestPowerShellProfileEncoding(testContext *testing.T) {
	executable := os.Getenv("DMCTL_PWSH")
	if executable == "" {
		var err error
		executable, err = exec.LookPath("pwsh")
		if err != nil {
			testContext.Skip("set DMCTL_PWSH or install pwsh to validate PowerShell profile encodings")
		}
	}
	installer, err := filepath.Abs("install.ps1")
	if err != nil {
		testContext.Fatal(err)
	}
	workspace := testContext.TempDir()
	command := exec.Command(executable, "-NoLogo", "-NoProfile", "-NonInteractive", "-File", "profile_test.ps1", "-Installer", installer, "-Workspace", workspace)
	command.Env = append(os.Environ(), "HOME="+workspace, "USERPROFILE="+workspace, "XDG_CACHE_HOME="+filepath.Join(workspace, "cache"), "XDG_CONFIG_HOME="+filepath.Join(workspace, "config"))
	output, err := command.CombinedOutput()
	if err != nil {
		testContext.Fatalf("PowerShell profile encoding regression: %v %s", err, output)
	}
	testContext.Logf("%s", output)
}

func TestInstallerUninstallSafety(testContext *testing.T) {
	for _, scenario := range []string{"directory", "symlink", "explicit missing", "unknown action", "default directory"} {
		testContext.Run(scenario, func(testContext *testing.T) {
			root := scriptFixture(testContext)
			testContext.Setenv("VERSION", "")
			testContext.Setenv("DOWNLOAD_FAIL", "yes")
			target := filepath.Join(root, "installed", "dmctl")
			unrelated := filepath.Join(root, "bin", "dmctl")
			writeFixture(testContext, unrelated, "keep\n", 0700)
			action := "uninstall"
			switch scenario {
			case "directory":
				if err := os.Mkdir(target, 0700); err != nil {
					testContext.Fatal(err)
				}
			case "symlink":
				if err := os.Symlink(unrelated, target); err != nil {
					testContext.Fatal(err)
				}
			case "unknown action":
				action = "remove-everything"
			case "default directory":
				testContext.Setenv("DMCTL_INSTALL_DIR", "")
				target = filepath.Join(root, "home", ".local", "bin", "dmctl")
				if err := os.MkdirAll(filepath.Dir(target), 0700); err != nil {
					testContext.Fatal(err)
				}
				writeFixture(testContext, target, "installed\n", 0700)
			}
			output, err := scriptRun(root, "install.sh", action)
			if (scenario == "directory" || scenario == "unknown action") != (err != nil) {
				testContext.Fatalf("unexpected result: %v %s", err, output)
			}
			if content, err := os.ReadFile(unrelated); err != nil || string(content) != "keep\n" {
				testContext.Fatal("uninstall changed another target")
			}
			if scenario == "symlink" || scenario == "default directory" {
				if _, err := os.Lstat(target); !os.IsNotExist(err) {
					testContext.Fatal("installed file or symlink was not removed")
				}
			}
			if _, err := os.Stat(filepath.Join(root, "download-urls")); !os.IsNotExist(err) {
				testContext.Fatal("uninstall attempted a download")
			}
		})
	}
}

func TestInstallerProfiles(testContext *testing.T) {
	for _, scenario := range []string{"space path", "missing newline", "unsupported shell", "malformed block"} {
		testContext.Run(scenario, func(testContext *testing.T) {
			root := scriptFixture(testContext)
			installerPayload(testContext, root)
			profile := filepath.Join(root, "home", ".bashrc")
			original := "export EXISTING_SETTING=unchanged\n"
			destination := filepath.Join(root, "installed")
			switch scenario {
			case "space path":
				destination = filepath.Join(root, "installed with spaces")
				testContext.Setenv("DMCTL_INSTALL_DIR", destination)
			case "missing newline":
				original = strings.TrimSuffix(original, "\n")
			case "unsupported shell":
				testContext.Setenv("SHELL", "/bin/fish")
			case "malformed block":
				original += "# <<< dmctl installer <<<\n"
			}
			writeFixture(testContext, profile, original, 0600)
			output, err := scriptRun(root, "install.sh")
			if (scenario == "malformed block") != (err != nil) {
				testContext.Fatalf("unexpected install result: %v %s", err, output)
			}
			if scenario == "unsupported shell" || scenario == "malformed block" {
				if content, err := os.ReadFile(profile); err != nil || string(content) != original {
					testContext.Fatalf("profile changed: %v %s", err, content)
				}
				return
			}
			check := exec.Command("bash", "-c", `source "$HOME/.bashrc"; command -v dmctl`)
			if output, err := check.CombinedOutput(); err != nil || strings.TrimSpace(string(output)) != filepath.Join(destination, "dmctl") {
				testContext.Fatalf("profile did not configure PATH: %v %s", err, output)
			}
			if output, err := scriptRun(root, "install.sh", "uninstall"); err != nil {
				testContext.Fatalf("uninstall: %v %s", err, output)
			}
			if content, err := os.ReadFile(profile); err != nil || string(content) != strings.TrimSuffix(original, "\n")+"\n" {
				testContext.Fatalf("uninstall changed user settings: %v %s", err, content)
			}
		})
	}
}

func TestInstallerLatestMetadata(testContext *testing.T) {
	for _, version := range []string{"dev-fixture\n", "", "../escape\n", "local\n", strings.Repeat("v", 66)} {
		testContext.Run(fmt.Sprintf("version_%q", version), func(testContext *testing.T) {
			root := scriptFixture(testContext)
			installerPayload(testContext, root)
			testContext.Setenv("VERSION", "")
			writeFixture(testContext, filepath.Join(root, "download", "version"), version, 0600)
			target := filepath.Join(root, "installed", "dmctl")
			writeFixture(testContext, target, "original-binary\n", 0700)
			output, err := scriptRun(root, "install.sh")
			valid := version == "dev-fixture\n"
			if valid != (err == nil) {
				testContext.Fatalf("unexpected latest metadata result: %v %s", err, output)
			}
			if !valid {
				if content, err := os.ReadFile(target); err != nil || string(content) != "original-binary\n" {
					testContext.Fatal("invalid metadata replaced the existing binary")
				}
			}
		})
	}
}

func TestLatestInstallerRoundTrip(testContext *testing.T) {
	root := scriptFixture(testContext)
	if output, err := scriptRun(root, "build.sh", "package"); err != nil {
		testContext.Fatalf("build: %v %s", err, output)
	}
	if output, err := scriptRun(root, "publish.sh"); err != nil {
		testContext.Fatalf("publish: %v %s", err, output)
	}
	for _, name := range []string{"install.sh", "install.ps1"} {
		content, err := os.ReadFile(filepath.Join(root, "remote", "prod", "latest", name))
		if err != nil || bytes.Contains(content, []byte("v1.2.3+test")) {
			testContext.Fatalf("latest installer was pinned: %v %s", err, content)
		}
	}
	testContext.Setenv("VERSION", "")
	installer := filepath.Join(root, "remote", "prod", "latest", "install.sh")
	command := exec.Command("bash", installer)
	if output, err := command.CombinedOutput(); err != nil {
		testContext.Fatalf("install latest without VERSION: %v %s", err, output)
	}
	data, err := os.ReadFile(filepath.Join(root, "installed", "dmctl"))
	if err != nil || string(data) != "linux/"+runtime.GOARCH+"\n" {
		testContext.Fatalf("wrong latest installation: %v %s", err, data)
	}
	version := "dev-explicit-version"
	name := "dmctl-linux-" + runtime.GOARCH
	payload := "#!/usr/bin/env bash\n: explicit-version\n"
	versionDirectory := filepath.Join(root, "remote", "prod", version)
	if err := os.MkdirAll(versionDirectory, 0700); err != nil {
		testContext.Fatal(err)
	}
	writeFixture(testContext, filepath.Join(versionDirectory, name), payload, 0700)
	writeFixture(testContext, filepath.Join(versionDirectory, name+".sha256"), fmt.Sprintf("%x  %s\n", sha256.Sum256([]byte(payload)), name), 0600)
	before, err := os.ReadFile(filepath.Join(root, "download-urls"))
	if err != nil {
		testContext.Fatal(err)
	}
	testContext.Setenv("VERSION", version)
	command = exec.Command("bash", installer)
	if output, err := command.CombinedOutput(); err != nil {
		testContext.Fatalf("install explicit version with the same latest installer: %v %s", err, output)
	}
	data, err = os.ReadFile(filepath.Join(root, "installed", "dmctl"))
	if err != nil || string(data) != payload {
		testContext.Fatalf("wrong explicit version installation: %v %s", err, data)
	}
	after, err := os.ReadFile(filepath.Join(root, "download-urls"))
	expectedDownloads := os.Getenv("DMCTL_RELEASE_BASE") + "/" + version + "/" + name + "\n" + os.Getenv("DMCTL_RELEASE_BASE") + "/" + version + "/" + name + ".sha256\n"
	if err != nil || !bytes.Equal(after, append(before, []byte(expectedDownloads)...)) {
		testContext.Fatalf("explicit version did not use only the selected version's downloads: %v %s", err, after)
	}
	testContext.Setenv("DOWNLOAD_FAIL", "yes")
	command = exec.Command("bash", installer, "uninstall")
	if output, err := command.CombinedOutput(); err != nil {
		testContext.Fatalf("latest uninstall: %v %s", err, output)
	}
}

func TestTemporaryVersionRoundTrip(testContext *testing.T) {
	for _, version := range []string{"dev-0123456789ab", "0123456789ab", "v1.2.3-rc.1", "test_build.1+temp"} {
		testContext.Run(version, func(testContext *testing.T) {
			root := scriptFixture(testContext)
			testContext.Setenv("VERSION", version)
			testContext.Setenv("DMCTL_RELEASE_BASE", "")
			testContext.Setenv("DMCTL_FIXTURE_RELEASE_BASE", "https://downloads.example.com/dmctl/prod")
			latest := filepath.Join(root, "remote", "prod", "latest", "version")
			if err := os.MkdirAll(filepath.Dir(latest), 0700); err != nil {
				testContext.Fatal(err)
			}
			writeFixture(testContext, latest, "v1.2.2\n", 0600)
			if output, err := scriptRun(root, "build.sh", "package"); err != nil {
				testContext.Fatalf("temporary package: %v %s", err, output)
			}
			if output, err := scriptRun(root, "publish.sh"); err != nil || !bytes.Contains(output, []byte("latest unchanged")) {
				testContext.Fatalf("temporary publish: %v %s", err, output)
			}
			name := "dmctl-linux-" + runtime.GOARCH
			for _, file := range []string{name, name + ".sha256"} {
				data, err := os.ReadFile(filepath.Join(root, "remote", "prod", version, file))
				if err != nil {
					testContext.Fatal(err)
				}
				writeFixture(testContext, filepath.Join(root, "download", file), string(data), 0600)
			}
			installer := exec.Command("bash", filepath.Join(root, "remote", "prod", version, "install.sh"))
			installer.Env = append(os.Environ(), "VERSION=")
			if output, err := installer.CombinedOutput(); err != nil {
				testContext.Fatalf("temporary install: %v %s", err, output)
			}
			installed, err := os.ReadFile(filepath.Join(root, "installed", "dmctl"))
			if err != nil || string(installed) != "linux/"+runtime.GOARCH+"\n" {
				testContext.Fatalf("incorrect temporary installation: %v %q", err, installed)
			}
			currentLatest, err := os.ReadFile(latest)
			if err != nil || string(currentLatest) != "v1.2.2\n" {
				testContext.Fatal("temporary version changed latest")
			}
			requests, err := os.ReadFile(filepath.Join(root, "requests"))
			if err != nil || bytes.Contains(requests, []byte("/latest")) {
				testContext.Fatal("temporary version accessed latest")
			}
			data, err := os.ReadFile(filepath.Join(root, "download-urls"))
			if err != nil {
				testContext.Fatal(err)
			}
			urls := strings.Fields(string(data))
			if len(urls) != 18 {
				testContext.Fatalf("unexpected download count: %v", urls)
			}
			for _, url := range urls {
				if !strings.HasPrefix(url, "https://downloads.example.com/dmctl/prod/"+version+"/") {
					testContext.Fatalf("unexpected temporary download URL: %s", url)
				}
			}
		})
	}
}

func TestReleaseRejectsUnsafeVersions(testContext *testing.T) {
	for _, version := range []string{"local", ".", "..", "../escape", "test/path", "test?query", "test#fragment", "test name", "-flag", strings.Repeat("a", 65)} {
		testContext.Run(version, func(testContext *testing.T) {
			root := scriptFixture(testContext)
			testContext.Setenv("VERSION", version)
			for _, script := range []string{"build.sh", "publish.sh", "install.sh"} {
				var arguments []string
				if script == "build.sh" {
					arguments = []string{"package"}
				}
				if output, err := scriptRun(root, script, arguments...); err == nil {
					testContext.Fatalf("%s accepted unsafe version %q: %s", script, version, output)
				}
			}
			for _, file := range []string{"requests", "download-urls"} {
				if _, err := os.Stat(filepath.Join(root, file)); !os.IsNotExist(err) {
					testContext.Fatalf("unsafe version reached remote service: %s", file)
				}
			}
		})
	}
}

func TestPackageAndPublishBoundaries(testContext *testing.T) {
	root := scriptFixture(testContext)
	if output, err := scriptRun(root, "build.sh", "package"); err != nil {
		testContext.Fatalf("build: %v %s", err, output)
	}
	directory := filepath.Join(root, "dist/dmctl", os.Getenv("VERSION"))
	for _, target := range []string{"linux-amd64", "linux-arm64", "darwin-amd64", "darwin-arm64", "windows-amd64.exe"} {
		name := "dmctl-" + target
		data, err := os.ReadFile(filepath.Join(directory, name))
		if err != nil {
			testContext.Fatal(err)
		}
		sum, err := os.ReadFile(filepath.Join(directory, name+".sha256"))
		if err != nil || string(sum) != fmt.Sprintf("%x  %s\n", sha256.Sum256(data), name) {
			testContext.Fatal("incorrect package checksum")
		}
	}
	entries, err := os.ReadDir(directory)
	if err != nil || len(entries) != 16 {
		testContext.Fatalf("expected only five dmctl binaries, their checksums, and six release files: %v %+v", err, entries)
	}
	if _, err := scriptRun(root, "build.sh", "package"); err == nil {
		testContext.Fatal("package overwritten")
	}
	if output, err := scriptRun(root, "publish.sh"); err != nil {
		testContext.Fatalf("fixture publish: %v %s", err, output)
	}
	before, err := os.ReadFile(filepath.Join(root, "uploads"))
	if err != nil || !bytes.Contains(before, []byte("dmctl:/prod/v1.2.3+test")) || !bytes.Contains(before, []byte("version dmctl:/prod/latest/ --override")) {
		testContext.Fatal("unexpected upload target")
	}
	writeFixture(testContext, filepath.Join(directory, "dmctl-linux-amd64"), "tampered", 0600)
	if _, err := scriptRun(root, "publish.sh"); err == nil {
		testContext.Fatal("tampered package accepted")
	}
	after, err := os.ReadFile(filepath.Join(root, "uploads"))
	if err != nil || !bytes.Equal(before, after) {
		testContext.Fatal("tampered package uploaded")
	}
}

func TestFailedPackageLeavesNoRelease(testContext *testing.T) {
	root := scriptFixture(testContext)
	testContext.Setenv("BUILD_FAIL", "darwin/amd64")
	if _, err := scriptRun(root, "build.sh", "package"); err == nil {
		testContext.Fatal("failed target ignored")
	}
	entries, err := os.ReadDir(filepath.Join(root, "dist/dmctl"))
	if err != nil || len(entries) != 0 {
		testContext.Fatal("failed package left a partial release")
	}
	testContext.Setenv("BUILD_FAIL", "")
	if output, err := scriptRun(root, "build.sh", "package"); err != nil {
		testContext.Fatalf("same-version rebuild after failure: %v %s", err, output)
	}
}

func TestPackageRejectsCorruptMetadata(testContext *testing.T) {
	for _, filename := range []string{"install.sh", "install.ps1", "commit", "version", "source-state", "SHA256SUMS", "dmctl-linux-amd64.sha256"} {
		testContext.Run(filename, func(testContext *testing.T) {
			root := scriptFixture(testContext)
			if output, err := scriptRun(root, "build.sh", "package"); err != nil {
				testContext.Fatalf("build: %v %s", err, output)
			}
			writeFixture(testContext, filepath.Join(root, "dist/dmctl", os.Getenv("VERSION"), filename), "corrupt\n", 0600)
			if _, err := scriptRun(root, "verify.sh"); err == nil {
				testContext.Fatal("corrupt metadata accepted")
			}
			if _, err := scriptRun(root, "publish.sh"); err == nil {
				testContext.Fatal("corrupt package published")
			}
			if _, err := os.Stat(filepath.Join(root, "requests")); !os.IsNotExist(err) {
				testContext.Fatal("corrupt package reached remote service")
			}
		})
	}
}

func TestPackageDoesNotStealBuildLock(testContext *testing.T) {
	root := scriptFixture(testContext)
	lock := filepath.Join(root, "dist/dmctl", "."+os.Getenv("VERSION")+".lock")
	if err := os.MkdirAll(lock, 0700); err != nil {
		testContext.Fatal(err)
	}
	if _, err := scriptRun(root, "build.sh", "package"); err == nil {
		testContext.Fatal("concurrent build ignored existing lock")
	}
	if _, err := os.Stat(lock); err != nil {
		testContext.Fatal("another build's lock was removed")
	}
}

func TestPackageRejectsSymlink(testContext *testing.T) {
	for _, name := range []string{"install.sh", "SHA256SUMS", "dmctl-linux-amd64"} {
		testContext.Run(name, func(testContext *testing.T) {
			root := scriptFixture(testContext)
			if output, err := scriptRun(root, "build.sh", "package"); err != nil {
				testContext.Fatalf("build: %v %s", err, output)
			}
			path := filepath.Join(root, "dist/dmctl", os.Getenv("VERSION"), name)
			target := filepath.Join(root, "outside-package")
			if err := os.Rename(path, target); err != nil {
				testContext.Fatal(err)
			}
			if err := os.Symlink(target, path); err != nil {
				testContext.Fatal(err)
			}
			if _, err := scriptRun(root, "verify.sh"); err == nil {
				testContext.Fatal("symlink accepted even though content matches")
			}
		})
	}

}

func TestPublishFailureBoundaries(testContext *testing.T) {
	for _, scenario := range []string{"dirty build", "dirty checkout", "source status failure", "existing version", "invalid existence", "upload unknown", "read-back mismatch", "artifact upload unknown", "artifact checksum upload unknown", "artifact read-back mismatch", "artifact checksum mismatch", "bootstrap unknown", "bootstrap mismatch", "latest unknown", "latest mismatch", "redirect"} {
		testContext.Run(scenario, func(testContext *testing.T) {
			root := scriptFixture(testContext)
			if scenario == "dirty build" {
				testContext.Setenv("SOURCE_DIRTY", "yes")
			}
			if output, err := scriptRun(root, "build.sh", "package"); err != nil {
				testContext.Fatalf("build: %v %s", err, output)
			}
			testContext.Setenv("SOURCE_DIRTY", "")
			switch scenario {
			case "dirty checkout":
				testContext.Setenv("SOURCE_DIRTY", "yes")
			case "source status failure":
				testContext.Setenv("SOURCE_STATUS_FAIL", "yes")
			case "existing version":
				testContext.Setenv("EXIST_RESPONSE", `{"exist":true}`)
			case "invalid existence":
				testContext.Setenv("EXIST_RESPONSE", `{"exist":"false"}`)
			case "upload unknown":
				testContext.Setenv("UPLOAD_FAIL", "dmctl-linux-amd64")
			case "read-back mismatch":
				testContext.Setenv("VERIFY_CORRUPT", "prod/"+os.Getenv("VERSION")+"/dmctl-linux-amd64")
			case "artifact upload unknown":
				testContext.Setenv("UPLOAD_FAIL", "dmctl:/prod/latest/dmctl-linux-amd64")
			case "artifact checksum upload unknown":
				testContext.Setenv("UPLOAD_FAIL", "dmctl:/prod/latest/dmctl-linux-amd64.sha256")
			case "artifact read-back mismatch":
				testContext.Setenv("VERIFY_CORRUPT", "prod/latest/dmctl-windows-amd64.exe")
			case "artifact checksum mismatch":
				testContext.Setenv("VERIFY_CORRUPT", "prod/latest/dmctl-windows-amd64.exe.sha256")
			case "latest unknown":
				testContext.Setenv("UPLOAD_FAIL", "latest")
			case "latest mismatch":
				testContext.Setenv("VERIFY_CORRUPT", "prod/latest/version")
			case "bootstrap unknown":
				testContext.Setenv("UPLOAD_FAIL", "dmctl:/prod/latest/install.sh")
			case "bootstrap mismatch":
				testContext.Setenv("VERIFY_CORRUPT", "prod/latest/install.ps1")
			case "redirect":
				testContext.Setenv("DOWNLOAD_STATUS", "302")
			}
			output, err := scriptRun(root, "publish.sh")
			if err == nil {
				testContext.Fatal("unsafe publication succeeded")
			}
			requests, readErr := os.ReadFile(filepath.Join(root, "uploads"))
			if readErr != nil && !os.IsNotExist(readErr) {
				testContext.Fatal(readErr)
			}
			latestWrites := bytes.Count(requests, []byte("version dmctl:/prod/latest/ --override"))
			if strings.HasPrefix(scenario, "latest ") {
				if latestWrites != 1 || !bytes.Contains(output, []byte("do not retry")) || err.(*exec.ExitError).ExitCode() != 8 {
					testContext.Fatalf("ambiguous latest update retried or misreported: %v %s", err, output)
				}
			} else if latestWrites != 0 {
				testContext.Fatal("failed release advanced latest")
			}
			if (strings.HasPrefix(scenario, "bootstrap ") || strings.HasPrefix(scenario, "artifact ")) && (!bytes.Contains(output, []byte("do not retry")) || err.(*exec.ExitError).ExitCode() != 8) {
				testContext.Fatalf("ambiguous latest file update misreported: %v %s", err, output)
			}
			if strings.HasPrefix(scenario, "artifact ") {
				for _, request := range strings.Split(strings.TrimSpace(string(requests)), "\n") {
					if strings.Contains(request, "file upload ") && strings.Contains(request, " dmctl:/prod/latest/ ") && strings.Count(string(requests), request+"\n") != 1 {
						testContext.Fatalf("ambiguous artifact upload retried: %s", request)
					}
				}
			}
			if strings.HasPrefix(scenario, "dirty ") || scenario == "source status failure" || scenario == "existing version" || scenario == "invalid existence" {
				if len(requests) != 0 {
					testContext.Fatal("preflight failure mutated remote storage")
				}
			}
		})
	}
}
