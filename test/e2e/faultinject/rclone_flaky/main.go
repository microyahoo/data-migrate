// Command rclone_flaky wraps the real rclone binary for the e2e suite's
// fault-injection cases. It is installed with --rclone-binary and behaves
// exactly like rclone except that it can make selected RC calls fail, which is
// how the suite reproduces the production "probe stat flaked, listing
// succeeded" race deterministically.
//
// Only "rcd" is proxied: every other invocation (version, lsf subprocesses,
// copy) is exec'd straight through. For "rcd" the shim
//
//  1. starts the real rclone on the configured RC address plus
//     flakyRCPortOffset, so the shim can own the address the Agent polls;
//  2. listens on that address and reverse-proxies to the real rclone;
//  3. fails the first N POSTs to operations/fsinfo and/or operations/stat
//     whose fs/remote matches DATAFLUX_E2E_RCLONE_FAIL_CONTAINS, returning
//     rclone's HTTP error shape with a non-"is a file not a directory" body.
//
// Env:
//
//	DATAFLUX_E2E_RCLONE_REAL            real rclone binary (required)
//	DATAFLUX_E2E_RCLONE_FAIL_FSINFO     number of operations/fsinfo calls to fail
//	DATAFLUX_E2E_RCLONE_FAIL_STAT       number of operations/stat calls to fail
//	DATAFLUX_E2E_RCLONE_FAIL_CONTAINS   only fail calls whose fs or remote
//	                                    contains this substring (empty = all)
package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"os/exec"
	"os/signal"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"time"
)

// flakyRCPortOffset is kept in step with test/framework/testenv/local.go so
// the suite's stale-process cleanup covers the real rclone port too.
const flakyRCPortOffset = 1000

const (
	envReal       = "DATAFLUX_E2E_RCLONE_REAL"
	envFailFsInfo = "DATAFLUX_E2E_RCLONE_FAIL_FSINFO"
	envFailStat   = "DATAFLUX_E2E_RCLONE_FAIL_STAT"
	envContains   = "DATAFLUX_E2E_RCLONE_FAIL_CONTAINS"
)

func main() {
	real := strings.TrimSpace(os.Getenv(envReal))
	if real == "" {
		die("%s is required", envReal)
	}
	args := os.Args[1:]
	// Anything that is not "rcd" (version, lsf, copy, ...) is rclone itself.
	if len(args) == 0 || args[0] != "rcd" {
		runPassthrough(real, args)
		return
	}
	runProxy(real, args)
}

func runPassthrough(real string, args []string) {
	cmd := exec.Command(real, args...)
	cmd.Stdin, cmd.Stdout, cmd.Stderr = os.Stdin, os.Stdout, os.Stderr
	if err := cmd.Run(); err != nil {
		if exit, ok := err.(*exec.ExitError); ok {
			os.Exit(exit.ExitCode())
		}
		die("run %s: %v", real, err)
	}
}

func runProxy(real string, args []string) {
	proxyAddr, realAddr, realArgs, ok := rewriteRCAddr(args)
	if !ok {
		die("rcd invocation has no --rc-addr=host:port: %v", args)
	}

	realCmd := exec.Command(real, realArgs...)
	realCmd.Stdin, realCmd.Stdout, realCmd.Stderr = os.Stdin, os.Stdout, os.Stderr
	if err := realCmd.Start(); err != nil {
		die("start real rclone: %v", err)
	}
	if pidPath := os.Getenv("DATAFLUX_E2E_RCD_PID_FILE"); pidPath != "" {
		if err := os.WriteFile(pidPath, []byte(strconv.Itoa(realCmd.Process.Pid)), 0600); err != nil {
			_ = realCmd.Process.Kill()
			die("write rcd pid: %v", err)
		}
	}
	// Mirror the real process's lifetime: when it exits, the shim exits too, so
	// the Agent's supervisor sees one process to supervise.
	exitCode := make(chan int, 1)
	go func() {
		err := realCmd.Wait()
		code := 0
		if err != nil {
			fmt.Fprintf(os.Stderr, "rclone_flaky: real rclone exited: %v\n", err)
			code = 1
			if exit, ok := err.(*exec.ExitError); ok {
				code = exit.ExitCode()
			}
		}
		exitCode <- code
	}()

	// The Agent's supervisor pings the RC address until it answers; keep the
	// window where the proxy is not listening as short as possible.
	if err := waitTCP(dialAddr(realAddr), 10*time.Second); err != nil {
		_ = realCmd.Process.Kill()
		die("real rclone RC %s never became reachable: %v", realAddr, err)
	}

	inj := newInjector()
	target, err := url.Parse("http://" + dialAddr(realAddr))
	if err != nil {
		die("parse real rclone address: %v", err)
	}
	proxy := httputil.NewSingleHostReverseProxy(target)
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if inj.fail(w, r) {
			return
		}
		proxy.ServeHTTP(w, r)
	})
	ln, err := net.Listen("tcp", proxyAddr)
	if err != nil {
		_ = realCmd.Process.Kill()
		die("listen on RC address %s: %v", proxyAddr, err)
	}
	server := &http.Server{Handler: handler}
	fmt.Fprintf(os.Stderr, "rclone_flaky: proxy %s -> %s (fsinfo=%d stat=%d contains=%q)\n",
		proxyAddr, realAddr, inj.fsinfo, inj.stat, inj.contains)

	// The Agent supervises the shim, not the real rclone, so a SIGTERM sent to
	// the shim must be forwarded. Without this the real rclone is orphaned and
	// keeps holding its RC port after the Agent stops.
	sigCh := make(chan os.Signal, 2)
	signal.Notify(sigCh, syscall.SIGTERM, syscall.SIGINT)
	go func() {
		<-sigCh
		_ = server.Close()
		_ = realCmd.Process.Signal(syscall.SIGTERM)
		select {
		case code := <-exitCode:
			os.Exit(code)
		case <-time.After(5 * time.Second):
			_ = realCmd.Process.Kill()
			os.Exit(1)
		}
	}()

	serveErr := make(chan error, 1)
	go func() { serveErr <- server.Serve(ln) }()
	select {
	case code := <-exitCode:
		_ = server.Close()
		os.Exit(code)
	case err := <-serveErr:
		_ = realCmd.Process.Kill()
		if err != nil && err != http.ErrServerClosed {
			die("proxy: %v", err)
		}
		os.Exit(<-exitCode)
	}
}

func rewriteRCAddr(args []string) (proxyAddr, realAddr string, out []string, ok bool) {
	out = make([]string, 0, len(args))
	for _, arg := range args {
		if !strings.HasPrefix(arg, "--rc-addr=") {
			out = append(out, arg)
			continue
		}
		proxyAddr = strings.TrimPrefix(arg, "--rc-addr=")
		host, portStr, err := net.SplitHostPort(proxyAddr)
		if err != nil {
			return "", "", nil, false
		}
		port, err := strconv.Atoi(portStr)
		if err != nil {
			return "", "", nil, false
		}
		realAddr = net.JoinHostPort(host, strconv.Itoa(port+flakyRCPortOffset))
		out = append(out, "--rc-addr="+realAddr)
		ok = true
	}
	return proxyAddr, realAddr, out, ok
}

func dialAddr(addr string) string {
	host, port, err := net.SplitHostPort(addr)
	if err != nil || host != "" {
		return addr
	}
	return net.JoinHostPort("127.0.0.1", port)
}

type injector struct {
	fsinfo   int64
	stat     int64
	contains string
}

func newInjector() *injector {
	return &injector{
		fsinfo:   envCount(envFailFsInfo),
		stat:     envCount(envFailStat),
		contains: os.Getenv(envContains),
	}
}

func envCount(key string) int64 {
	raw := strings.TrimSpace(os.Getenv(key))
	if raw == "" {
		return 0
	}
	n, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || n < 0 {
		die("%s must be a non-negative integer, got %q", key, raw)
	}
	return n
}

// fail reports whether it answered the request with a synthetic error.
func (i *injector) fail(w http.ResponseWriter, r *http.Request) bool {
	if r.Method != http.MethodPost {
		return false
	}
	var remaining *int64
	switch r.URL.Path {
	case "/operations/fsinfo":
		remaining = &i.fsinfo
	case "/operations/stat":
		remaining = &i.stat
	default:
		return false
	}
	if atomic.LoadInt64(remaining) <= 0 {
		return false
	}
	body, err := io.ReadAll(r.Body)
	if err != nil {
		return false
	}
	r.Body = io.NopCloser(bytes.NewReader(body))
	if !i.matches(body) {
		return false
	}
	if atomic.AddInt64(remaining, -1) < 0 {
		return false
	}
	fmt.Fprintf(os.Stderr, "rclone_flaky: injected %s failure (remaining fsinfo=%d stat=%d)\n",
		r.URL.Path, atomic.LoadInt64(&i.fsinfo), atomic.LoadInt64(&i.stat))
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusInternalServerError)
	// Deliberately not "is a file not a directory": the scan must treat this
	// as an inconclusive probe, not as the single-file signal.
	fmt.Fprintf(w, `{"error":"e2e injected transient failure: input/output error","path":%q,"status":500}`, r.URL.Path)
	return true
}

func (i *injector) matches(body []byte) bool {
	if i.contains == "" {
		return true
	}
	var probe struct {
		FS     string `json:"fs"`
		Remote string `json:"remote"`
	}
	if err := json.Unmarshal(body, &probe); err != nil {
		return false
	}
	return strings.Contains(probe.FS, i.contains) || strings.Contains(probe.Remote, i.contains)
}

func waitTCP(addr string, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	var lastErr error
	for time.Now().Before(deadline) {
		conn, err := net.DialTimeout("tcp", addr, 200*time.Millisecond)
		if err == nil {
			_ = conn.Close()
			return nil
		}
		lastErr = err
		time.Sleep(50 * time.Millisecond)
	}
	return lastErr
}

func die(format string, args ...any) {
	fmt.Fprintf(os.Stderr, "rclone_flaky: "+format+"\n", args...)
	os.Exit(1)
}
