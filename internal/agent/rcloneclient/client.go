// Package rcloneclient wraps the rclone Remote Control API used only inside a
// Worker Agent. Control-plane packages must depend on rclonemodel instead.
package rcloneclient

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime/multipart"
	"net"
	"net/http"
	"net/url"
	"path"
	"sort"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/google/uuid"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"

	agentv1 "github.com/microyahoo/dataflux/gen/dataflux/agent/v1"
	"github.com/microyahoo/dataflux/internal/logging"
	"github.com/microyahoo/dataflux/internal/rclonemodel"
)

type HTTPError = rclonemodel.HTTPError
type JobConfig = rclonemodel.JobConfig
type JobStatus = rclonemodel.JobStatus
type JobList = rclonemodel.JobList
type SizeResult = rclonemodel.SizeResult
type ListItem = rclonemodel.ListItem
type Progress = rclonemodel.Progress

// Client talks to a single rclone rcd instance's RC HTTP API.
type Client struct {
	lg         *zap.Logger // injected process logger (etcd-style); resolved in New
	BaseURL    string      // e.g. "https://worker1:5572"
	User       string
	Pass       string
	HTTPClient *http.Client
	// ExpectedExecuteID pins an independently managed rcd for this Agent lifetime.
	ExpectedExecuteID    string
	discovery            groupDiscovery
	jobListLimitLoggedAt atomic.Int64
	// CopyFileTimeout bounds the complete asynchronous transfer, not a single
	// HTTP request. Zero uses 24 hours; callers can impose a shorter deadline.
	CopyFileTimeout time.Duration
}

// Option is a functional option for configuring a Client.
type Option func(*Client)

// WithLogger injects the process logger (etcd-style lg). Without it New panics
// once logging.Setup has run.
func WithLogger(lg *zap.Logger) Option {
	return func(c *Client) {
		if lg != nil {
			c.lg = lg
		}
	}
}

// New creates a Client with a sane default timeout. Callers should
// supply TLS-enabled BaseURL and credentials in production; see
// --rc-user/--rc-pass/--rc-cert/--rc-key on the worker side.
// Pass WithLogger to inject the process logger. A missing logger panics once
// logging.Setup has run; before Setup (unit tests) it falls back to Nop.
func New(baseURL, user, pass string, opts ...Option) *Client {
	c := &Client{
		BaseURL: baseURL,
		User:    user,
		Pass:    pass,
		HTTPClient: &http.Client{
			Timeout: 30 * time.Second,
		},
	}
	for _, o := range opts {
		o(c)
	}
	c.lg = logging.ResolveLogger("rclone client", c.lg)
	return c
}

// log returns the injected logger, falling back to a no-op logger so a Client
// built without WithLogger never panics.
func (c *Client) log() *zap.Logger {
	if c.lg == nil {
		return zap.NewNop()
	}
	return c.lg
}

// logCtx returns the injected logger with ctx's request fields attached. A
// logger carried in ctx (logging.WithLogger) still takes precedence inside
// FromContextOf.
func (c *Client) logCtx(ctx context.Context) *zap.Logger {
	return logging.FromContextOf(ctx, c.log())
}

// logRequestSummary records the shape of an async RC request when Debug is
// enabled. The full params can be megabytes for a manifest-backed shard (13k
// paths expand to ~27k IncludeRules), so it is never marshaled: only counts
// and a short sample are emitted. Info-level deployments therefore never pay
// the marshal or log-volume cost.
func (c *Client) logRequestSummary(ctx context.Context, operation, srcFs, dstFs string, cfg JobConfig, filter map[string]any) {
	// Check the effective logger's level before building the field-bound
	// context logger: Info deployments should not pay for a clone per request.
	if !logging.Enabled(ctx, c.log(), zapcore.DebugLevel) {
		return
	}
	logger := c.logCtx(ctx)
	filterKind := "none"
	// Derive the kind from the request we actually built, not from cfg: some
	// callers (AsyncSize) never forward FilesFromRaw even if it is set.
	if _, ok := filter["FilesFromRaw"]; ok {
		filterKind = "files-from"
	} else if rules, ok := filter["IncludeRule"].([]string); ok && len(rules) > 0 {
		filterKind = "include"
	}
	// Copy at most three samples into fixed arrays: copying a 13k-element
	// manifest would defeat the summary, and aliasing the caller's slice would
	// make an async log core race with any later mutation.
	var dirSample, fileSample [3]string
	nDirs := copy(dirSample[:], cfg.Dirs)
	nFiles := copy(fileSample[:], cfg.Files)
	logger.Debug("rcloneclient: "+operation+" request",
		zap.Int("files", len(cfg.Files)),
		zap.Int("dirs", len(cfg.Dirs)),
		zap.String("filter", filterKind),
		zap.String("src_fs", srcFs),
		zap.String("dst_fs", dstFs),
		zap.Bool("dry_run", cfg.DryRun),
		zap.Bool("update", cfg.Update),
		zap.Bool("ignore_existing", cfg.IgnoreExisting),
		zap.Int("transfers", cfg.Transfers),
		zap.String("bw_limit", cfg.BWLimit),
		zap.Strings("sample_dirs", dirSample[:nDirs]),
		zap.Strings("sample_files", fileSample[:nFiles]))
}

// jobStartTimeout bounds the sync/copy and operations/size POSTs. Even with
// "_async": true, rclone reads and compiles the whole files-from / IncludeRule
// filter before it writes the jobid response header, so a large manifest can
// take well over the 30s default client timeout and die with "Client.Timeout
// exceeded while awaiting headers" — the job never starts. The scheduler
// bounds these with its own (shorter) handoff context; this is the backstop
// for any caller without a deadline.
const jobStartTimeout = 5 * time.Minute

// call POSTs params as JSON to the given RC path and decodes the JSON
// response into result (if non-nil).
func (c *Client) call(ctx context.Context, path string, params map[string]any, result any) error {
	return c.callWithClient(ctx, c.HTTPClient, path, params, result)
}

// callWithTimeout runs the RC call with a per-request HTTP timeout that
// overrides the shared client's timeout. A zero timeout disables the client
// timeout, so the request is then bounded only by the caller's context
// deadline (used for slow calls such as recursive operations/list).
func (c *Client) callWithTimeout(ctx context.Context, timeout time.Duration, path string, params map[string]any, result any) error {
	cp := *c.HTTPClient
	cp.Timeout = timeout
	if params["_async"] == true {
		cp.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	}
	return c.callWithClient(ctx, &cp, path, params, result)
}

var (
	errBeforeSend      = errors.New("RC request not sent")
	errStartRejected   = errors.New("RC rejected the start before creating a job")
	errFilesFromMinAge = fmt.Errorf("%w: rclone FilesFromRaw cannot be combined with MinAge", errBeforeSend)
)

// StartNotSubmitted recognizes failures before the first connection or an
// explicit rejection by the local RC endpoint. A lost response is ambiguous.
func StartNotSubmitted(err error) bool {
	if errors.Is(err, errBeforeSend) || errors.Is(err, errStartRejected) {
		return true
	}
	var op *net.OpError
	if errors.As(err, &op) && op.Op == "dial" {
		return true
	}
	var response *HTTPError
	if errors.As(err, &response) {
		switch response.StatusCode {
		case http.StatusBadRequest, http.StatusUnauthorized, http.StatusForbidden, http.StatusNotFound,
			http.StatusMethodNotAllowed, http.StatusRequestEntityTooLarge, http.StatusUnsupportedMediaType:
			return true
		}
	}
	return false
}

// rclone loads FilesFromRaw while building the RC filter, before registering
// the async job. Only accept the structured open error for the submitted file.
func classifyFilesFromStartError(err error, endpoint, filesFrom string) error {
	var response *HTTPError
	if filesFrom == "" || !errors.As(err, &response) || response.StatusCode != http.StatusInternalServerError || response.Path != endpoint {
		return err
	}
	var rejection struct {
		Error  string `json:"error"`
		Path   string `json:"path"`
		Status int    `json:"status"`
		Input  struct {
			Async  bool `json:"_async"`
			Filter struct {
				FilesFromRaw []string `json:"FilesFromRaw"`
			} `json:"_filter"`
		} `json:"input"`
	}
	if json.Unmarshal([]byte(response.Body), &rejection) == nil && rejection.Path == endpoint && rejection.Status == response.StatusCode &&
		rejection.Input.Async && len(rejection.Input.Filter.FilesFromRaw) == 1 && rejection.Input.Filter.FilesFromRaw[0] == filesFrom {
		openError := "open " + filesFrom + ": "
		switch rejection.Error {
		case openError + "no such file or directory", openError + "permission denied":
			return fmt.Errorf("%w: %w", errStartRejected, err)
		}
	}
	return err
}

const maxJobResponseBytes = 4 << 20

func (c *Client) callWithClient(ctx context.Context, client *http.Client, path string, params map[string]any, result any) error {
	body, err := json.Marshal(params)
	if err != nil {
		return fmt.Errorf("marshal rc params: %w", err)
	}
	url := c.BaseURL + "/" + path
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("build rc request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	if c.User != "" {
		req.SetBasicAuth(c.User, c.Pass)
	}
	if err := ctx.Err(); err != nil {
		return fmt.Errorf("%w: %w", errBeforeSend, err)
	}
	resp, err := client.Do(req)
	if err != nil {
		return fmt.Errorf("rc call %s: %w", path, err)
	}
	defer resp.Body.Close()
	if decoder, ok := result.(interface{ decodeRCResponse(io.Reader) error }); ok && resp.StatusCode < 300 {
		if err := decoder.decodeRCResponse(resp.Body); err != nil {
			return fmt.Errorf("decode rc response from %s: %w", path, err)
		}
		return nil
	}
	var reader io.Reader = resp.Body
	boundedResponse := path == "job/status" || path == "job/list" || path == "rc/noop"
	if boundedResponse {
		reader = io.LimitReader(reader, maxJobResponseBytes+1)
	}
	data, err := io.ReadAll(reader)
	if boundedResponse && len(data) > maxJobResponseBytes {
		err := fmt.Errorf("rc %s response exceeds %d bytes", path, maxJobResponseBytes)
		if path == "job/list" {
			c.logJobDiscoveryLimit(err)
		}
		return err
	}
	if err != nil {
		return fmt.Errorf("read rc response: %w", err)
	}
	if resp.StatusCode >= 300 && resp.StatusCode != 202 {
		return &HTTPError{Path: path, StatusCode: resp.StatusCode, Body: string(data)}
	}
	if result != nil && len(data) > 0 {
		if err := json.Unmarshal(data, result); err != nil {
			return fmt.Errorf("decode rc response from %s: %w", path, err)
		}
	}
	return nil
}

func (c *Client) logJobDiscoveryLimit(err error) {
	now := time.Now().UnixNano()
	last := c.jobListLimitLoggedAt.Load()
	if now-last >= int64(time.Minute) && c.jobListLimitLoggedAt.CompareAndSwap(last, now) {
		c.log().Warn("rclone job discovery blocked", logging.Err(err))
	}
}

// idempotentRetries is the number of extra attempts for read-only RC calls
// that hit a transient connection error (see isTransientConnErr).
const idempotentRetries = 2

// callIdempotent wraps call with retries on transient connection errors.
// Only safe for read-only endpoints (job/status, core/stats, rc/noop): the
// scheduler polls these on a ticker, and rclone rcd closes idle keep-alive
// connections, so a pooled-but-dead connection surfaces as "EOF" /
// "connection reset". Re-issuing the request on a fresh connection recovers
// transparently. Never use this for job-starting calls (sync/copy, copyfile),
// where a retry could double-start work.
func (c *Client) callIdempotent(ctx context.Context, path string, params map[string]any, result any) error {
	var err error
	for attempt := 0; attempt <= idempotentRetries; attempt++ {
		err = c.call(ctx, path, params, result)
		if err == nil || !isTransientConnErr(err) {
			return err
		}
		if ctx.Err() != nil {
			return err
		}
		c.logCtx(ctx).Warn("rcloneclient: transient connection error; retrying the request",
			zap.String("path", path),
			zap.Int("attempt", attempt+1),
			zap.Int("max_attempts", idempotentRetries+1),
			logging.Err(err))
		select {
		case <-ctx.Done():
			return err
		case <-time.After(time.Duration(attempt+1) * 100 * time.Millisecond):
		}
	}
	return err
}

// isTransientConnErr reports whether err is a connection-level failure that is
// safe to retry for an idempotent request: a reused keep-alive connection the
// server already closed (io.EOF), a reset/broken pipe, or net/http's own
// "server closed idle connection" retry signal.
func isTransientConnErr(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) ||
		errors.Is(err, syscall.ECONNRESET) || errors.Is(err, syscall.EPIPE) {
		return true
	}
	// net/http wraps some of these as unexported error types; fall back to
	// matching the well-known messages it produces on connection reuse.
	msg := err.Error()
	for _, s := range []string{"EOF", "connection reset", "broken pipe", "server closed idle connection", "unexpected EOF"} {
		if strings.Contains(msg, s) {
			return true
		}
	}
	return false
}

// AsyncCopy starts "sync/copy" (srcFs -> dstFs, one directional copy,
// content on dstFs not present on srcFs is left untouched) in the
// background and returns the rclone jobid to poll via JobStatus.
// cfg controls bandwidth and concurrency; zero values use rclone defaults.
//
// If cfg.Files is non-empty, rclone is scoped to exactly those paths via
// one IncludeRule per path; cfg.Dirs likewise via "dir/**" rules. Entries
// that carry the srcFs prefix (e.g. absolute local paths from a manifest)
// are relativized against srcFs first: rclone filters match paths relative
// to the transfer root, so a full absolute path would never match and the
// job would silently succeed while transferring nothing.
// Otherwise filterPrefix, when set, applies an IncludeRule of "<prefix>**".
func (c *Client) AsyncCopy(ctx context.Context, srcFs, dstFs, filterPrefix, statsGroup string, cfg JobConfig) (int64, error) {
	if cfg.FilesFromRaw != "" && cfg.MinAge != "" {
		return 0, errFilesFromMinAge
	}
	// Single-directory fast path: a shard scoped to exactly one directory (no
	// file list, no files-from manifest, no prefix) is far cheaper as a copy
	// rooted inside that directory than as an IncludeRule over the parent. The
	// IncludeRule form makes rclone walk the whole parent tree and reject every
	// sibling ("X: Excluded"); descending srcFs/dstFs lets it traverse only the
	// target subtree. Both sides descend together so the layout is preserved.
	if cfg.FilesFromRaw == "" && len(cfg.Files) == 0 && filterPrefix == "" && len(cfg.Dirs) == 1 {
		if rel := strings.Trim(RelToFsRoot(srcFs, cfg.Dirs[0]), "/"); rel != "" {
			srcFs = JoinFsPath(srcFs, rel)
			dstFs = JoinFsPath(dstFs, rel)
			cfg.Dirs = nil
		}
	}
	params := map[string]any{
		"srcFs":  srcFs,
		"dstFs":  dstFs,
		"_async": true,
	}
	if statsGroup != "" {
		params["_group"] = statsGroup
	}
	filter := make(map[string]any)
	// FilesFromRaw fully replaces the IncludeRule filter: rclone reads the
	// listed paths directly instead of walking the source tree and testing
	// every entry against include rules (which is what spams "Excluded (Path
	// Filter)" on large trees). Only one of the two is ever sent.
	if cfg.FilesFromRaw != "" {
		filter["FilesFromRaw"] = []string{cfg.FilesFromRaw}
	} else if rules := includeRules(srcFs, cfg.Dirs, cfg.Files, filterPrefix, cfg.KnownFiles); len(rules) > 0 {
		filter["IncludeRule"] = rules
	}
	if cfg.MinAge != "" {
		filter["MinAge"] = cfg.MinAge
	}
	if len(filter) > 0 {
		params["_filter"] = filter
	}
	// Forward tuning config to rclone via the _config block so each job
	// can have its own bandwidth limit and concurrency settings.
	rcCfg, err := jobBandwidthConfig(cfg)
	if err != nil {
		return 0, fmt.Errorf("configure copy bandwidth: %w", err)
	}
	if cfg.Transfers > 0 && cfg.BWLimit == "" {
		rcCfg["Transfers"] = cfg.Transfers
	}
	if cfg.Checkers > 0 {
		rcCfg["Checkers"] = cfg.Checkers
	}
	// 同名冲突策略：RC _config 的 key 与 options/get 返回的字段名一致（PascalCase Go
	// 结构体字段名），不是 CLI flag 名也不是 snake_case。
	if cfg.Update {
		rcCfg["UpdateOlder"] = true
	}
	if cfg.IgnoreExisting {
		rcCfg["IgnoreExisting"] = true
	}
	if cfg.CheckSum {
		rcCfg["CheckSum"] = true
	}
	if cfg.IgnoreTimes {
		rcCfg["IgnoreTimes"] = true
	}
	if cfg.MultiThreadCutoff != "" {
		rcCfg["MultiThreadCutoff"] = cfg.MultiThreadCutoff
	}
	if cfg.MultiThreadStreams > 0 {
		rcCfg["MultiThreadStreams"] = cfg.MultiThreadStreams
		// MultiThreadSet marks multi-thread-streams as explicitly requested.
		// Without it rclone silently disables multi-thread copy for local→local
		// transfers (fs/operations/multithread.go: the "both local and not
		// explicitly set" guard), so large files fall back to single-stream and
		// run much slower than an equivalent CLI copy that sets the flag.
		rcCfg["MultiThreadSet"] = true
	}
	if cfg.NoUpdateModTime != nil {
		rcCfg["NoUpdateModTime"] = *cfg.NoUpdateModTime
	}
	if cfg.Metadata {
		rcCfg["Metadata"] = true
	}
	if cfg.Links {
		rcCfg["Links"] = true
	}
	if cfg.NoTraverse {
		rcCfg["NoTraverse"] = true
	}
	if cfg.DryRun {
		rcCfg["DryRun"] = true
	}
	if len(rcCfg) > 0 {
		params["_config"] = rcCfg
	}
	c.logRequestSummary(ctx, "sync/copy", srcFs, dstFs, cfg, filter)
	var result jobStart
	if err := c.callWithTimeout(ctx, jobStartTimeout, "sync/copy", params, &result); err != nil {
		err = classifyFilesFromStartError(err, "sync/copy", cfg.FilesFromRaw)
		c.stopUncertainJobGroup(statsGroup, err)
		return 0, err
	}
	return c.startedJob(result)
}

// AsyncMove mirrors AsyncCopy but invokes sync/move, which atomically copies
// and deletes the source after verification. Used for landing (data tiering)
// tasks. Conflict-strategy config (Update/IgnoreExisting/etc.) is omitted:
// move semantics are "copy + verify + delete source", with no "keep which side"
// choice at the target.
func (c *Client) AsyncMove(ctx context.Context, srcFs, dstFs, filterPrefix, statsGroup string, cfg JobConfig) (int64, error) {
	if cfg.FilesFromRaw != "" && cfg.MinAge != "" {
		return 0, errFilesFromMinAge
	}
	// Single-directory fast path: descend srcFs/dstFs so rclone traverses only
	// the target subtree instead of walking the parent and rejecting siblings.
	if cfg.FilesFromRaw == "" && len(cfg.Files) == 0 && filterPrefix == "" && len(cfg.Dirs) == 1 {
		if rel := strings.Trim(RelToFsRoot(srcFs, cfg.Dirs[0]), "/"); rel != "" {
			srcFs = JoinFsPath(srcFs, rel)
			dstFs = JoinFsPath(dstFs, rel)
			cfg.Dirs = nil
		}
	}
	params := map[string]any{
		"srcFs":  srcFs,
		"dstFs":  dstFs,
		"_async": true,
	}
	if statsGroup != "" {
		params["_group"] = statsGroup
	}
	filter := make(map[string]any)
	if cfg.FilesFromRaw != "" {
		filter["FilesFromRaw"] = []string{cfg.FilesFromRaw}
	} else if rules := includeRules(srcFs, cfg.Dirs, cfg.Files, filterPrefix, cfg.KnownFiles); len(rules) > 0 {
		filter["IncludeRule"] = rules
	}
	if cfg.MinAge != "" {
		filter["MinAge"] = cfg.MinAge
	}
	if len(filter) > 0 {
		params["_filter"] = filter
	}
	rcCfg, err := jobBandwidthConfig(cfg)
	if err != nil {
		return 0, fmt.Errorf("configure move bandwidth: %w", err)
	}
	if cfg.Transfers > 0 && cfg.BWLimit == "" {
		rcCfg["Transfers"] = cfg.Transfers
	}
	if cfg.Checkers > 0 {
		rcCfg["Checkers"] = cfg.Checkers
	}
	if cfg.MultiThreadCutoff != "" {
		rcCfg["MultiThreadCutoff"] = cfg.MultiThreadCutoff
	}
	if cfg.MultiThreadStreams > 0 {
		rcCfg["MultiThreadStreams"] = cfg.MultiThreadStreams
		rcCfg["MultiThreadSet"] = true
	}
	if cfg.NoUpdateModTime != nil {
		rcCfg["NoUpdateModTime"] = *cfg.NoUpdateModTime
	}
	if cfg.Metadata {
		rcCfg["Metadata"] = true
	}
	if cfg.Links {
		rcCfg["Links"] = true
	}
	if cfg.NoTraverse {
		rcCfg["NoTraverse"] = true
	}
	if cfg.DryRun {
		rcCfg["DryRun"] = true
	}
	if len(rcCfg) > 0 {
		params["_config"] = rcCfg
	}
	c.logRequestSummary(ctx, "sync/move", srcFs, dstFs, cfg, filter)
	var result jobStart
	if err := c.callWithTimeout(ctx, jobStartTimeout, "sync/move", params, &result); err != nil {
		err = classifyFilesFromStartError(err, "sync/move", cfg.FilesFromRaw)
		c.stopUncertainJobGroup(statsGroup, err)
		return 0, err
	}
	return c.startedJob(result)
}

// includeRules builds the rclone IncludeRule list a shard scopes to:
// directory prefixes become "dir/**", an explicit file list is passed
// through, else a single filterPrefix+"**" (empty = no rule).
//
// When knownFiles is true the caller has confirmed that every entry in
// files is a regular file (not a directory). In that case only the exact
// match rule "/p" is emitted, skipping the redundant "/p/**" glob.
//
// All entries are relativized against fsRoot first: rclone matches filter
// patterns against paths relative to the transfer root (a leading "/"
// anchors to the transfer root, NOT the filesystem root), so an entry that
// still carries the srcFs prefix can never match. Entries equal to fsRoot
// itself are dropped — they denote the whole tree, i.e. no filter.
func includeRules(fsRoot string, dirs, files []string, filterPrefix string, knownFiles bool) []string {
	switch {
	case len(dirs) > 0:
		rules := make([]string, 0, len(dirs))
		for _, d := range dirs {
			dir := RelToFsRoot(fsRoot, d)
			if dir == "" {
				continue
			}
			if dir[len(dir)-1] != '/' {
				dir += "/"
			}
			rules = append(rules, dir+"**")
		}
		return rules
	case len(files) > 0:
		// Each entry may be a file or a directory; we don't know which at
		// this point. Emit both "/p" (matches the exact file) and "/p/**"
		// (recursively matches everything inside if it turns out to be a
		// directory). The directory variant is harmless for actual files:
		// "/down.sh/**" never matches anything. The leading "/" anchors
		// patterns to the transfer root, preventing rclone from performing
		// a full tree walk.
		//
		// When knownFiles is true the caller has already verified that each
		// path is a regular file, so we skip the "/p/**" glob.
		cap := len(files) * 2
		if knownFiles {
			cap = len(files)
		}
		rules := make([]string, 0, cap)
		for _, f := range files {
			p := RelToFsRoot(fsRoot, f)
			if p == "" {
				continue
			}
			p = strings.TrimRight(p, "/")
			// Ensure the pattern has a leading slash for anchoring
			if p != "" && p[0] != '/' {
				p = "/" + p
			}
			rules = append(rules, p)
			if !knownFiles {
				rules = append(rules, p+"/**")
			}
		}
		return rules
	case filterPrefix != "":
		if prefix := RelToFsRoot(fsRoot, filterPrefix); prefix != "" {
			return []string{prefix + "**"}
		}
	}
	return nil
}

// RelToFsRoot strips the fsRoot prefix from p when p carries it (e.g. a
// manifest line holding an absolute local path while srcFs is that same
// root). The result keeps a leading "/" so the pattern stays anchored to
// the transfer root. Paths already relative to fsRoot are returned
// unchanged, so the function is idempotent.
func RelToFsRoot(fsRoot, p string) string {
	// A per-job connection string (e.g. "s,disable_hashcheck=false:/data")
	// changes the spec text without changing the root, so prefix matching has
	// to compare against the bare remote name. Manifest and filter paths never
	// carry those options, so only the root side needs normalizing.
	fsRoot = stripFsConnectionOptions(fsRoot)
	root := strings.TrimRight(fsRoot, "/")
	if root == "" {
		// fsRoot is "/" (or empty): filter paths are relative to it, so a
		// single leading "/" is the only prefix to drop.
		return strings.TrimPrefix(p, "/")
	}
	if p == root || p == fsRoot {
		return ""
	}
	if strings.HasPrefix(p, root+"/") {
		return p[len(root):]
	}
	// Remote form: root ends with ":" (e.g. "s3box:"), path continues
	// without an intermediate "/" (e.g. "s3box:bucket/a.txt").
	if strings.HasSuffix(root, ":") && strings.HasPrefix(p, root) {
		return "/" + p[len(root):]
	}
	return p
}

// stripFsConnectionOptions removes connection-string options from a remote
// spec so two spellings of the same fs compare equal:
//
//	s,disable_hashcheck=false:/data -> s:/data
//
// Options live between the remote name and the colon. A string without a
// colon is a bare path and is returned unchanged; an option list without "="
// is not a connection string we generate, so it is left alone rather than
// guessing at a path that merely contains a comma.
func stripFsConnectionOptions(fs string) string {
	colon := strings.IndexByte(fs, ':')
	if colon <= 0 {
		return fs
	}
	comma := strings.IndexByte(fs[:colon], ',')
	if comma <= 0 || !strings.Contains(fs[comma+1:colon], "=") {
		return fs
	}
	// Remote names cannot contain a slash, so a name part that does is a local
	// path that merely contains a comma and a colon.
	if strings.ContainsAny(fs[:comma], `/\`) {
		return fs
	}
	return fs[:comma] + fs[colon:]
}

// JoinFsPath descends an rclone Fs into one of its subdirectories, returning
// a new Fs rooted there. It is the inverse of RelToFsRoot and covers every Fs
// form the platform emits:
//
//	local absolute   "/root"        + "test" -> "/root/test"
//	local root       "/"            + "test" -> "/test"
//	remote+path      "r:bucket/p"   + "dir"  -> "r:bucket/p/dir/"
//	remote bucket    "r:bucket"     + "dir"  -> "r:bucket/dir/"
//	bare remote root "r:"           + "dir"  -> "r:dir"
//	sftp absolute    "h:/home/u"    + "sub"  -> "h:/home/u/sub/"
//
// sub may be given relative to fsRoot or still carrying fsRoot's prefix (the
// call is idempotent, mirroring RelToFsRoot). A sub that is empty or denotes
// the root itself leaves fsRoot unchanged.
func JoinFsPath(fsRoot, sub string) string {
	rel := strings.Trim(RelToFsRoot(fsRoot, sub), "/")
	if rel == "" {
		return fsRoot
	}
	root := strings.TrimRight(fsRoot, "/")
	if root == "" {
		// fsRoot is "/" or empty: sub is relative to the filesystem root.
		return "/" + rel
	}
	if strings.HasSuffix(root, ":") {
		// Bare remote root "r:" joins without an intervening slash.
		return WithDirectoryMarker(root + rel)
	}
	return WithDirectoryMarker(root + "/" + rel)
}

// WithDirectoryMarker makes a remote directory path explicit for rclone.
// A bucket path can name both an object and a prefix directory; without the
// trailing slash rclone resolves the unslashed path to the same-named object
// and fails with "is a file not a directory". Local paths and bare or
// bucket-only remote roots ("r:", "r:bucket") have no such ambiguity and
// stay unchanged.
func WithDirectoryMarker(fs string) string {
	colon := strings.IndexByte(fs, ':')
	if colon <= 0 || colon == len(fs)-1 {
		return fs
	}
	path := fs[colon+1:]
	if !strings.Contains(path, "/") || strings.HasSuffix(path, "/") {
		return fs
	}
	return fs + "/"
}

// WithLinks returns fs with the local backend's links option set, so listing
// it shows each symlink as a "<name>.rclonelink" entry instead of hiding it.
// That is the name the copy filter has to match under rclone --links. The
// option lives in the connection string because the remote-control global
// config only reaches rclone's main options. The copy itself keeps sending
// Links in the global config: setting it on a local destination fs as well
// would store .rclonelink files there instead of restoring real symlinks.
func WithLinks(fs string, links bool) string {
	if !links {
		return fs
	}
	remote, rest, found := strings.Cut(fs, ":")
	switch {
	case !found || strings.HasPrefix(fs, "/"):
		// Bare local path.
		return ":local,links:" + fs
	case remote == "":
		// On-the-fly fs (":local,opt:/path"): append to its parameter list.
		kind, path, _ := strings.Cut(rest, ":")
		return ":" + kind + ",links:" + path
	case strings.Contains(remote, ","):
		return remote + ",links:" + rest
	default:
		return remote + ",links=true:" + rest
	}
}

// SplitSingleFileSource splits an fs spec that points at a single file into its
// parent directory and file name, so a copy can run as fs=parent +
// files-from=[leaf]. It handles both "remote:bucket/path/file" and bare local
// paths. ok is false when there is no separable file component (e.g. a bare
// remote root like "remote:").
func SplitSingleFileSource(fs string) (parent, leaf string, ok bool) {
	fs = strings.TrimRight(strings.TrimSpace(fs), "/")
	prefix := ""
	rest := fs
	if colon := strings.IndexByte(fs, ':'); colon >= 0 {
		prefix = fs[:colon+1]
		rest = fs[colon+1:]
	}
	rest = strings.TrimRight(rest, "/")
	slash := strings.LastIndexByte(rest, '/')
	if slash < 0 {
		// "remote:file" — parent is the remote root, leaf is the whole path.
		if prefix == "" || rest == "" {
			return "", "", false
		}
		return prefix, rest, true
	}
	leaf = rest[slash+1:]
	if leaf == "" {
		return "", "", false
	}
	return prefix + rest[:slash], leaf, true
}

// AsyncSize starts an async "operations/size" over fs, optionally scoped
// to the shard's Dirs/Files via an IncludeRule filter, and returns the
// rclone jobid. Poll JobStatus until Finished, then decode Output into a
// SizeResult for the file count and byte total. size transfers no data,
// so bandwidth/concurrency tuning is irrelevant and not forwarded.
func (c *Client) AsyncSize(ctx context.Context, fs, filterPrefix, statsGroup string, cfg JobConfig) (int64, error) {
	params := map[string]any{
		"fs":     fs,
		"_async": true,
	}
	if statsGroup != "" {
		params["_group"] = statsGroup
	}
	filter := map[string]any{}
	if rules := includeRules(fs, cfg.Dirs, cfg.Files, filterPrefix, cfg.KnownFiles); len(rules) > 0 {
		filter["IncludeRule"] = rules
	}
	if len(filter) > 0 {
		params["_filter"] = filter
	}
	c.logRequestSummary(ctx, "operations/size", fs, "", cfg, filter)
	var result jobStart
	if err := c.callWithTimeout(ctx, jobStartTimeout, "operations/size", params, &result); err != nil {
		c.stopUncertainJobGroup(statsGroup, err)
		return 0, err
	}
	return c.startedJob(result)
}

type jobStart struct {
	JobID     int64  `json:"jobid"`
	ExecuteID string `json:"executeId"`
}

// AcceptedInNewGeneration identifies an acknowledged submission to a replacement daemon.
type AcceptedInNewGeneration struct {
	ExecuteID string
	JobID     int64
}

func (e *AcceptedInNewGeneration) Error() string {
	return fmt.Sprintf("rclone accepted job %d in a replacement generation %q", e.JobID, e.ExecuteID)
}

func (c *Client) startedJob(job jobStart) (int64, error) {
	if job.JobID <= 0 {
		return 0, fmt.Errorf("rclone returned invalid job ID %d", job.JobID)
	}
	if c.ExpectedExecuteID != "" && job.ExecuteID != c.ExpectedExecuteID {
		if job.ExecuteID == "" {
			return 0, errors.New("rclone start response lacks executeId")
		}
		return 0, &AcceptedInNewGeneration{ExecuteID: job.ExecuteID, JobID: job.JobID}
	}
	return job.JobID, nil
}

// StopGroup cancels only the uniquely named operation. Callers still need to
// observe a terminal job status before reporting that a stop succeeded.
func (c *Client) StopGroup(ctx context.Context, group string) error {
	if group == "" {
		return errors.New("rclone job group is required")
	}
	return c.call(ctx, "job/stopgroup", map[string]any{"group": group}, nil)
}

// CopyFile copies one object and waits for the asynchronous rclone job. A
// synchronous operations/copyfile request does not return headers until the
// transfer completes, so the shared 30-second HTTP timeout breaks large-file
// manifest staging even while rclone is still making progress.
func (c *Client) CopyFile(ctx context.Context, srcFs, srcRemote, dstFs, dstRemote string) error {
	timeout := c.CopyFileTimeout
	if timeout <= 0 {
		timeout = 24 * time.Hour
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	started := time.Now()
	group := "manifest-copy-" + uuid.NewString()
	params := map[string]any{
		"srcFs":     srcFs,
		"srcRemote": srcRemote,
		"dstFs":     dstFs,
		"dstRemote": dstRemote,
		"_async":    true,
		"_group":    group,
	}
	var result jobStart
	if err := c.callWithTimeout(ctx, jobStartTimeout, "operations/copyfile", params, &result); err != nil {
		// The response may be lost after rclone started the job. Do not submit
		// another copy; try to stop the uniquely tagged job before returning.
		c.stopCopyFileGroup(group)
		return err
	}
	if _, startErr := c.startedJob(result); startErr != nil {
		c.stopCopyFileGroup(group)
		return startErr
	}
	c.logCtx(ctx).Info("rcloneclient: copyfile job started",
		zap.Int64("job_id", result.JobID),
		zap.String("src_fs", srcFs),
		zap.String("src_remote", srcRemote),
		zap.String("dst_fs", dstFs),
		zap.String("dst_remote", dstRemote),
		zap.Float64("timeout_ms", float64(timeout)/float64(time.Millisecond)))
	finished := false
	defer func() {
		if finished {
			return
		}
		// Cancellation or a failed status request must not leave an untracked
		// transfer writing into a file that a later retry may reuse.
		stopCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if c.ExpectedExecuteID != "" {
			if err := c.StopGroup(stopCtx, group); err != nil {
				c.log().Warn("stop copyfile", zap.String("group", group), logging.Err(err))
			}
			return
		}
		if err := c.JobStop(stopCtx, result.JobID); err != nil {
			c.logCtx(ctx).Warn("rcloneclient: stopping the copyfile job after an interrupted wait failed",
				zap.Int64("job_id", result.JobID),
				logging.Err(err))
		}
	}()
	lastLog := time.Now()
	for {
		status, err := c.JobStatus(ctx, result.JobID)
		if err != nil {
			return fmt.Errorf("poll copyfile job %d: %w", result.JobID, err)
		}
		if c.ExpectedExecuteID != "" && status.Group != group {
			return fmt.Errorf("copyfile job %d group changed", result.JobID)
		}
		if status.Finished {
			finished = true
			c.logCtx(ctx).Info("rcloneclient: copyfile job finished",
				zap.Int64("job_id", result.JobID),
				zap.Bool("success", status.Success),
				zap.Float64("elapsed_ms", float64(time.Since(started))/float64(time.Millisecond)),
				logging.OptString("error", status.Error))
			if !status.Success {
				return fmt.Errorf("copyfile job %d failed: %s", result.JobID, strings.TrimSpace(status.Error))
			}
			return nil
		}
		if time.Since(lastLog) >= 30*time.Second {
			c.logCtx(ctx).Debug("rcloneclient: copyfile job still running",
				zap.Int64("job_id", result.JobID),
				zap.Float64("elapsed_ms", float64(time.Since(started))/float64(time.Millisecond)),
				zap.String("src_fs", srcFs),
				zap.String("src_remote", srcRemote),
				zap.String("dst_fs", dstFs),
				zap.String("dst_remote", dstRemote))
			lastLog = time.Now()
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("wait for copyfile job %d: %w", result.JobID, ctx.Err())
		case <-time.After(500 * time.Millisecond):
		}
	}
}

func (c *Client) stopCopyFileGroup(group string) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if c.ExpectedExecuteID != "" {
		if err := c.StopGroup(ctx, group); err != nil {
			c.log().Warn("stop copyfile", zap.String("group", group), logging.Err(err))
		}
		return
	}
	job, err := c.UniqueJobByGroup(ctx, group)
	if err == nil && !job.Finished {
		err = c.JobStop(ctx, job.ID)
	}
	if err != nil {
		c.log().Error("rcloneclient: copyfile submission is uncertain and cleanup failed; the request will not be retried automatically",
			zap.String("group", group),
			logging.Err(err))
	}
}

// stopUncertainJobGroup best-effort stops any job rclone created for an async
// start whose response we never received (timeout/5xx). A timed-out sync/copy
// can still be running in rclone, and the scheduler's retry would add another
// full-tree copy on top of it. Cleanup uses its own context because the start
// context may already be canceled.
func (c *Client) stopUncertainJobGroup(group string, startErr error) {
	// Independent Agents recover the original job by group when the start
	// response is lost. Leave that job running for reconciliation.
	if c.ExpectedExecuteID != "" || group == "" || StartNotSubmitted(startErr) {
		return
	}
	// Keep the cleanup budget short: this runs synchronously before the failed
	// attempt is reported, and the worker is already under load when a start
	// times out.
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	jobs, err := c.runningJobsByGroup(ctx, group)
	if err != nil {
		c.log().Warn("rcloneclient: uncertain job cleanup failed",
			zap.String("group", group),
			logging.Err(err))
		return
	}
	for _, job := range jobs {
		if job.Finished {
			continue
		}
		if err := c.JobStop(ctx, job.ID); err != nil {
			c.log().Warn("rcloneclient: stopping uncertain job failed",
				zap.String("group", group),
				zap.Int64("job_id", job.ID),
				logging.Err(err))
		}
	}
}

// JobStatus is the decoded response of the RC "job/status" call.
var (
	ErrJobGroupNotFound  = errors.New("rclone job group not found")
	ErrJobGroupAmbiguous = errors.New("rclone job group is ambiguous")
	// ErrJobNotFound reports that rclone's job table no longer knows the job.
	// A finished async job is removed after --rc-job-expire-duration and a
	// restarted rcd starts with an empty table, so this is permanent: polling
	// the same Job ID again can never recover its terminal status.
	ErrJobNotFound = errors.New("rclone job not found")
)

// IsJobNotFound reports whether err is job/status's "job not found" response.
func IsJobNotFound(err error) bool {
	var httpErr *HTTPError
	if !errors.As(err, &httpErr) || httpErr.Path != "job/status" {
		return false
	}
	return httpErr.StatusCode == http.StatusInternalServerError &&
		strings.Contains(strings.ToLower(httpErr.Body), "job not found")
}

// ListJobs returns the current rclone process generation's known Job IDs.
func (c *Client) ListJobs(ctx context.Context) (*JobList, error) {
	if c.ExpectedExecuteID != "" {
		return c.observeJobList(ctx, true)
	}
	var result JobList
	if err := c.callIdempotent(ctx, "job/list", map[string]any{}, &result); err != nil {
		return nil, err
	}
	return &result, nil
}

// Independent recovery needs the execution ID and the complete job ID array.
// Stream the list so the redundant running/finished arrays and the wire JSON
// do not occupy memory or count toward the limit for ordinary RC responses.
func (c *Client) observeJobList(ctx context.Context, includeIDs bool) (*JobList, error) {
	result := jobListObservation{includeIDs: includeIDs}
	if err := c.callIdempotent(ctx, "job/list", map[string]any{}, &result); err != nil {
		if errors.Is(err, errDiscoveryLimit) {
			c.logJobDiscoveryLimit(err)
		}
		return nil, err
	}
	if result.ExecuteID != c.ExpectedExecuteID {
		return nil, fmt.Errorf("rclone generation changed from %q to %q", c.ExpectedExecuteID, result.ExecuteID)
	}
	return &result.JobList, nil
}

// JobsByGroup resolves all Jobs whose status reports the requested rclone
// group. job/list itself only returns IDs, so recovery intentionally performs
// job/status for each ID. This is safe because both endpoints are read-only.
func (c *Client) JobsByGroup(ctx context.Context, group string) ([]JobStatus, error) {
	if group == "" {
		return nil, fmt.Errorf("rclone job group is empty")
	}
	list, err := c.ListJobs(ctx)
	if err != nil {
		return nil, err
	}
	matches := make([]JobStatus, 0, 1)
	for _, jobID := range list.JobIDs {
		status, err := c.JobStatus(ctx, jobID)
		if err != nil {
			// job/list and job/status race with --rc-job-expire-duration:
			// a job can vanish between the two calls. Skip it and keep
			// scanning; aborting here would make cleanup a no-op exactly
			// when the table is churning.
			if errors.Is(err, ErrJobNotFound) {
				continue
			}
			return nil, fmt.Errorf("inspect rclone job %d: %w", jobID, err)
		}
		if status.Group == group {
			matches = append(matches, *status)
		}
	}
	return matches, nil
}

// runningJobsByGroup is the cleanup view of JobsByGroup: only running jobs can
// still be stopped, so it avoids one job/status probe per finished job that
// --rc-job-expire-duration has not reaped yet. Recovery keeps using
// JobsByGroup because a finished job still carries the terminal result.
func (c *Client) runningJobsByGroup(ctx context.Context, group string) ([]JobStatus, error) {
	if group == "" {
		return nil, fmt.Errorf("rclone job group is empty")
	}
	list, err := c.ListJobs(ctx)
	if err != nil {
		return nil, err
	}
	ids := list.RunningIDs
	if len(list.RunningIDs) == 0 && len(list.FinishedIDs) == 0 {
		// Older rclone versions only report jobids; fall back to scanning all.
		ids = list.JobIDs
	}
	matches := make([]JobStatus, 0, 1)
	for _, jobID := range ids {
		status, err := c.JobStatus(ctx, jobID)
		if err != nil {
			if errors.Is(err, ErrJobNotFound) {
				continue
			}
			return nil, fmt.Errorf("inspect rclone job %d: %w", jobID, err)
		}
		if status.Group == group {
			matches = append(matches, *status)
		}
	}
	return matches, nil
}

// UniqueJobByGroup returns the only Job associated with an attempt group.
// Missing and duplicate matches are deliberately distinct reconciliation
// outcomes; neither permits automatically repeating a start command.
func (c *Client) UniqueJobByGroup(ctx context.Context, group string) (*JobStatus, error) {
	if c.ExpectedExecuteID != "" {
		return c.discoverGroup(ctx, group)
	}
	matches, err := c.JobsByGroup(ctx, group)
	if err != nil {
		return nil, err
	}
	switch len(matches) {
	case 0:
		return nil, fmt.Errorf("%w: %s", ErrJobGroupNotFound, group)
	case 1:
		return &matches[0], nil
	default:
		return nil, fmt.Errorf("%w: %s has %d jobs", ErrJobGroupAmbiguous, group, len(matches))
	}
}

// SizeResult decodes the "operations/size" job output: total file count
// and byte size of the (optionally filtered) fs. Used by 数据洞察 tasks.
// JobStatus polls the state of a previously started async job.
func (c *Client) JobStatus(ctx context.Context, jobID int64) (*JobStatus, error) {
	var result JobStatus
	if err := c.readJobStatus(ctx, jobID, &result, &result); err != nil {
		return nil, err
	}
	return &result, nil
}

func (c *Client) readJobStatus(ctx context.Context, jobID int64, result *JobStatus, decoder any) error {
	if err := c.callIdempotent(ctx, "job/status", map[string]any{"jobid": jobID}, decoder); err != nil {
		if IsJobNotFound(err) {
			return fmt.Errorf("%w: job %d: %w", ErrJobNotFound, jobID, err)
		}
		return err
	}
	if c.ExpectedExecuteID != "" && (result.ExecuteID != c.ExpectedExecuteID || result.ID != jobID) {
		return fmt.Errorf("rclone status identity changed: got (%q,%d), expected (%q,%d)", result.ExecuteID, result.ID, c.ExpectedExecuteID, jobID)
	}
	return nil
}

// JobStop cancels a running job, e.g. when a Task is canceled.
func (c *Client) JobStop(ctx context.Context, jobID int64) error {
	return c.call(ctx, "job/stop", map[string]any{"jobid": jobID}, nil)
}

// Stats fetches "core/stats" for the given stats group (typically
// "job/<jobid>") to report transfer speed, bytes done and ETA.
func (c *Client) Stats(ctx context.Context, group string) (map[string]any, error) {
	var result map[string]any
	params := map[string]any{}
	if group != "" {
		params["group"] = group
	}
	if err := c.callIdempotent(ctx, "core/stats", params, &result); err != nil {
		return nil, err
	}
	return result, nil
}

// DeleteStats removes a stats group via "core/stats-delete". Groups are only
// reclaimed otherwise by rclone's --max-stats-groups eviction, which drops the
// oldest group regardless of whether its job is still running and resets that
// job's counters. Callers delete a group once its job has finished and its
// transferred file list has been read.
func (c *Client) DeleteStats(ctx context.Context, group string) error {
	if group == "" {
		return nil
	}
	return c.callIdempotent(ctx, "core/stats-delete", map[string]any{"group": group}, nil)
}

// ListItem is one entry from the RC "operations/list" response, used
// by the diff engine to build a directory snapshot of a remote.
// List recursively lists fs (optionally scoped to remote sub-path)
// and returns file entries (directories are skipped) for diffing.
func (c *Client) List(ctx context.Context, fs, remote string) ([]ListItem, error) {
	var result struct {
		List []ListItem `json:"list"`
	}
	params := map[string]any{
		"fs":     fs,
		"remote": remote,
		"opt": map[string]any{
			"recurse": true,
		},
	}
	// 递归列举大树可能很慢，这里不做 HTTP 客户端超时，统一由调用方 ctx 的
	// deadline 控制（doScan 各入口：手动/自动/定时 scan 都设了超时）。
	if err := c.callWithTimeout(ctx, 0, "operations/list", params, &result); err != nil {
		return nil, err
	}
	files := make([]ListItem, 0, len(result.List))
	for _, item := range result.List {
		if !item.IsDir {
			files = append(files, item)
		}
	}
	return files, nil
}

// ListTopLevel lists the immediate children of fs+remote (non-recursive),
// returning directory names and file names separately. Used to derive
// dir_list shards without a full recursive scan, while also capturing any
// files that sit directly at the source root.
//
// Bounded by ctx for the same reason as List: the request is
// non-recursive but still enumerates every entry of the directory, so a source
// root with millions of files takes minutes.
func (c *Client) ListTopLevel(ctx context.Context, fs, remote string) (rclonemodel.TopLevelListing, error) {
	var result struct {
		List []ListItem `json:"list"`
	}
	params := map[string]any{
		"fs":     fs,
		"remote": remote,
		"opt": map[string]any{
			"recurse": false,
		},
	}
	if err := c.callWithTimeout(ctx, 0, "operations/list", params, &result); err != nil {
		return rclonemodel.TopLevelListing{}, err
	}
	dirs := make([]string, 0, len(result.List))
	files := make([]string, 0, len(result.List))
	for _, item := range result.List {
		if item.IsDir {
			dirs = append(dirs, item.Name)
		} else {
			files = append(files, item.Name)
		}
	}
	return rclonemodel.TopLevelListing{Directories: dirs, Files: files}, nil
}

// FsInfo constructs the fs rooted at fs via rclone's "operations/fsinfo" RC
// call. rclone stats only the root, so a single-file source fails with "is a
// file not a directory" without listing the parent directory — unlike
// operations/stat, whose fallback can enumerate a huge root and never answer.
// Any other error (including a timeout) is the caller's to treat as fatal or
// non-fatal.
func (c *Client) FsInfo(ctx context.Context, fs string) error {
	var result map[string]any
	return c.callIdempotent(ctx, "operations/fsinfo", map[string]any{"fs": fs}, &result)
}

// Stat reports whether fs+remote exists and, if so, whether it is a file or a
// directory. It uses rclone's "operations/stat" RC call, which resolves the
// path with each backend's native stat-equivalent (and, for bucket-style
// backends like S3 that have no real directories, a prefix-listing shortcut)
// instead of the "list the parent and guess from an error string" approach
// that only works for VFS-style backends. item is nil when the path does not
// exist.
func (c *Client) Stat(ctx context.Context, fs, remote string) (item *ListItem, err error) {
	var result struct {
		Item *ListItem `json:"item"`
	}
	params := map[string]any{
		"fs":     fs,
		"remote": remote,
	}
	// Bounded by ctx, like the listing calls: on a backend without a native
	// stat (a filesystem behind a slow network mount, say) rclone falls back to
	// listing the parent, so the call inherits the parent's size. Every caller
	// already passes a deadline.
	if err := c.callWithTimeout(ctx, 0, "operations/stat", params, &result); err != nil {
		return nil, err
	}
	return result.Item, nil
}

// Progress holds the live transfer statistics for a running job.
// Values are decoded from rclone's "core/stats" response for the
// job-specific stats group.
// Progress fetches live transfer statistics for the given stats group
// (set via AsyncCopy's statsGroup parameter) from "core/stats".
func (c *Client) Progress(ctx context.Context, statsGroup string) (*Progress, error) {
	raw, err := c.Stats(ctx, statsGroup)
	if err != nil {
		return nil, err
	}
	p := &Progress{}
	getInt := func(key string) int64 {
		if v, ok := raw[key]; ok {
			if f, ok := v.(float64); ok {
				return int64(f)
			}
		}
		return 0
	}
	p.BytesDone = getInt("bytes")
	p.BytesTotal = getInt("totalBytes")
	p.Transfers = getInt("transfers")
	p.TotalTransfers = getInt("totalTransfers")
	p.Checks = getInt("checks")
	p.Errors = getInt("errors")
	if v, ok := raw["speed"]; ok {
		if f, ok := v.(float64); ok {
			p.Speed = f
			p.SpeedValid = true
		}
	}
	if v, ok := raw["eta"]; ok {
		if f, ok := v.(float64); ok {
			eta := int64(f)
			p.ETA = &eta
		}
	}
	if transferring, ok := raw["transferring"].([]any); ok {
		for _, item := range transferring {
			entry, ok := item.(map[string]any)
			if !ok {
				continue
			}
			if name, ok := entry["name"].(string); ok && name != "" {
				p.Transferring = append(p.Transferring, name)
			}
		}
	}
	p.ObservationPhase = "transferring"
	if checking, ok := raw["checking"].([]any); ok && len(checking) > 0 && len(p.Transferring) == 0 {
		p.ObservationPhase = "verifying"
	}
	return p, nil
}

// Transferred fetches the names of completed transfers for the given stats
// group from "core/transferred". Unlike "core/stats" transferring[], which only
// reflects in-flight files at the moment of the snapshot, this covers every file
// the job finished — so shards that complete faster than the poll interval still
// report their filenames. Entries from other groups, checks (not transfers), and
// per-file failures are skipped.
func (c *Client) Transferred(ctx context.Context, group string) ([]string, error) {
	var result struct {
		Transferred []struct {
			Name    string `json:"name"`
			Group   string `json:"group"`
			Checked bool   `json:"checked"`
			Error   string `json:"error"`
		} `json:"transferred"`
	}
	params := map[string]any{}
	if group != "" {
		params["group"] = group
	}
	if err := c.callIdempotent(ctx, "core/transferred", params, &result); err != nil {
		return nil, err
	}
	names := make([]string, 0, len(result.Transferred))
	seen := make(map[string]bool, len(result.Transferred))
	for _, entry := range result.Transferred {
		if entry.Checked || entry.Error != "" || entry.Name == "" {
			continue
		}
		if group != "" && entry.Group != "" && entry.Group != group {
			continue
		}
		// A move records the file under both its copy and delete passes, so the
		// same name can appear twice in one group; collapse to distinct files.
		if seen[entry.Name] {
			continue
		}
		seen[entry.Name] = true
		names = append(names, entry.Name)
	}
	return names, nil
}

// Ping checks that the worker's RC endpoint is reachable, used by the
// scheduler's worker health check ("rc/noop").
func (c *Client) Ping(ctx context.Context) error {
	return c.callIdempotent(ctx, "rc/noop", map[string]any{}, nil)
}

// ConfigCreate writes a remote section into the worker's rclone.conf
// via the RC "config/create" endpoint. remoteType is the rclone backend
// type (e.g. "s3", "local") and parameters is a flat key-value map of
// backend-specific options (e.g. {"provider":"AWS","access_key_id":"..."}).
// Note: rclone expects "type" as a top-level field, NOT inside parameters.
func (c *Client) ConfigCreate(ctx context.Context, name, remoteType string, parameters map[string]string) error {
	params := map[string]any{
		"name":       name,
		"type":       remoteType,
		"parameters": parameters,
		// Ask rclone to obscure only fields declared password-like by the
		// selected backend (for example SFTP pass). Access keys and endpoints
		// remain unchanged. Without this, a freshly provisioned SFTP remote can
		// be stored with plaintext where the backend expects an obscured value.
		"opt": map[string]any{"obscure": true},
	}
	return c.call(ctx, "config/create", params, nil)
}

// ConfigDelete removes a remote section from the worker's rclone.conf
// via the RC "config/delete" endpoint.
func (c *Client) ConfigDelete(ctx context.Context, name string) error {
	params := map[string]any{
		"name": name,
	}
	return c.call(ctx, "config/delete", params, nil)
}

// PutContent writes content as a UTF-8 text file to remotePath within fs
// via rclone's "operations/uploadfile" RC endpoint. remotePath is relative
// to the fs root. Intermediate directories are created automatically by
// rclone for most backends.
//
// rclone's uploadfile takes fs and remote as URL query parameters (NOT
// multipart fields — passing them in the body yields `Didn't find key
// "remote" in input`), and derives the destination filename from the
// multipart part's filename. So remote must be the *directory* portion of
// remotePath, and the file part carries the base name.
func (c *Client) PutContent(ctx context.Context, fs, remotePath, content string) error {
	var buf bytes.Buffer
	mw := multipart.NewWriter(&buf)
	fw, err := mw.CreateFormFile("file0", path.Base(remotePath))
	if err != nil {
		return fmt.Errorf("create form file: %w", err)
	}
	if _, err := io.WriteString(fw, content); err != nil {
		return fmt.Errorf("write form content: %w", err)
	}
	_ = mw.Close()

	q := url.Values{}
	q.Set("fs", fs)
	q.Set("remote", path.Dir(remotePath))
	reqURL := c.BaseURL + "/operations/uploadfile?" + q.Encode()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, reqURL, &buf)
	if err != nil {
		return fmt.Errorf("build uploadfile request: %w", err)
	}
	req.Header.Set("Content-Type", mw.FormDataContentType())
	if c.User != "" {
		req.SetBasicAuth(c.User, c.Pass)
	}
	// A shard can contain hundreds of thousands of lines; uploading it may
	// legitimately exceed the normal 30s RC request timeout. Bound it by the
	// same long operation timeout used for rclone job setup instead.
	client := *c.HTTPClient
	client.Timeout = jobStartTimeout
	resp, err := client.Do(req)
	if err != nil {
		return fmt.Errorf("rc call operations/uploadfile: %w", err)
	}
	defer resp.Body.Close()
	data, _ := io.ReadAll(resp.Body)
	if resp.StatusCode >= 300 {
		return &HTTPError{Path: "operations/uploadfile", StatusCode: resp.StatusCode, Body: string(data)}
	}
	return nil
}

// Purge removes a directory and all its contents from fs via rclone's
// "operations/purge" RC endpoint.
func (c *Client) Purge(ctx context.Context, fs, remotePath string) error {
	return c.call(ctx, "operations/purge", map[string]any{
		"fs":     fs,
		"remote": remotePath,
	}, nil)
}

// CatStream streams the raw contents of a single remote file by invoking
// rclone's "cat" subcommand through the core/command RC endpoint with
// returnType=STREAM_ONLY_STDOUT. Unlike every other method here it does NOT
// buffer or JSON-decode the response: it returns the raw HTTP response body for
// the caller to read line by line and Close. This lets the control plane read a
// very large path-manifest file that lives on a remote (source-side file or
// object storage) without loading the whole thing into memory.
//
// fsPath is a complete rclone path the worker can reach, e.g.
// "myremote:bucket/dir/manifest.txt".
//
// Security note: core/command runs an arbitrary rclone subcommand on the worker,
// so it relies on the worker's --rc-user/--rc-pass auth (already required by this
// system's worker setup). Only the read-only "cat" subcommand is issued here.
func (c *Client) CatStream(ctx context.Context, fsPath string) (io.ReadCloser, error) {
	return c.CatStreamOffset(ctx, fsPath, 0, 0)
}

// CatStreamOffset reads a bounded range from a remote file. count <= 0 reads
// through EOF. It is used by the Agent's resumable manifest reader.
func (c *Client) CatStreamOffset(ctx context.Context, fsPath string, offset, count int64) (io.ReadCloser, error) {
	params := map[string]any{
		"command":    "cat",
		"arg":        []string{fsPath},
		"returnType": "STREAM_ONLY_STDOUT",
	}
	options := make(map[string]string, 2)
	if offset > 0 {
		options["offset"] = strconv.FormatInt(offset, 10)
	}
	if count > 0 {
		options["count"] = strconv.FormatInt(count, 10)
	}
	if len(options) > 0 {
		params["opt"] = options
	}
	body, err := json.Marshal(params)
	if err != nil {
		return nil, fmt.Errorf("marshal rc params: %w", err)
	}
	url := c.BaseURL + "/core/command"
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		return nil, fmt.Errorf("build rc request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	if c.User != "" {
		req.SetBasicAuth(c.User, c.Pass)
	}
	// Use a client without the shared 30s timeout: streaming a large manifest can
	// take far longer than a normal RC call, and the read is already bounded by
	// the caller's context deadline.
	client := *c.HTTPClient
	client.Timeout = 0
	resp, err := client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("rc call core/command: %w", err)
	}
	if resp.StatusCode >= 300 && resp.StatusCode != 202 {
		data, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		return nil, &HTTPError{Path: "core/command", StatusCode: resp.StatusCode, Body: string(data)}
	}
	return newCoreCommandStream(resp.Body), nil
}

var coreCommandResponseTrailer = []byte("{}\n")

// coreCommandStream removes the RC method's response object from the end of
// STREAM_ONLY_STDOUT. rclone appends "{}\n" after the command bytes even
// though both share one HTTP body; retaining a three-byte look-behind keeps
// the file streaming while preserving a legitimate final line named "{}".
type coreCommandStream struct {
	source    io.ReadCloser
	reader    *bufio.Reader
	finalData []byte
	finalized bool
	finalErr  error
}

func newCoreCommandStream(source io.ReadCloser) io.ReadCloser {
	return &coreCommandStream{source: source, reader: bufio.NewReaderSize(source, 32*1024)}
}

func (r *coreCommandStream) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	for {
		if r.finalized {
			if len(r.finalData) > 0 {
				n := copy(p, r.finalData)
				r.finalData = r.finalData[n:]
				return n, nil
			}
			if r.finalErr != nil {
				err := r.finalErr
				r.finalErr = nil
				return 0, err
			}
			return 0, io.EOF
		}

		// Keep enough look-behind to distinguish command output from rclone's
		// response trailer once the source reaches EOF.
		if r.reader.Buffered() > len(coreCommandResponseTrailer) {
			n := r.reader.Buffered() - len(coreCommandResponseTrailer)
			if n > len(p) {
				n = len(p)
			}
			return r.reader.Read(p[:n])
		}

		// Peek causes bufio.Reader to fill its reusable buffer. Four bytes are
		// enough to prove that at least one byte precedes the three-byte trailer.
		_, err := r.reader.Peek(len(coreCommandResponseTrailer) + 1)
		if err == nil {
			continue
		}

		r.finalized = true
		if errors.Is(err, io.EOF) {
			trailer, readErr := io.ReadAll(r.reader)
			if readErr != nil {
				r.finalErr = readErr
			} else if !bytes.Equal(trailer, coreCommandResponseTrailer) {
				r.finalData = trailer
				r.finalErr = fmt.Errorf("rclone core/command stream missing response trailer")
			}
		} else {
			r.finalData, _ = io.ReadAll(r.reader)
			r.finalErr = err
		}
	}
}

func (r *coreCommandStream) Close() error {
	return r.source.Close()
}

// ReadFile reads one bounded chunk and is provided for the API test adapter;
// production Server calls use agentWorker.ReadFile instead.
func (c *Client) ReadFile(ctx context.Context, fs, filePath string, offset int64) ([]byte, int64, bool, error) {
	fsPath := strings.TrimRight(fs, "/")
	if filePath != "" {
		fsPath += "/" + strings.TrimLeft(filePath, "/")
	}
	rc, err := c.CatStreamOffset(ctx, fsPath, offset, 4<<20)
	if err != nil {
		return nil, 0, false, err
	}
	defer rc.Close()
	data, err := io.ReadAll(io.LimitReader(rc, (4<<20)+1))
	if err != nil {
		return nil, 0, false, err
	}
	if len(data) > 4<<20 {
		return nil, 0, false, fmt.Errorf("rclone returned an oversized manifest chunk")
	}
	return data, offset + int64(len(data)), int64(len(data)) < 4<<20, nil
}

// QueryLocalMounts is a no-op test/stub bridge. The RC client has no durable
// command transport; mount inspection belongs in the Agent executor path.
// Keeping this method makes *Client satisfy the API's workerOperations seam in
// route tests that do not exercise mount checking.
func (c *Client) QueryLocalMounts(context.Context, []string) (*agentv1.LocalMountsResult, error) {
	return &agentv1.LocalMountsResult{}, fmt.Errorf("rclone RC has no local-mount query")
}

// StatLocal is a stub bridge for the same reason as QueryLocalMounts: a POSIX
// stat runs in the Agent process, not over rclone's RC API, so there is no RC
// call to make. It exists only so *Client satisfies the API's
// workerOperations seam in route tests; production code reaches the Agent
// executor through agentWorker instead.
//
// Deprecated: the durable stat_path route behind GET /api/fs/stat is retained
// only for rollback compatibility with pre-stat_query Servers; current probes
// use the transient StatQuery path. Remove together with workerOperations.StatLocal.
func (c *Client) StatLocal(context.Context, string) (*agentv1.StatPathResult, error) {
	return nil, fmt.Errorf("rclone RC has no local stat")
}

// ConfigListRemotes returns only remote names from config/dump. Values can
// contain credentials and deliberately never leave this method.
func (c *Client) ConfigListRemotes(ctx context.Context) ([]string, error) {
	var config map[string]map[string]any
	if err := c.callIdempotent(ctx, "config/dump", map[string]any{}, &config); err != nil {
		return nil, err
	}
	remotes := make([]string, 0, len(config))
	for name := range config {
		remotes = append(remotes, name)
	}
	sort.Strings(remotes)
	return remotes, nil
}

// DaemonIdentity uses a small async read to obtain the executeId without
// listing every retained job. Its status binds the PID to that generation.
type DaemonIdentity struct {
	Generation string
	Version    string
	PID        int
}

func (c *Client) DaemonIdentity(ctx context.Context) (DaemonIdentity, error) {
	var id DaemonIdentity
	var version struct {
		Version string `json:"version"`
	}
	if err := c.call(ctx, "core/version", map[string]any{}, &version); err != nil {
		return id, err
	}
	var job jobStart
	if err := c.call(ctx, "core/pid", map[string]any{"_async": true}, &job); err != nil {
		return id, err
	}
	if _, err := c.startedJob(job); err != nil {
		return id, err
	}
	if job.ExecuteID == "" || version.Version == "" {
		return id, errors.New("rcd did not report its generation or version")
	}
	for {
		status, err := c.JobStatus(ctx, job.JobID)
		if err != nil {
			return id, err
		}
		if status.ID != job.JobID || status.ExecuteID != job.ExecuteID {
			return id, errors.New("rcd changed during identity probe")
		}
		if status.Finished {
			var output struct {
				PID int `json:"pid"`
			}
			if !status.Success || json.Unmarshal(status.Output, &output) != nil || output.PID <= 0 {
				return id, errors.New("rcd did not report a process ID")
			}
			return DaemonIdentity{Generation: job.ExecuteID, PID: output.PID, Version: version.Version}, nil
		}
		select {
		case <-ctx.Done():
			return id, ctx.Err()
		case <-time.After(25 * time.Millisecond):
		}
	}
}

func (c *Client) StartCopyFile(ctx context.Context, src, srcPath, dst, dstPath, group string, beforeSend func() error) (int64, error) {
	if group == "" {
		return 0, errors.New("copyfile group is required")
	}
	// Use one physical connection for the identity check and the write.
	// A reconnect between them could send the copy to the replacement rcd.
	dialer := net.Dialer{Timeout: 5 * time.Second}
	var connected atomic.Bool
	transport := &http.Transport{
		DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
			if !connected.CompareAndSwap(false, true) {
				return nil, fmt.Errorf("%w: verified rcd connection closed", errBeforeSend)
			}
			return dialer.DialContext(ctx, network, addr)
		},
		TLSHandshakeTimeout: 5 * time.Second,
	}
	defer transport.CloseIdleConnections()
	client := &http.Client{Transport: transport, Timeout: 5 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	var probe jobStart
	if err := c.callWithClient(ctx, client, "rc/noop", map[string]any{"_async": true}, &probe); err != nil {
		return 0, fmt.Errorf("%w: verify copyfile rcd: %w", errBeforeSend, err)
	}
	if c.ExpectedExecuteID == "" || probe.ExecuteID != c.ExpectedExecuteID {
		return 0, fmt.Errorf("%w: copyfile requires rcd generation %q, got %q", errBeforeSend, c.ExpectedExecuteID, probe.ExecuteID)
	}
	if probe.JobID <= 0 {
		return 0, fmt.Errorf("%w: copyfile probe returned invalid job ID %d", errBeforeSend, probe.JobID)
	}
	if err := beforeSend(); err != nil {
		return 0, fmt.Errorf("%w: %w", errBeforeSend, err)
	}
	client.Timeout = jobStartTimeout
	var job jobStart
	if err := c.callWithClient(ctx, client, "operations/copyfile", map[string]any{"srcFs": src, "srcRemote": srcPath, "dstFs": dst, "dstRemote": dstPath, "_group": group, "_async": true}, &job); err != nil {
		return 0, err
	}
	return c.startedJob(job)
}
