package main

import (
	"context"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/microyahoo/dataflux/internal/auth"
)

func TestPublicMetricsIsNotFoundBeforeAuthenticationAndReadiness(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	for _, ready := range []func() bool{nil, func() bool { return false }, func() bool { return true }} {
		for _, authDisabled := range []bool{false, true} {
			guard := auth.NewGuard(auth.NewMemorySessions(ctx), nil, 0, false, authDisabled)
			nextCalled := false
			handler := primaryOnly(ready, guard.Middleware(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { nextCalled = true })))
			for _, path := range []string{"/metrics", "/metrics?test=1", "/metrics/", "/metrics/anything", "/%6detrics"} {
				response := httptest.NewRecorder()
				handler.ServeHTTP(response, httptest.NewRequest(http.MethodGet, path, nil))
				if response.Code != http.StatusNotFound || nextCalled || response.Header().Get("Location") != "" {
					t.Fatalf("path=%s authDisabled=%t status=%d next=%t location=%s", path, authDisabled, response.Code, nextCalled, response.Header().Get("Location"))
				}
			}
		}
	}
}

// embeddedAppBundle returns the minified React bundle embedded under static/assets.
// The hashed filename changes on every build, so locate it with a glob.
func embeddedAppBundle(t *testing.T) string {
	t.Helper()
	matches, err := fs.Glob(staticFS, "static/assets/index-*.js")
	if err != nil {
		t.Fatal(err)
	}
	if len(matches) == 0 {
		t.Fatal("embedded React bundle not found under static/assets")
	}
	content, err := staticFS.ReadFile(matches[0])
	if err != nil {
		t.Fatal(err)
	}
	return string(content)
}

func TestPrimaryOnlyFailsClosedOnStandby(t *testing.T) {
	nextCalled := false
	handler := primaryOnly(func() bool { return false }, http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		nextCalled = true
	}))

	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, httptest.NewRequest(http.MethodPost, "/api/tasks", nil))
	if recorder.Code != http.StatusServiceUnavailable || nextCalled {
		t.Fatalf("standby response = %d, nextCalled = %v", recorder.Code, nextCalled)
	}

	recorder = httptest.NewRecorder()
	handler.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	if !nextCalled {
		t.Fatal("healthz was blocked by primary gate")
	}
}

func TestRenderIndexInjectsEscapedVersion(t *testing.T) {
	content := []byte(`<span title="` + versionPlaceholder + `">` + versionPlaceholder + `</span>`)
	rendered := string(renderIndex(content, ` v1.2.3<script> `))

	if strings.Contains(rendered, versionPlaceholder) {
		t.Fatalf("version placeholder was not replaced: %s", rendered)
	}
	if strings.Contains(rendered, "<script>") || !strings.Contains(rendered, "v1.2.3&lt;script&gt;") {
		t.Fatalf("version was not safely rendered: %s", rendered)
	}
}

func TestRenderIndexDefaultsToDev(t *testing.T) {
	if got := string(renderIndex([]byte(versionPlaceholder), "  ")); got != "dev" {
		t.Fatalf("renderIndex() = %q, want dev", got)
	}
}

func TestFirstNonEmptyPrefersFirstNonBlank(t *testing.T) {
	cases := []struct {
		name   string
		values []string
		want   string
	}{
		{"env wins over flag", []string{"console", "json"}, "console"},
		{"blank env falls through", []string{"  ", "json"}, "json"},
		{"no values", nil, ""},
		{"all blank", []string{"", " ", "\t"}, ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := firstNonEmpty(tc.values...); got != tc.want {
				t.Fatalf("firstNonEmpty(%q) = %q, want %q", tc.values, got, tc.want)
			}
		})
	}
}

func TestEmbeddedIndexRendersDeploymentVersion(t *testing.T) {
	content, err := staticFS.ReadFile("static/index.html")
	if err != nil {
		t.Fatal(err)
	}
	rendered := string(renderIndex(content, "release-2026.08.07"))
	if !strings.Contains(rendered, `id="dm-version"`) || !strings.Contains(rendered, ">release-2026.08.07</span>") {
		t.Fatal("embedded index does not render the deployment version")
	}
	if strings.Contains(rendered, versionPlaceholder) {
		t.Fatal("embedded index still contains the version placeholder")
	}
}

func TestEmbeddedAppHandlesExpiredAuth(t *testing.T) {
	app := embeddedAppBundle(t)
	for _, want := range []string{
		"登录已过期",
		"api/auth/me",
		"退出",
	} {
		if !strings.Contains(app, want) {
			t.Fatalf("embedded app is missing auth marker %q", want)
		}
	}
}

func TestEmbeddedAppPassesSelectedRegionToDirectoryList(t *testing.T) {
	app := embeddedAppBundle(t)
	for _, want := range []string{
		"/api/fs/list-files",
	} {
		if !strings.Contains(app, want) {
			t.Fatalf("embedded app is missing region-aware directory list marker %q", want)
		}
	}
}

func TestEmbeddedAppReportsMissingRemoteDirectory(t *testing.T) {
	app := embeddedAppBundle(t)
	for _, want := range []string{
		"无法读取目录，请检查远端配置和区域工作节点状态",
		"aria-invalid",
	} {
		if !strings.Contains(app, want) {
			t.Fatalf("embedded app is missing directory error marker %q", want)
		}
	}
}

func TestEmbeddedAppDisplaysTaskFailureReason(t *testing.T) {
	app := embeddedAppBundle(t)
	for _, want := range []string{
		"last_error",
		"原始错误",
		"失败原因",
		"未记录失败原因，请查看分片详情或服务日志",
	} {
		if !strings.Contains(app, want) {
			t.Fatalf("embedded app is missing task failure detail marker %q", want)
		}
	}
}

func TestEmbeddedAppFormatsBinaryByteUnits(t *testing.T) {
	app := embeddedAppBundle(t)
	for _, want := range []string{
		"toFixed(1)} KiB",
		"toFixed(1)} MiB",
		"toFixed(2)} GiB",
		"toFixed(2)} TiB",
		"toFixed(2)} PiB",
		"toFixed(1)} KiB/s",
		"toFixed(2)} GiB/s",
		"toFixed(2)} TiB/s",
	} {
		if !strings.Contains(app, want) {
			t.Fatalf("embedded app is missing binary byte unit marker %q", want)
		}
	}
}

func TestEmbeddedIndexContainsManagedRegionSelectors(t *testing.T) {
	app := embeddedAppBundle(t)
	for _, want := range []string{
		"区域管理",
		"添加区域",
		"维护工作节点与存储远端使用的调度区域",
	} {
		if !strings.Contains(app, want) {
			t.Fatalf("embedded app is missing region UI marker %q", want)
		}
	}
	for _, removed := range []string{
		"worker-region-custom",
		"remote-region-custom",
		"wcfg-region-custom",
	} {
		if strings.Contains(app, removed) {
			t.Fatalf("embedded app still contains inline custom region input %q", removed)
		}
	}
}
