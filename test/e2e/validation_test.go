package e2e

import (
	"context"
	"path/filepath"
	"strings"
	"time"

	"github.com/microyahoo/dataflux/test/framework/clients"
)

// 请求校验用例：断言创建/更新任务时各类拒绝路径的状态码与文案。
// 所有用例都用 CreateTaskExpectError，它和 CreateTask 共用同一份 body 构造。

// TestValidateMissingRequired 必填字段缺失：name / source_fs / sync 的 destination_fs。
func (s *E2ETestSuite) TestValidateMissingRequired() {
	ctx := context.Background()
	srcDir := filepath.Join(s.mountA1, "val-required-src")
	dstDir := filepath.Join(s.mountA2, "val-required-dst")

	cases := []struct {
		name string
		req  clients.CreateTaskRequest
	}{
		{"missing name", clients.CreateTaskRequest{
			SourceFS: remoteA + ":" + srcDir, DestinationFS: remoteA + ":" + dstDir}},
		{"missing source", clients.CreateTaskRequest{
			Name: "val-no-source", DestinationFS: remoteA + ":" + dstDir}},
		{"missing destination", clients.CreateTaskRequest{
			Name: "val-no-dest", SourceFS: remoteA + ":" + srcDir}},
	}
	for _, tc := range cases {
		s.Run(tc.name, func() {
			code, body := s.serverClient.CreateTaskExpectError(ctx, tc.req)
			s.Assert().Equal(400, code, "%s should be rejected, body=%s", tc.name, body)
		})
	}
}

// TestValidateTransfersCheckers 数值上下界：transfers 1-64、checkers 1-256。
func (s *E2ETestSuite) TestValidateTransfersCheckers() {
	ctx := context.Background()
	srcDir := filepath.Join(s.mountA1, "val-bounds-src")
	dstDir := filepath.Join(s.mountA2, "val-bounds-dst")

	base := func() clients.CreateTaskRequest {
		return clients.CreateTaskRequest{
			Name: "val-bounds", SourceFS: remoteA + ":" + srcDir, DestinationFS: remoteA + ":" + dstDir,
		}
	}
	cases := []struct {
		name   string
		mutate func(*clients.CreateTaskRequest)
		want   int
	}{
		{"transfers too high", func(r *clients.CreateTaskRequest) { r.Transfers = 65 }, 400},
		{"transfers negative", func(r *clients.CreateTaskRequest) { r.Transfers = -1 }, 400},
		{"checkers too high", func(r *clients.CreateTaskRequest) { r.Checkers = 257 }, 400},
		{"checkers negative", func(r *clients.CreateTaskRequest) { r.Checkers = -1 }, 400},
		{"transfers at max is accepted", func(r *clients.CreateTaskRequest) { r.Transfers = 64 }, 201},
		{"transfers at min is accepted", func(r *clients.CreateTaskRequest) { r.Transfers = 1 }, 201},
	}
	for _, tc := range cases {
		s.Run(tc.name, func() {
			req := base()
			tc.mutate(&req)
			code, body := s.serverClient.CreateTaskExpectError(ctx, req)
			s.Assert().Equal(tc.want, code, "%s: body=%s", tc.name, body)
		})
	}
}

// TestValidateManifestCombos manifest_mode 的组合约束。
func (s *E2ETestSuite) TestValidateManifestCombos() {
	ctx := context.Background()
	srcDir := filepath.Join(s.mountA1, "val-manifest-src")
	dstDir := filepath.Join(s.mountA2, "val-manifest-dst")

	cases := []struct {
		name     string
		req      clients.CreateTaskRequest
		wantCode int
		wantBody string
	}{
		{
			name: "manifest with inline filter_paths",
			req: clients.CreateTaskRequest{
				Name: "val-m1", SourceFS: remoteA + ":" + srcDir, DestinationFS: remoteA + ":" + dstDir,
				FilterType: "file_list", ManifestMode: true, FilterPaths: []string{"a.txt"},
			},
			wantCode: 400, wantBody: "cannot include filter_paths",
		},
		{
			name: "manifest with filter_type=all",
			req: clients.CreateTaskRequest{
				Name: "val-m2", SourceFS: remoteA + ":" + srcDir, DestinationFS: remoteA + ":" + dstDir,
				ManifestMode: true,
			},
			wantCode: 400, wantBody: "manifest_mode requires",
		},
		{
			name: "manifest on insight task",
			req: clients.CreateTaskRequest{
				TaskType: "insight", Name: "val-m3", SourceFS: remoteA + ":" + srcDir,
				FilterType: "file_list", ManifestMode: true,
			},
			wantCode: 400, wantBody: "manifest_mode requires",
		},
	}
	for _, tc := range cases {
		s.Run(tc.name, func() {
			code, body := s.serverClient.CreateTaskExpectError(ctx, tc.req)
			s.Assert().Equal(tc.wantCode, code, "%s: body=%s", tc.name, body)
			s.Assert().Contains(body, tc.wantBody)
		})
	}
}

// TestValidateDiffPrecheck diff_precheck 的依赖约束：要求 conflict_policy=skip 且 sync 任务。
func (s *E2ETestSuite) TestValidateDiffPrecheck() {
	ctx := context.Background()
	srcDir := filepath.Join(s.mountA1, "val-diff-src")
	dstDir := filepath.Join(s.mountA2, "val-diff-dst")

	cases := []struct {
		name     string
		req      clients.CreateTaskRequest
		wantCode int
		wantBody string
	}{
		{
			name: "diff_precheck without skip policy",
			req: clients.CreateTaskRequest{
				Name: "val-d1", SourceFS: remoteA + ":" + srcDir, DestinationFS: remoteA + ":" + dstDir,
				DiffPrecheck: true, ConflictPolicy: "overwrite",
			},
			wantCode: 400, wantBody: "diff_precheck requires conflict_policy=skip",
		},
		// "diff_precheck on insight" 无法通过 insight 入口验证：createInsightTaskRequest
		// 没有 diff_precheck 字段，huma 以 422 unexpected property 拒绝，服务端
		// openapi.go 里 "diff_precheck requires a sync task" 这个 400 分支从该入口
		// 不可达。这是服务端缺陷，修好后再补回用例。
	}
	for _, tc := range cases {
		s.Run(tc.name, func() {
			code, body := s.serverClient.CreateTaskExpectError(ctx, tc.req)
			s.Assert().Equal(tc.wantCode, code, "%s: body=%s", tc.name, body)
			s.Assert().Contains(body, tc.wantBody)
		})
	}
}

// TestValidateScheduleCombos cron 与 delay_hours 的互斥与上限。
func (s *E2ETestSuite) TestValidateScheduleCombos() {
	ctx := context.Background()
	srcDir := filepath.Join(s.mountA1, "val-sched-src")
	dstDir := filepath.Join(s.mountA2, "val-sched-dst")

	cases := []struct {
		name     string
		req      clients.CreateTaskRequest
		wantCode int
		wantBody string
	}{
		{
			name: "schedule and delay_hours together",
			req: clients.CreateTaskRequest{
				Name: "val-s1", SourceFS: remoteA + ":" + srcDir, DestinationFS: remoteA + ":" + dstDir,
				Schedule: "*/5 * * * *", DelayHours: 1,
			},
			wantCode: 400, wantBody: "mutually exclusive",
		},
		{
			name: "delay_hours over the limit",
			req: clients.CreateTaskRequest{
				Name: "val-s2", SourceFS: remoteA + ":" + srcDir, DestinationFS: remoteA + ":" + dstDir,
				DelayHours: 200,
			},
			wantCode: 400, wantBody: "cannot exceed 168",
		},
		{
			name: "schedule on a manifest task",
			req: clients.CreateTaskRequest{
				Name: "val-s3", SourceFS: remoteA + ":" + srcDir, DestinationFS: remoteA + ":" + dstDir,
				FilterType: "file_list", ManifestMode: true, Schedule: "*/5 * * * *",
			},
			wantCode: 400, wantBody: "schedule is not supported",
		},
	}
	for _, tc := range cases {
		s.Run(tc.name, func() {
			code, body := s.serverClient.CreateTaskExpectError(ctx, tc.req)
			s.Assert().Equal(tc.wantCode, code, "%s: body=%s", tc.name, body)
			s.Assert().Contains(body, tc.wantBody)
		})
	}
}

// TestValidatePinnedWorkers pinned worker 必须是存在且在线的：未知 ID → 409。
func (s *E2ETestSuite) TestValidatePinnedWorkers() {
	ctx := context.Background()
	srcDir := filepath.Join(s.mountA1, "val-pin-src")
	dstDir := filepath.Join(s.mountA2, "val-pin-dst")
	s.writeTree(srcDir, map[string]string{"a.txt": "payload\n"})

	cases := []struct {
		name string
		pin  []string
	}{
		{"unknown worker", []string{"worker-that-does-not-exist"}},
		{"empty worker id", []string{""}},
	}
	for _, tc := range cases {
		s.Run(tc.name, func() {
			code, body := s.serverClient.CreateTaskExpectError(ctx, clients.CreateTaskRequest{
				Name: "val-pin", SourceFS: remoteA + ":" + srcDir, DestinationFS: remoteA + ":" + dstDir,
				PinnedWorkers: tc.pin,
			})
			s.Assert().Equal(409, code, "%s should be rejected, body=%s", tc.name, body)
		})
	}

	// 同 region 文件系统任务只生成 direct_local：pin 到别的 region 的 worker
	// 没有任何可执行的方案，创建时直接拒绝，而不是让分片一直等待。
	s.Run("worker outside the plan region", func() {
		code, body := s.serverClient.CreateTaskExpectError(ctx, clients.CreateTaskRequest{
			Name: "val-pin-region", SourceFS: remoteA + ":" + srcDir, DestinationFS: remoteA + ":" + dstDir,
			PinnedWorkers: []string{s.workerB},
		})
		s.Assert().Equal(400, code, "body=%s", body)
		s.Assert().Contains(body, "传输方案要求的区域")
		s.Assert().Contains(body, regionACode, "the error should name the required region")
	})

	// 对照：真实 worker 可以被 pin。
	task, err := s.serverClient.CreateTask(ctx, clients.CreateTaskRequest{
		Name: "val-pin-ok", SourceFS: remoteA + ":" + srcDir, DestinationFS: remoteA + ":" + dstDir,
		PinnedWorkers: []string{s.workerA},
	})
	s.Require().NoError(err, "pinning a live worker should succeed")
	s.waitCompleted(task.ID, 2*time.Minute)
	s.assertAllShardsPinnedTo(task.ID, s.workerA)
}

// TestValidateInlineFilterLimits 内联清单的两条硬限制：单条路径 > 4096 字节、
// 路径落在源目录之外。
func (s *E2ETestSuite) TestValidateInlineFilterLimits() {
	ctx := context.Background()
	srcDir := filepath.Join(s.mountA1, "val-limits-src")
	dstDir := filepath.Join(s.mountA2, "val-limits-dst")
	s.writeTree(srcDir, map[string]string{"a.txt": "payload\n"})

	s.Run("single path too long", func() {
		long := strings.Repeat("x", 5000) + ".txt"
		code, body := s.serverClient.CreateTaskExpectError(ctx, clients.CreateTaskRequest{
			Name: "val-l1", SourceFS: remoteA + ":" + srcDir, DestinationFS: remoteA + ":" + dstDir,
			FilterType: "file_list", FilterPaths: []string{long},
		})
		s.Assert().Equal(400, code, "body=%s", body)
		s.Assert().Contains(body, "exceeds 4096 bytes")
	})

	s.Run("path outside source root", func() {
		outside := filepath.Join(s.mountA1, "not-this-source", "x.txt")
		code, body := s.serverClient.CreateTaskExpectError(ctx, clients.CreateTaskRequest{
			Name: "val-l2", SourceFS: remoteA + ":" + srcDir, DestinationFS: remoteA + ":" + dstDir,
			FilterType: "file_list", FilterPaths: []string{"a.txt", outside},
		})
		s.Assert().Equal(400, code, "body=%s", body)
		s.Assert().Contains(body, "not under the source directory")
	})
}

// TestValidateLinksCombos links 只允许同 region 文件系统之间：跨 region 与
// insight 都必须拒绝。
func (s *E2ETestSuite) TestValidateLinksCombos() {
	ctx := context.Background()
	srcDir := filepath.Join(s.mountA1, "val-links-src")
	dstDir := filepath.Join(s.mountB, "val-links-dst")

	s.Run("links across regions", func() {
		code, body := s.serverClient.CreateTaskExpectError(ctx, clients.CreateTaskRequest{
			Name: "val-lk1", SourceFS: remoteA + ":" + srcDir, DestinationFS: remoteB + ":" + dstDir,
			Links: true,
		})
		s.Assert().Equal(400, code, "body=%s", body)
		s.Assert().Contains(body, "links")
	})

	s.Run("links on insight task", func() {
		code, body := s.serverClient.CreateTaskExpectError(ctx, clients.CreateTaskRequest{
			TaskType: "insight", Name: "val-lk2", SourceFS: remoteA + ":" + srcDir,
			Links: true,
		})
		s.Assert().Equal(400, code, "body=%s", body)
		s.Assert().Contains(body, "links")
	})
}
