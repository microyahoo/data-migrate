package e2e

import (
	"context"
	"database/sql"
	"os"
	"path/filepath"

	"github.com/microyahoo/dataflux/test/framework/clients"
)

// TestFsStatProbesPaths covers the create form's path hint through the real
// API and Agent: the three states on a same-region filesystem remote, a path
// outside the mount points, and the cross-region SFTP fallback used when the
// remote's own region has no schedulable Worker.
func (s *E2ETestSuite) TestFsStatProbesPaths() {
	ctx := context.Background()
	srcDir := filepath.Join(s.mountA1, "fsstat-src")
	dstDir := filepath.Join(s.mountB, "fsstat-dst")
	s.writeTree(srcDir, map[string]string{
		"file.txt":     "payload\n",
		"sub/leaf.txt": "leaf\n",
	})
	s.writeTree(dstDir, map[string]string{"remote.txt": "remote\n"})

	probe := func(fs, region string) (clients.FsStatResponse, int, string) {
		res, status, body, err := s.serverClient.StatFsPath(ctx, fs, "", region)
		s.Require().NoError(err, "stat %s", fs)
		return res, status, body
	}

	s.Run("directory", func() {
		res, status, body := probe(remoteA+":"+srcDir, regionACode)
		s.Require().Equal(200, status, "body=%s", body)
		s.True(res.Exists)
		s.Require().NotNil(res.IsDir)
		s.True(*res.IsDir)
	})

	s.Run("file", func() {
		res, status, body := probe(remoteA+":"+filepath.Join(srcDir, "file.txt"), regionACode)
		s.Require().Equal(200, status, "body=%s", body)
		s.True(res.Exists)
		s.Require().NotNil(res.IsDir)
		s.False(*res.IsDir)
	})

	s.Run("missing", func() {
		res, status, body := probe(remoteA+":"+filepath.Join(srcDir, "nope"), regionACode)
		s.Require().Equal(200, status, "body=%s", body)
		s.False(res.Exists)
		s.Nil(res.IsDir, "a missing path must omit is_dir")
	})

	s.Run("outside the mount points", func() {
		_, status, body := probe(remoteA+":/etc/passwd", regionACode)
		s.Equal(400, status, "body=%s", body)
	})

	// The local route must be observable: a current Agent answers the transient
	// best-effort query, so no durable stat_path command is inserted for the
	// probe. A pre-upgrade Agent has no stat_transient capability and therefore
	// gets an explicit unsupported-Agent error; the durable fallback is gone.
	s.Run("local route uses the transient query without a durable command", func() {
		// Probe a path this subtest creates: the server coalesces identical
		// worker/route/path probes for 2s, so reusing file.txt from the "file"
		// subtest above would be answered from that cache without a stat_path
		// command and prove nothing about the Agent path.
		probePath := filepath.Join(srcDir, "local-route.txt")
		s.Require().NoError(os.WriteFile(probePath, []byte("payload\n"), 0o644))
		worker, err := s.serverClient.GetWorker(ctx, s.workerA)
		s.Require().NoError(err)
		s.Assert().Contains(worker.AgentCapabilities, "stat_transient")
		before := s.countDurableStatCommands(ctx)
		_, status, body := probe(remoteA+":"+probePath, regionACode)
		s.Require().Equal(200, status, "body=%s", body)
		s.Assert().Equal(before, s.countDurableStatCommands(ctx),
			"a worker-local probe on a stat_transient Agent must not persist an agent_commands row")
	})

	s.Run("symlink to directory reports a directory", func() {
		link := filepath.Join(srcDir, "link-to-sub")
		if err := os.Symlink(filepath.Join(srcDir, "sub"), link); err != nil {
			s.T().Skipf("symlinks unavailable: %v", err)
		}
		res, status, body := probe(remoteA+":"+link, regionACode)
		s.Require().Equal(200, status, "body=%s", body)
		s.True(res.Exists)
		s.Require().NotNil(res.IsDir)
		s.True(*res.IsDir, "a link to a directory must report is_dir=true")
	})

	s.Run("dangling symlink still exists", func() {
		link := filepath.Join(srcDir, "dangling")
		if err := os.Symlink(filepath.Join(srcDir, "does-not-exist"), link); err != nil {
			s.T().Skipf("symlinks unavailable: %v", err)
		}
		res, status, body := probe(remoteA+":"+link, regionACode)
		s.Require().Equal(200, status, "body=%s", body)
		s.True(res.Exists, "a dangling link is still an entry, matching rclone")
		s.Require().NotNil(res.IsDir)
		s.False(*res.IsDir)
	})

	s.Run("cross-region sftp fallback", func() {
		// With region-b's only Worker out of scheduling, the SFTP-enabled
		// remote is served from region-a over the remote's own sftp backend.
		w, err := s.serverClient.SetWorkerSchedulingDisabled(ctx, s.workerB, true)
		s.Require().NoError(err, "disable worker-b scheduling")
		s.Require().True(w.SchedulingDisabled)
		s.T().Cleanup(func() {
			// Assert, not Require: Cleanup must not call FailNow.
			_, err := s.serverClient.SetWorkerSchedulingDisabled(context.Background(), s.workerB, false)
			s.Assert().NoError(err, "re-enable worker-b scheduling")
		})

		before := s.countDurableStatCommands(ctx)
		res, status, body := probe(remoteB+":"+dstDir, regionBCode)
		s.Require().Equal(200, status, "body=%s", body)
		s.True(res.Exists)
		s.Require().NotNil(res.IsDir)
		s.True(*res.IsDir)
		s.Assert().Equal(before, s.countDurableStatCommands(ctx),
			"an rclone-route probe on a stat_transient Agent must not persist an agent_commands row")
	})
}

// TestFsBrowseMissingDirectoryReturns404 covers the directory browser on the
// same real Agent path. lsf reports "directory not found" as plain stderr, and
// the Agent wraps it into a string error, so a typed-only check used to turn
// this into 502.
func (s *E2ETestSuite) TestFsBrowseMissingDirectoryReturns404() {
	ctx := context.Background()
	srcDir := filepath.Join(s.mountA1, "fsbrowse-src")
	s.Require().NoError(os.MkdirAll(srcDir, 0o755))
	missing := filepath.Join(srcDir, "nope")

	_, status, body, err := s.serverClient.ListFsDirs(ctx, remoteA+":", missing, regionACode)
	s.Require().NoError(err)
	s.Assert().Equal(404, status, "body=%s", body)
	s.Assert().Contains(body, "directory_not_found")
}

// countDurableStatCommands counts the durable commands /api/fs/stat used to
// insert. Both routes now use the transient query and must leave this unchanged.
func (s *E2ETestSuite) countDurableStatCommands(ctx context.Context) int {
	db, err := sql.Open("pgx", s.env.GetDatabaseURL())
	s.Require().NoError(err)
	defer db.Close()
	var n int
	s.Require().NoError(db.QueryRowContext(ctx,
		`SELECT count(*) FROM agent_commands WHERE command_type IN ('stat', 'stat_path')`).Scan(&n))
	return n
}
