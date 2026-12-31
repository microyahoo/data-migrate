package e2e

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/test/framework/clients"
)

// checksumFixture is the two-sided layout shared by the checksum e2e cases.
// differ.txt has the same size and mtime on both sides but different content,
// so only a checksum comparison can tell them apart; same.txt is identical and
// must not be re-transferred.
type checksumFixture struct {
	srcDir, dstDir string
}

// requireHashcheckDisabledRemotes pins the precondition of the checksum cases:
// both topology remotes carry the built-in fast default. If that ever changes,
// these cases no longer cover the regression they were written for.
func (s *E2ETestSuite) requireHashcheckDisabledRemotes() {
	for _, remote := range []*model.Remote{s.remoteAInfo, s.remoteBInfo} {
		s.Require().NotNil(remote, "remote must be created by setupTopology")
		s.Require().Equal("true", strings.TrimSpace(remote.Params["disable_hashcheck"]),
			"remote %s must keep the built-in sftp default disable_hashcheck=true", remote.Name)
	}
}

// setupChecksumFixture writes the same-size/same-mtime fixture under mountA1
// (region-a) and mountB (region-b).
func (s *E2ETestSuite) setupChecksumFixture(name string) checksumFixture {
	srcDir := filepath.Join(s.mountA1, name+"-src") // region-a
	dstDir := filepath.Join(s.mountB, name+"-dst")  // region-b
	s.writeTree(srcDir, map[string]string{
		"same.txt":   "same\n",
		"differ.txt": "SRC1\n",
	})
	s.writeTree(dstDir, map[string]string{
		"same.txt":   "same\n",
		"differ.txt": "DST1\n",
	})
	// Same size and same mtime on both sides: size/modtime comparison sees no
	// difference at all, only the checksum comparison can find the changed byte.
	now := time.Now()
	for _, p := range []string{
		filepath.Join(srcDir, "same.txt"), filepath.Join(dstDir, "same.txt"),
		filepath.Join(srcDir, "differ.txt"), filepath.Join(dstDir, "differ.txt"),
	} {
		s.setMtime(p, now, 48*time.Hour)
	}
	return checksumFixture{srcDir: srcDir, dstDir: dstDir}
}

// rcloneLogOffsets records where each Worker's rclone log ends before a task
// runs. In a full-suite run the same Worker serves earlier cases, and only the
// lines appended by the case under test may satisfy (or break) an assertion.
func (s *E2ETestSuite) rcloneLogOffsets() map[string]int64 {
	offsets := map[string]int64{}
	for _, workerID := range []string{s.workerA, s.workerB} {
		offsets[workerID] = s.rcloneLogSize(workerID)
	}
	return offsets
}

func (s *E2ETestSuite) rcloneLogPath(workerID string) string {
	return filepath.Join(s.env.WorkDir(), "agents", workerID, "rclone.log")
}

func (s *E2ETestSuite) rcloneLogSize(workerID string) int64 {
	info, err := os.Stat(s.rcloneLogPath(workerID))
	if err != nil {
		return 0
	}
	return info.Size()
}

// rcloneLogSince returns the log slice appended after offset, so a shared log
// from earlier suite cases cannot satisfy (or break) an assertion.
func (s *E2ETestSuite) rcloneLogSince(workerID string, offset int64) string {
	data, err := os.ReadFile(s.rcloneLogPath(workerID))
	s.Require().NoError(err, "read rclone log of worker %s", workerID)
	if offset < 0 || offset > int64(len(data)) {
		offset = 0
	}
	return string(data[offset:])
}

// assertChecksumRan asserts the three independent signals that a checksum
// comparison really happened on this Worker: rclone received CheckSum:true,
// it performed an md5 comparison that found a difference, and it never logged
// the size-only fallback that the disable_hashcheck default used to cause.
func (s *E2ETestSuite) assertChecksumRan(workerID string, offset int64, label string) {
	log := s.rcloneLogSince(workerID, offset)
	s.Assert().Contains(log, "CheckSum:true",
		"%s: rclone on %s did not receive the checksum config\n%s",
		label, workerID, rcloneLogTail(log))
	s.Assert().Contains(log, "md5 differ",
		"%s: rclone on %s logged no md5 comparison\n%s",
		label, workerID, rcloneLogTail(log))
	s.Assert().NotContains(log, "no hashes in common",
		"%s: --checksum degraded to size-only\n%s",
		label, rcloneLogTail(log))
	s.T().Logf("%s rclone checksum evidence (worker %s):\n%s",
		label, workerID, checksumLogEvidence(log))
}

// TestSftpChecksumWithHashcheckDisabled covers the destination-local plan: the
// scheduler picks a Worker in the destination region, so the SFTP endpoint is
// the source.
func (s *E2ETestSuite) TestSftpChecksumWithHashcheckDisabled() {
	s.runSftpChecksumCase("checksum-src", nil)
}

// TestSftpChecksumWithDestinationSftp covers the mirror direction: pinning the
// task to the source-region Worker removes the destination-local plan, so the
// shard runs source_local (local read, SFTP write) and the override has to
// land on the destination. A source-only fix would pass the previous case and
// fail this one.
func (s *E2ETestSuite) TestSftpChecksumWithDestinationSftp() {
	s.runSftpChecksumCase("checksum-dst", []string{s.workerA})
}

// runSftpChecksumCase is the shared body of the two positive cases.
//
// Both remotes are created through the normal API path, so they carry the
// built-in sftp default disable_hashcheck=true. differ.txt has the same size
// and mtime on both sides but different content, so only a checksum comparison
// can notice the change. The case asserts that the destination is replaced,
// that the SFTP endpoint got the per-job ",disable_hashcheck=false" override,
// and that rclone logged CheckSum:true plus a real md5 comparison — never the
// "no hashes in common" size-only fallback.
func (s *E2ETestSuite) runSftpChecksumCase(name string, pinnedWorkers []string) {
	ctx := context.Background()
	s.requireHashcheckDisabledRemotes()
	f := s.setupChecksumFixture(name)
	logOffsets := s.rcloneLogOffsets()

	task, err := s.serverClient.CreateTask(ctx, clients.CreateTaskRequest{
		Name:           "e2e-sftp-" + name,
		SourceFS:       remoteA + ":" + f.srcDir,
		DestinationFS:  remoteB + ":" + f.dstDir,
		ConflictPolicy: string(model.ConflictChecksum),
		PinnedWorkers:  pinnedWorkers,
	})
	s.Require().NoError(err, "create checksum task")
	s.T().Logf("Task created: %s", task.ID)

	s.Require().NoError(
		s.serverClient.WaitForTaskStatus(ctx, task.ID, model.TaskStatusCompleted, 2*time.Minute),
		"cross-region checksum task should complete")

	s.assertShardsConsistent(task.ID)
	s.assertAllShardsSFTP(task.ID)
	// Only differ.txt is transferred; same.txt is equal by checksum.
	s.assertDestMatches(f.dstDir, map[string]string{
		"same.txt":   "same\n",
		"differ.txt": "SRC1\n",
	})
	s.assertTransferStats(task.ID, map[string]string{"differ.txt": "SRC1\n"})

	assignments := s.findShardAssignments(task.ID)
	s.Require().NotEmpty(assignments)
	for _, assignment := range assignments {
		if len(pinnedWorkers) > 0 {
			s.Assert().Equal("source_local", assignment.transferMode,
				"shard %s should read locally and write over SFTP", assignment.shardID)
			s.Assert().Equal(pinnedWorkers[0], assignment.workerID,
				"shard %s should stay on the pinned Worker", assignment.shardID)
			s.Assert().False(isRemoteEndpoint(assignment.srcFS),
				"shard %s source should stay worker-local, got %q", assignment.shardID, assignment.srcFS)
			s.Assert().True(isRemoteEndpoint(assignment.dstFS),
				"shard %s destination should be the SFTP endpoint, got %q", assignment.shardID, assignment.dstFS)
		}

		// The SFTP endpoint must carry the per-job override; the other side
		// stays a plain worker-local path.
		remoteFs, localFs := assignment.srcFS, assignment.dstFS
		if isRemoteEndpoint(assignment.dstFS) {
			remoteFs, localFs = assignment.dstFS, assignment.srcFS
		}
		s.Assert().Contains(remoteFs, ",disable_hashcheck=false",
			"shard %s: sftp endpoint should restore hash capability: src=%s dst=%s",
			assignment.shardID, assignment.srcFS, assignment.dstFS)
		s.Assert().True(strings.HasPrefix(localFs, "/"),
			"shard %s: the non-sftp side should stay worker-local, got %q", assignment.shardID, localFs)

		s.assertChecksumRan(assignment.workerID, logOffsets[assignment.workerID],
			"shard "+assignment.shardID)
	}
}

// TestSftpChecksumLeavesOtherPoliciesAlone is the scoping guard: the override
// exists for an explicit checksum comparison only. An overwrite task on the
// same remotes must keep the fast default (no override, no md5 probing) — a
// fix that rewrote every sftp fs would silently slow down all other tasks.
func (s *E2ETestSuite) TestSftpChecksumLeavesOtherPoliciesAlone() {
	ctx := context.Background()
	s.requireHashcheckDisabledRemotes()
	f := s.setupChecksumFixture("checksum-scope")
	logOffsets := s.rcloneLogOffsets()

	task, err := s.serverClient.CreateTask(ctx, clients.CreateTaskRequest{
		Name:           "e2e-sftp-checksum-scope",
		SourceFS:       remoteA + ":" + f.srcDir,
		DestinationFS:  remoteB + ":" + f.dstDir,
		ConflictPolicy: string(model.ConflictOverwrite),
	})
	s.Require().NoError(err, "create overwrite task")
	s.T().Logf("Task created: %s", task.ID)

	s.Require().NoError(
		s.serverClient.WaitForTaskStatus(ctx, task.ID, model.TaskStatusCompleted, 2*time.Minute),
		"cross-region overwrite task should complete")

	s.assertShardsConsistent(task.ID)
	s.assertAllShardsSFTP(task.ID)
	// overwrite re-transfers both files regardless of content or mtime.
	s.assertDestMatches(f.dstDir, map[string]string{
		"same.txt":   "same\n",
		"differ.txt": "SRC1\n",
	})
	s.assertTransferStats(task.ID, map[string]string{
		"same.txt":   "same\n",
		"differ.txt": "SRC1\n",
	})

	assignments := s.findShardAssignments(task.ID)
	s.Require().NotEmpty(assignments)
	for _, assignment := range assignments {
		s.Assert().NotContains(assignment.srcFS, "disable_hashcheck=false",
			"shard %s: destination-local task must keep the fast sftp default: %s",
			assignment.shardID, assignment.srcFS)
		s.Assert().NotContains(assignment.dstFS, "disable_hashcheck=false",
			"shard %s: destination-local task must keep the fast sftp default: %s",
			assignment.shardID, assignment.dstFS)

		log := s.rcloneLogSince(assignment.workerID, logOffsets[assignment.workerID])
		s.Assert().Contains(log, "IgnoreTimes:true",
			"shard %s: rclone should have received the overwrite policy\n%s",
			assignment.shardID, rcloneLogTail(log))
		s.Assert().NotContains(log, "CheckSum:true",
			"shard %s: a non-checksum task must not request checksums\n%s",
			assignment.shardID, rcloneLogTail(log))
		s.Assert().NotContains(log, "md5sum",
			"shard %s: a non-checksum task must not probe sftp hashes\n%s",
			assignment.shardID, rcloneLogTail(log))
		s.Assert().NotContains(log, "no hashes in common",
			"shard %s: only --checksum can trigger the size-only fallback\n%s",
			assignment.shardID, rcloneLogTail(log))
	}
}

// rcloneLogTail keeps a failure message readable: the whole debug log of a
// transfer is far too long for a testify diff.
func rcloneLogTail(log string) string {
	const keep = 40
	lines := strings.Split(strings.TrimRight(log, "\n"), "\n")
	if len(lines) > keep {
		lines = lines[len(lines)-keep:]
	}
	return strings.Join(lines, "\n")
}

// checksumLogEvidence extracts the lines that prove the checksum path, so a
// passing run still shows the operator what was observed.
func checksumLogEvidence(log string) string {
	var kept []string
	for _, line := range strings.Split(log, "\n") {
		switch {
		case strings.Contains(line, "CheckSum:true"),
			strings.Contains(line, "md5 differ"),
			strings.Contains(line, "md5sum"),
			strings.Contains(line, "no hashes in common"):
			kept = append(kept, strings.TrimSpace(line))
		}
	}
	if len(kept) > 20 {
		kept = kept[len(kept)-20:]
	}
	return strings.Join(kept, "\n")
}
