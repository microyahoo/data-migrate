package agent

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path"
	"path/filepath"
	"strings"

	"go.uber.org/zap"
)

func (e *Executor) ensureManifestAvailable(ctx context.Context, manifestPath, stagingPath, taskID, attemptID string, localAllowed bool) (string, error) {
	stagingPath = strings.TrimSpace(stagingPath)
	// Without explicit same-region permission, a same-named file may belong to
	// another storage namespace and must not override the transport source.
	if err := readableManifestFile(manifestPath); err == nil && (stagingPath == "" || localAllowed) {
		e.logCtx(ctx).Info("manifest is locally accessible",
			zap.String("attempt_id", attemptID),
			zap.String("manifest", manifestPath))
		return manifestPath, nil
	}
	if stagingPath == "" {
		return "", fmt.Errorf("manifest %q is not visible on this Worker and no cross-region staging path was provided; ensure Workers in the same region mount the same worker_dir path (and the same manifest_dir when it is configured)", manifestPath)
	}
	e.logCtx(ctx).Info("manifest is not locally visible; staging through rclone RC",
		zap.String("attempt_id", attemptID),
		zap.String("manifest", manifestPath),
		zap.String("source", stagingPath))
	staged, err := e.stageManifest(ctx, manifestPath, stagingPath, taskID, attemptID)
	if err != nil {
		return "", err
	}
	return staged, nil
}

func (e *Executor) stageManifest(ctx context.Context, producerPath, sourceSpec, taskID, attemptID string) (string, error) {
	// Local reuse is decided by ensureManifestAvailable using region provenance.
	// Never stat producerPath here: cross-region paths may name unrelated files.
	sourceFS, sourceRemote, ok := splitAgentRemoteFile(sourceSpec)
	if !ok {
		return "", fmt.Errorf("manifest %q is not visible on this Worker and staging source %q is invalid", producerPath, sourceSpec)
	}
	if err := validateWorkPathID("copy attempt ID", attemptID); err != nil {
		return "", err
	}
	partsDir, metadataDir, err := e.stagedManifestWorkDirs(taskID)
	if err != nil {
		return "", err
	}
	sourceName := path.Base(strings.TrimSpace(sourceRemote))
	if sourceName == "" || sourceName == "." || sourceName == "/" || sourceName == ".." {
		sourceName = "manifest-shard.txt"
	}
	ext := path.Ext(sourceName)
	stem := strings.TrimSuffix(sourceName, ext)
	localName := stem + "-" + attemptID + ext
	metadataName := stem + "-" + attemptID + ".json"
	localPath := filepath.Join(partsDir, localName)
	metadataPath := filepath.Join(metadataDir, metadataName)
	metadata, _ := json.MarshalIndent(struct {
		TaskID               string `json:"task_id"`
		AttemptID            string `json:"attempt_id"`
		ProducerManifestPath string `json:"producer_manifest_path"`
		TransportSource      string `json:"transport_source"`
		SourceFS             string `json:"source_fs"`
		SourceRemote         string `json:"source_remote"`
		DestinationFS        string `json:"destination_fs"`
		DestinationRemote    string `json:"destination_remote"`
		StagedManifestPath   string `json:"staged_manifest_path"`
		MetadataPath         string `json:"metadata_path"`
	}{
		TaskID: taskID, AttemptID: attemptID,
		ProducerManifestPath: producerPath, TransportSource: sourceSpec,
		SourceFS: sourceFS, SourceRemote: sourceRemote,
		DestinationFS: partsDir, DestinationRemote: localName,
		StagedManifestPath: localPath, MetadataPath: metadataPath,
	}, "", "  ")
	if err := os.WriteFile(metadataPath, append(metadata, '\n'), 0o640); err != nil {
		return "", fmt.Errorf("write manifest staging metadata: %w", err)
	}
	// Do not stream through the Agent process or Server. The Worker rclone RC
	// copies the shard directly from its input remote into worker_dir.
	e.logCtx(ctx).Info("manifest staging copyfile",
		zap.String("task_id", taskID),
		zap.String("attempt_id", attemptID),
		zap.String("source", sourceSpec),
		zap.String("destination", localPath),
		zap.String("src_fs", sourceFS),
		zap.String("src_remote", sourceRemote))
	if err := e.copyInventoryFile(ctx, sourceFS, sourceRemote, localPath); err != nil {
		return "", fmt.Errorf("rc copyfile shard manifest source=%s destination=%s (srcFs=%q srcRemote=%q dstFs=%q dstRemote=%q): %w",
			sourceSpec, localPath, sourceFS, sourceRemote, partsDir, localName, err)
	}
	e.logCtx(ctx).Info("manifest staged by rclone RC",
		zap.String("task_id", taskID),
		zap.String("attempt_id", attemptID),
		zap.String("source", sourceSpec),
		zap.String("destination", localPath))
	return localPath, nil
}

func splitAgentRemoteFile(spec string) (fs, remote string, ok bool) {
	spec = strings.TrimSpace(spec)
	colon := strings.IndexByte(spec, ':')
	if colon <= 0 {
		return "", "", false
	}
	remotePath := spec[colon+1:]
	if remotePath == "" || strings.HasSuffix(remotePath, "/") {
		return "", "", false
	}
	remote = path.Base(remotePath)
	if remote == "" || remote == "." || remote == "/" || remote == ".." {
		return "", "", false
	}

	// operations/copyfile resolves srcRemote relative to the filesystem root.
	// Keep the parent directory in srcFs and pass only the object name as
	// srcRemote. In particular, an absolute SFTP path in srcRemote can be
	// statted successfully but later opened relative to the login directory.
	fs = spec[:colon+1]
	if parent := path.Dir(remotePath); parent != "." {
		fs += parent
	}
	return fs, remote, true
}
