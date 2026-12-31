package agent

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/google/uuid"
	"go.uber.org/zap"

	"github.com/microyahoo/dataflux/internal/logging"
)

// materializeInventory is the local-only or cross-region form. Network inputs
// have no implicit local equivalent: regions use independent namespaces.
func (e *Executor) materializeInventory(ctx context.Context, fs, path, output string) error {
	return e.materializeManifestFile(ctx, fs, path, "", output)
}

// materializeManifestFile links a readable, explicitly authorized local file,
// otherwise downloads exactly one object through an asynchronous RC job.
// The remote address must survive localization so a missing mount can fall back.
func (e *Executor) materializeManifestFile(ctx context.Context, fs, path, localPath, output string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if fs == "" && filepath.IsAbs(path) {
		localPath = path
	} else if filepath.IsAbs(fs) {
		localPath = filepath.Join(fs, filepath.FromSlash(strings.TrimLeft(path, "/")))
	}
	if localPath != "" {
		logger := e.logCtx(ctx)
		if err := readableManifestFile(localPath); err == nil {
			kind, err := linkProcessorRawFile(localPath, output)
			if err == nil {
				logger.Info("manifest local input",
					zap.String("path", localPath),
					zap.String("destination", output),
					zap.String("link", kind))
				return nil
			}
			logger.Warn("manifest local input link failed",
				zap.String("path", localPath),
				zap.String("destination", output),
				zap.String("link", kind),
				logging.Err(err))
		} else {
			logger.Warn("manifest local input unavailable",
				zap.String("path", localPath),
				zap.String("transport", remotePath(fs, path)),
				logging.Err(err))
		}
	}
	return e.copyInventoryFile(ctx, fs, path, output)
}

func readableManifestFile(path string) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() {
		return fmt.Errorf("manifest is not a regular file: %s", path)
	}
	return nil
}

// Readers must never observe an incomplete shard or completion marker.
//
// A failed temp file is KEPT, for diagnosis -- unlike the export_attrs phase,
// which keeps its temp files so a later attempt can resume from them (see
// export_attrs.go). Both reasons are real and they are not the same one; a
// garbage collector that deletes "leftover temp files" must not assume either.
// Artifact GC is separate and is not enabled.
func writeManifestArtifact(path string, data []byte) error {
	partial := path + artifactSuffix
	f, err := os.OpenFile(partial, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o640)
	if err != nil {
		return err
	}
	if _, err := f.Write(data); err != nil {
		f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	return os.Rename(partial, path)
}

func (e *Executor) copyInventoryFile(ctx context.Context, fs, path, output string) error {
	if fs == "" && filepath.IsAbs(path) {
		fs, path = filepath.Dir(path), filepath.Base(path)
	}
	// SFTP absolute directories belong in fs; remote must be the file basename.
	spec := remotePath(fs, path)
	if strings.IndexByte(spec, ':') > 0 {
		var ok bool
		fs, path, ok = splitAgentRemoteFile(spec)
		if !ok {
			return fmt.Errorf("invalid manifest file %q", spec)
		}
	} else {
		if err := readableManifestFile(spec); err != nil {
			return fmt.Errorf("manifest %q was read as a local path on this Worker and is not there; if the manifest remote lives in another region the split must use its SFTP transport: %w", spec, err)
		}
		fs, path = filepath.Dir(spec), filepath.Base(spec)
	}
	started := time.Now()
	e.logCtx(ctx).Info("inventory RC copyfile start",
		zap.String("src_fs", fs),
		zap.String("src_remote", path),
		zap.String("dst_fs", filepath.Dir(output)),
		zap.String("dst_remote", filepath.Base(output)))
	// Publish only a complete file. Partial files are retained on failure for
	// diagnosis; GC is deliberately not enabled.
	partial := output + "." + uuid.NewString() + artifactSuffix
	if e.cfg.IndependentRCD {
		command, _ := ctx.Value(copyCommandKey{}).(string)
		partial = output + "." + copyStepGroup(command, fs, path, output) + artifactSuffix
	}
	if err := e.copyFile(ctx, fs, path, filepath.Dir(partial), filepath.Base(partial)); err != nil {
		e.logCtx(ctx).Error("inventory RC copyfile failed",
			zap.String("source", spec),
			zap.String("destination", partial),
			zap.Float64("elapsed_ms", float64(time.Since(started))/float64(time.Millisecond)),
			logging.Err(err))
		return err
	}
	info, err := os.Stat(partial)
	if e.cfg.IndependentRCD && os.IsNotExist(err) {
		return readableManifestFile(output)
	}
	if err != nil {
		return fmt.Errorf("stat staged inventory: %w", err)
	}
	if !info.Mode().IsRegular() {
		return fmt.Errorf("staged manifest is not a regular file: %s", partial)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := os.Rename(partial, output); err != nil {
		return err
	}
	elapsed := time.Since(started)
	e.logCtx(ctx).Info("inventory RC copyfile complete",
		zap.String("source", spec),
		zap.String("destination", output),
		zap.Int64("bytes", info.Size()),
		zap.Float64("elapsed_ms", float64(elapsed)/float64(time.Millisecond)),
		zap.Float64("bytes_per_second", float64(info.Size())/elapsed.Seconds()))
	return nil
}
