package agent

import (
	"bytes"
	"fmt"
	"io"
	"os"
	"path/filepath"
)

// publishManifestFile publishes only a complete, flushed manifest. Keep failed
// partial files alongside the output for diagnosis; retention is not enabled.
func publishManifestFile(source, destination string, expectedLines uint64) (err error) {
	in, err := os.Open(source)
	if err != nil {
		return err
	}
	defer in.Close()
	info, err := in.Stat()
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() {
		return fmt.Errorf("manifest source is not a regular file: %s", source)
	}
	out, err := os.CreateTemp(filepath.Dir(destination), filepath.Base(destination)+artifactTmpGlob)
	if err != nil {
		return err
	}
	defer out.Close()
	defer func() {
		if err != nil {
			err = fmt.Errorf("publish manifest %s -> %s (partial retained at %s): %w", source, destination, out.Name(), err)
		}
	}()
	if err = out.Chmod(0o640); err != nil {
		return err
	}
	if err = copyManifestContents(out, in, info.Size(), expectedLines); err != nil {
		return err
	}
	if err = finishManifestFile(out, info.Size()); err != nil {
		return err
	}
	return os.Rename(out.Name(), destination)
}

type manifestCopyWriter struct {
	writer io.Writer
	lines  uint64
}

func (w *manifestCopyWriter) Write(data []byte) (int, error) {
	n, err := w.writer.Write(data)
	w.lines += uint64(bytes.Count(data[:n], []byte{'\n'}))
	return n, err
}

func copyManifestContents(out io.Writer, in io.Reader, expectedBytes int64, expectedLines uint64) error {
	// Hide both optional fast-path interfaces. io.Copy(*os.File, *os.File)
	// may use kernel/filesystem copy offload on Linux instead of reading the
	// contents. Use explicit reads/writes and reject premature EOF regardless
	// of whether the underlying filesystem reports a copy error.
	writer := &manifestCopyWriter{writer: out}
	written, err := io.CopyBuffer(writer, struct{ io.Reader }{in}, make([]byte, 1024*1024))
	if err != nil {
		return err
	}
	if written != expectedBytes {
		return fmt.Errorf("manifest copy size mismatch: copied=%d expected=%d", written, expectedBytes)
	}
	// The expected count comes from comparison/export, independently of file
	// metadata. Even a stale source size must not make a short result succeed.
	if writer.lines != expectedLines {
		return fmt.Errorf("manifest copy line count mismatch: copied=%d expected=%d", writer.lines, expectedLines)
	}
	return nil
}

func finishManifestFile(file *os.File, expectedBytes int64) error {
	if err := file.Sync(); err != nil {
		return fmt.Errorf("sync manifest %s: %w", file.Name(), err)
	}
	if err := file.Close(); err != nil {
		return fmt.Errorf("close manifest %s: %w", file.Name(), err)
	}
	info, err := os.Stat(file.Name())
	if err != nil {
		return fmt.Errorf("stat written manifest %s: %w", file.Name(), err)
	}
	if info.Size() != expectedBytes {
		return fmt.Errorf("manifest size mismatch for %s: stored=%d expected=%d", file.Name(), info.Size(), expectedBytes)
	}
	return nil
}
