package agent

import (
	"bufio"
	"errors"
	"fmt"
	"io"

	"github.com/microyahoo/dataflux/internal/rclonemodel"
)

// newManifestScanner bounds one manifest line to rclonemodel.MaxManifestLineBytes.
// The planning pass and the real split both use it, so the Agent's two passes
// agree with each other (the Server's reader uses the same bound with one extra
// byte for the newline; see MaxManifestLineBytes). newLargeScanner's 16 MiB
// limit stays for diff/list/export_attrs inputs, which legitimately carry
// longer records.
func newManifestScanner(r io.Reader) *bufio.Scanner {
	s := bufio.NewScanner(r)
	s.Buffer(make([]byte, 64*1024), rclonemodel.MaxManifestLineBytes)
	return s
}

// manifestScanError turns bufio's token-too-long error into the line-numbered
// message the Server's upload path already emits.
func manifestScanError(err error, linesRead int) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, bufio.ErrTooLong) {
		return fmt.Errorf("manifest line %d exceeds %d bytes; a manifest line must be a path",
			linesRead+1, rclonemodel.MaxManifestLineBytes)
	}
	return err
}
