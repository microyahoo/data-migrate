package agent

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
)

// Keep at most 500k candidate paths in memory. Reuse two batch files instead
// of producing a directory full of fragments, and never sort on a data Worker.
func (e *Executor) writeRemoteSelectedFiles(ctx context.Context, fs, selection, output string, source bool) (lines, missingLines uint64, resultErr error) {
	in, err := os.Open(selection)
	if err != nil {
		return 0, 0, err
	}
	defer in.Close()
	out, err := os.Create(output)
	if err != nil {
		return 0, 0, err
	}
	defer out.Close()
	writer := bufio.NewWriterSize(out, diffWalkWriterBuffer)
	defer func() {
		if err := writer.Flush(); resultErr == nil {
			resultErr = err
		}
	}()
	var missing *os.File
	if source {
		missing, err = os.Create(filepath.Join(filepath.Dir(output), "source-missing.txt"))
		if err != nil {
			return 0, 0, err
		}
		defer missing.Close()
	}
	batchFile, batchOutput := output+".batch-selection.txt", output+".batch-result.txt"
	batch := make(map[string]bool)
	flush := func() error {
		if len(batch) == 0 {
			return nil
		}
		f, err := os.Create(batchFile)
		if err != nil {
			return err
		}
		bw := bufio.NewWriter(f)
		for entry := range batch {
			if _, err := fmt.Fprintln(bw, entry); err != nil {
				f.Close()
				return err
			}
		}
		if err := bw.Flush(); err != nil {
			f.Close()
			return err
		}
		if err := f.Close(); err != nil {
			return err
		}
		_, err = e.rcloneLSFToFile(ctx, fs, batchFile, batchOutput)
		if err != nil && !rclonePathMissing(err) {
			return err
		}
		result, err := os.Open(batchOutput)
		if err != nil {
			return err
		}
		scanner := newLargeScanner(result)
		for scanner.Scan() {
			entry := scanner.Text()
			if found, selected := batch[entry]; selected && !found {
				if _, err := fmt.Fprintln(writer, entry); err != nil {
					result.Close()
					return err
				}
				lines++
				batch[entry] = true
			}
		}
		err = scanner.Err()
		result.Close()
		if err != nil {
			return err
		}
		if source {
			for entry, found := range batch {
				if found {
					continue
				}
				// lsf omits both directories and absent objects. Stat only omitted
				// candidates so malformed file lists fail without rejecting absences.
				cmd, err := e.rcloneCommand(ctx, "lsjson", "--stat", remotePath(fs, entry))
				if err != nil {
					return err
				}
				data, err := cmd.Output()
				if err == nil {
					var info struct {
						IsDir bool `json:"IsDir"`
					}
					if err := json.Unmarshal(data, &info); err != nil {
						return err
					}
					if info.IsDir {
						return fmt.Errorf("specified file list entry %q is a directory", entry)
					}
					if _, err := fmt.Fprintln(writer, entry); err != nil {
						return err
					}
					lines++
					continue
				}
				if !rclonePathMissing(err) {
					return fmt.Errorf("stat selected remote file %q: %w", entry, err)
				}
				if _, err := fmt.Fprintln(missing, entry); err != nil {
					return err
				}
				missingLines++
			}
		}
		clear(batch)
		return nil
	}
	scanner := newLargeScanner(in)
	for scanner.Scan() {
		if err := ctx.Err(); err != nil {
			return 0, 0, err
		}
		entry, ok, err := normalizedSelectionEntry(scanner.Text(), false)
		if err != nil {
			return 0, 0, err
		}
		if !ok {
			continue
		}
		batch[strings.TrimRight(entry, "/")] = false
		if len(batch) >= maxListFilesFromBatch {
			if err := flush(); err != nil {
				return 0, 0, err
			}
		}
	}
	if err := scanner.Err(); err != nil {
		return 0, 0, err
	}
	if err := flush(); err != nil {
		return 0, 0, err
	}
	return lines, missingLines, nil
}

func rclonePathMissing(err error) bool {
	var exit *exec.ExitError
	return errors.As(err, &exit) && (exit.ExitCode() == 3 || exit.ExitCode() == 4)
}
