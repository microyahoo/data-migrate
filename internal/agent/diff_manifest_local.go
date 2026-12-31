package agent

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
)

const (
	diffWalkReadBatch    = 1024
	diffWalkWorkerBuffer = 1 << 20
	diffWalkWriterBuffer = 16 << 20
	diffWalkQueueSize    = 4096
	diffWalkResultQueue  = 128
	diffWalkMaxWorkers   = 32
)

// writeLocalDirectoryInventory is adapted from a concurrent subdirectory walker and
// walkEngine. It emits directly into one raw inventory instead of creating a
// fragment per selected directory. The output order is intentionally undefined:
// the processor Worker performs the required external sort afterwards.
func writeLocalDirectoryInventory(ctx context.Context, root, selection, output string, concurrency int) (uint64, error) {
	root = filepath.Clean(root)
	if !filepath.IsAbs(root) {
		return 0, fmt.Errorf("local inventory root must be absolute: %q", root)
	}
	return walkSelectedDirectories(ctx, root, selection, output, concurrency)
}

// writeLocalAllFilesInventory recursively writes every regular file under the
// selected local root. The temporary selection is retained with the rest of
// the task artifacts for diagnosis.
func writeLocalAllFilesInventory(ctx context.Context, root, output string, concurrency int) (uint64, error) {
	root = filepath.Clean(root)
	info, err := os.Stat(root)
	if err != nil {
		return 0, fmt.Errorf("stat local inventory root: %w", err)
	}
	if !info.IsDir() {
		return 0, fmt.Errorf("all-files inventory root is not a directory: %s", root)
	}
	selection := output + ".all-files.selection.txt"
	if err := os.WriteFile(selection, []byte(".\n"), 0o640); err != nil {
		return 0, fmt.Errorf("create all-files selection: %w", err)
	}
	return walkSelectedDirectories(ctx, root, selection, output, concurrency)
}

func walkSelectedDirectories(parent context.Context, root, selection, output string, concurrency int) (uint64, error) {
	out, err := os.OpenFile(output, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o640)
	if err != nil {
		return 0, err
	}
	defer out.Close()
	bw := bufio.NewWriterSize(out, diffWalkWriterBuffer)
	lines, walkErr := walkSelectedDirectoriesToSink(parent, root, selection, concurrency, func(buffer []byte) error {
		_, err := bw.Write(buffer)
		return err
	})
	if err := bw.Flush(); err != nil && walkErr == nil {
		walkErr = err
	}
	return lines, walkErr
}

// walkSelectedDirectoriesToSink is the concurrent local walker used by both
// diff inventories and streaming copy manifests. One writer goroutine calls
// sink, preserving bounded memory while workers continue traversing paths.
func walkSelectedDirectoriesToSink(parent context.Context, root, selection string, concurrency int, sink func([]byte) error) (uint64, error) {
	if concurrency <= 0 {
		concurrency = runtime.NumCPU() * 2
	}
	if concurrency > diffWalkMaxWorkers {
		concurrency = diffWalkMaxWorkers
	}
	ctx, cancel := context.WithCancel(parent)
	defer cancel()

	dirCh := make(chan string, diffWalkQueueSize)
	resultCh := make(chan []byte, diffWalkResultQueue)
	bufferPool := make(chan []byte, concurrency*2)
	for range concurrency * 2 {
		bufferPool <- make([]byte, 0, diffWalkWorkerBuffer)
	}

	var pending atomic.Int64
	var seeded atomic.Bool
	var closeOnce sync.Once
	closeDirs := func() { closeOnce.Do(func() { close(dirCh) }) }

	var firstErr error
	var errorMu sync.Mutex
	fail := func(err error) {
		if err == nil {
			return
		}
		errorMu.Lock()
		if firstErr == nil {
			firstErr = err
			cancel()
		}
		errorMu.Unlock()
	}

	var lines uint64
	var writerWG sync.WaitGroup
	writerWG.Add(1)
	go func() {
		defer writerWG.Done()
		for {
			select {
			case <-ctx.Done():
				return
			case buffer, ok := <-resultCh:
				if !ok {
					return
				}
				if len(buffer) > 0 {
					if err := sink(buffer); err != nil {
						fail(err)
						return
					}
					lines += uint64(bytes.Count(buffer, []byte{'\n'}))
				}
				select {
				case bufferPool <- buffer[:0]:
				case <-ctx.Done():
					return
				}
			}
		}
	}()

	enqueueSeed := func(path string) error {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		pending.Add(1)
		select {
		case dirCh <- path:
			return nil
		case <-ctx.Done():
			pending.Add(-1)
			return ctx.Err()
		}
	}

	var workers sync.WaitGroup
	for range concurrency {
		workers.Add(1)
		go func() {
			defer workers.Done()
			var buffer []byte
			select {
			case buffer = <-bufferPool:
			case <-ctx.Done():
				return
			}
			defer func() {
				if len(buffer) == 0 {
					return
				}
				select {
				case resultCh <- buffer:
				case <-ctx.Done():
				}
			}()

			localStack := make([]string, 0, 32)
			flush := func() bool {
				if len(buffer) == 0 {
					return true
				}
				select {
				case resultCh <- buffer:
					select {
					case buffer = <-bufferPool:
						return true
					case <-ctx.Done():
						return false
					}
				case <-ctx.Done():
					return false
				}
			}
			enqueueChild := func(path string) bool {
				pending.Add(1)
				select {
				case dirCh <- path:
					return true
				default:
					localStack = append(localStack, path)
					return true
				case <-ctx.Done():
					pending.Add(-1)
					return false
				}
			}

			for {
				var current string
				if len(localStack) > 0 {
					current = localStack[len(localStack)-1]
					localStack = localStack[:len(localStack)-1]
				} else {
					select {
					case <-ctx.Done():
						return
					case path, ok := <-dirCh:
						if !ok {
							return
						}
						current = path
					}
				}

				func() {
					defer func() {
						if pending.Add(-1) == 0 && seeded.Load() {
							closeDirs()
						}
					}()
					info, err := os.Lstat(current)
					if err != nil {
						if os.IsNotExist(err) {
							return
						}
						fail(err)
						return
					}
					if info.Mode()&os.ModeSymlink != 0 {
						return
					}
					// Regular files only. "not a directory" also admits sockets,
					// FIFOs and device nodes, and those used to land in the
					// inventory. That broke the inventory's own contract in two
					// ways: source_lines counted entries the attribute pass then
					// dropped as non-regular, and feeding an inventory back as a
					// file_list failed outright -- the file_list branch rejects a
					// non-regular entry as an input error, so the system's own
					// output was not a valid input to it.
					if info.Mode().IsRegular() {
						rel, err := filepath.Rel(root, current)
						if err != nil {
							fail(err)
							return
						}
						buffer = append(buffer, filepath.ToSlash(rel)...)
						buffer = append(buffer, '\n')
						if len(buffer) >= diffWalkWorkerBuffer && !flush() {
							return
						}
						return
					}

					f, err := os.Open(current)
					if err != nil {
						fail(err)
						return
					}
					defer f.Close()
					for {
						entries, readErr := f.ReadDir(diffWalkReadBatch)
						for _, entry := range entries {
							if entry.Type()&os.ModeSymlink != 0 {
								continue
							}
							fullPath := filepath.Join(current, entry.Name())
							if entry.IsDir() {
								if !enqueueChild(fullPath) {
									return
								}
								continue
							}
							// Same rule as the Lstat path below: regular files only.
							//
							// Type() is the dirent's own d_type, so this costs no
							// syscall. It returns 0 for a regular file AND for
							// "unknown"; treating 0 as regular is deliberate --
							// calling Info() to tell the two apart would stat every
							// file and erase the point of this fast path. A
							// filesystem that reports DT_UNKNOWN can still let an
							// exotic type through, and the attribute pass counts it
							// as skipped rather than silently dropping it.
							if entry.Type() != 0 && !entry.Type().IsRegular() {
								continue
							}
							rel, err := filepath.Rel(root, fullPath)
							if err != nil {
								fail(err)
								return
							}
							buffer = append(buffer, filepath.ToSlash(rel)...)
							buffer = append(buffer, '\n')
							if len(buffer) >= diffWalkWorkerBuffer && !flush() {
								return
							}
						}
						if readErr == io.EOF {
							break
						}
						if readErr != nil {
							fail(readErr)
							return
						}
					}
				}()
			}
		}()
	}

	seedErr := seedLocalDirectoryWalk(ctx, root, selection, enqueueSeed)
	seeded.Store(true)
	if seedErr != nil {
		fail(seedErr)
	} else if pending.Load() == 0 {
		closeDirs()
	}
	workers.Wait()
	close(resultCh)
	writerWG.Wait()
	if seedErr != nil {
		return 0, seedErr
	}
	errorMu.Lock()
	walkErr := firstErr
	errorMu.Unlock()
	if walkErr != nil {
		return 0, walkErr
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	return lines, nil
}

// seedLocalDirectoryWalk enqueues the selected directories, dropping any
// selection whose ancestor is also selected.
//
// Without the ancestor filter, selecting "a" and "a/b" traverses a/b twice and
// emits every file under it twice. That used to be harmless because sort_export
// ran `sort -u` right after; export manifests deliberately do NOT sort, so the
// duplicate would reach source-files.txt and from there the copy shards.
//
// The whole selection is read before anything is enqueued: a selection is at
// most a few thousand hand-picked paths, so this costs nothing, while a
// streaming implementation could not know that a later line covers an earlier
// one. A "." seed covers everything and is normalised to the empty relative path
// so that the same rule applies to it.
func seedLocalDirectoryWalk(ctx context.Context, root, selection string, enqueue func(string) error) error {
	in, err := os.Open(selection)
	if err != nil {
		return err
	}
	defer in.Close()

	seeds := make([]directorySeed, 0, 64)
	for scanner := newLargeScanner(in); scanner.Scan(); {
		raw := strings.TrimSpace(scanner.Text())
		seed := directorySeed{candidate: root}
		if raw != "." {
			entry, ok, err := normalizedSelectionEntry(raw, true)
			if err != nil {
				return err
			}
			if !ok {
				continue
			}
			seed.candidate = filepath.Join(root, filepath.FromSlash(entry))
			seed.rel = filepath.ToSlash(entry)
		}
		seeds = append(seeds, seed)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	for _, seed := range dropCoveredSeeds(seeds) {
		if err := enqueue(seed.candidate); err != nil {
			return err
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return nil
}

// directorySeed is one selected directory: the path to traverse and its form
// relative to the walk root ("" is the root itself).
type directorySeed struct {
	rel       string
	candidate string
}

// dropCoveredSeeds removes every seed that another seed already covers.
//
// Coverage is by path SEGMENT, not by string prefix: "a/b" covers "a/b/c" but
// not "a/bc". The empty relative path (the root) covers everything.
func dropCoveredSeeds(seeds []directorySeed) []directorySeed {
	// Deduplicate first. The same directory listed twice -- "a" and "a", or "a"
	// and "./a" -- is walked twice, and the inventory then names every file
	// twice. The Server does not dedupe dir_list selections, and the materialize
	// sort -u only runs for file_list, so this is the only place that can catch
	// it. Identity is the cleaned relative path, not the raw string.
	unique := make([]directorySeed, 0, len(seeds))
	seen := make(map[string]struct{}, len(seeds))
	for _, seed := range seeds {
		key := seed.rel
		if cleaned := strings.TrimPrefix(filepath.ToSlash(filepath.Clean("/"+key)), "/"); cleaned != "" || key != "" {
			key = cleaned
		}
		if _, ok := seen[key]; ok {
			continue
		}
		seen[key] = struct{}{}
		unique = append(unique, seed)
	}
	seeds = unique

	kept := make([]directorySeed, 0, len(seeds))
	for i, candidate := range seeds {
		covered := false
		for j, other := range seeds {
			if i == j {
				continue
			}
			if coversSeed(other.rel, candidate.rel) {
				covered = true
				break
			}
		}
		if !covered {
			kept = append(kept, candidate)
		}
	}
	return kept
}

// coversSeed reports whether ancestor covers descendant (strictly).
//
// "a" covers "a/b"; "" covers everything; equal paths do not cover each other.
// Duplicate selections are therefore all kept here -- dropping them is the
// caller's business, and the walker never emits a duplicate for a single seed.
func coversSeed(ancestor, descendant string) bool {
	if ancestor == descendant {
		return false
	}
	if ancestor == "" {
		return true
	}
	return strings.HasPrefix(descendant, ancestor+"/")
}
