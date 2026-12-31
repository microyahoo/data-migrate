package dmctl

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"testing/iotest"
	"time"
)

func testManifestReader(testContext *testing.T, content string) *manifestReader {
	testContext.Helper()
	path := filepath.Join(testContext.TempDir(), "manifest.txt")
	if err := os.WriteFile(path, []byte(content), 0600); err != nil {
		testContext.Fatal(err)
	}
	file, info, err := openRegularInput(context.Background(), path)
	if err != nil {
		testContext.Fatal(err)
	}
	testContext.Cleanup(func() { file.Close() })
	return &manifestReader{file: file, original: info, reader: io.LimitedReader{R: file, N: info.Size()}}
}

func TestManifestReaderExactLength(testContext *testing.T) {
	const content = "first.txt\nsecond.txt\n"
	const footer = "multipart-ending"
	for _, scenario := range []string{"unchanged", "truncated", "grown", "modified"} {
		testContext.Run(scenario, func(testContext *testing.T) {
			reader := testManifestReader(testContext, content)
			if err := reader.check(); err != nil {
				testContext.Fatal(err)
			}
			stream := io.MultiReader(reader, strings.NewReader(footer))
			prefix := make([]byte, len("first.txt\n"))
			if _, err := io.ReadFull(stream, prefix); err != nil {
				testContext.Fatal(err)
			}
			var changeErr error
			switch scenario {
			case "truncated":
				changeErr = os.Truncate(reader.file.Name(), int64(len(prefix)))
			case "grown":
				changeErr = os.Truncate(reader.file.Name(), int64(len(content)+1))
			case "modified":
				changedAt := reader.original.ModTime().Add(time.Second)
				changeErr = os.Chtimes(reader.file.Name(), changedAt, changedAt)
			}
			if changeErr != nil {
				testContext.Fatal(changeErr)
			}
			rest, err := io.ReadAll(stream)
			actual := string(prefix) + string(rest)
			switch scenario {
			case "unchanged":
				if err != nil || actual != content+footer {
					testContext.Fatalf("data=%q err=%v", actual, err)
				}
			case "truncated":
				if !errors.Is(err, io.ErrUnexpectedEOF) || actual != string(prefix) {
					testContext.Fatalf("short read reached multipart ending: data=%q err=%v", actual, err)
				}
			default:
				if err == nil || code(err) != 2 || err.Error() != "manifest_file_changed" || actual != content {
					testContext.Fatalf("changed file reached multipart ending: data=%q err=%v", actual, err)
				}
			}
		})
	}
}

func TestManifestReaderEOFWithData(testContext *testing.T) {
	for _, content := range []string{"", "first.txt\n", "first.txt\nsecond.txt\n"} {
		testContext.Run(content, func(testContext *testing.T) {
			reader := testManifestReader(testContext, "first.txt\nsecond.txt\n")
			reader.reader.R = iotest.DataErrReader(strings.NewReader(content))
			data, err := io.ReadAll(io.MultiReader(reader, strings.NewReader("ending")))
			if int64(len(content)) == reader.original.Size() {
				if err != nil || string(data) != content+"ending" {
					testContext.Fatalf("exact EOF: data=%q err=%v", data, err)
				}
			} else if !errors.Is(err, io.ErrUnexpectedEOF) || string(data) != content {
				testContext.Fatalf("short EOF: data=%q err=%v", data, err)
			}
		})
	}
}
