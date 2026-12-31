//go:build linux || darwin

package dmctl

import (
	"context"
	"errors"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

func TestInputRejectsFIFO(testContext *testing.T) {
	if len(os.Args) >= 3 && os.Args[len(os.Args)-3] == "--dmctl-input-probe" {
		operation, path := os.Args[len(os.Args)-2], os.Args[len(os.Args)-1]
		if operation == "raw" {
			file, err := openInputFile(path)
			if err != nil {
				testContext.Fatal(err)
			}
			defer file.Close()
			info, err := file.Stat()
			if err != nil || info.Mode()&os.ModeNamedPipe == 0 {
				testContext.Fatalf("expected a nonblocking FIFO handle: %v", err)
			}
			return
		}
		app := application{store: testStore(testContext), http: newHTTP(), out: io.Discard}
		app.http.Transport = roundTripFunc(func(*http.Request) (*http.Response, error) {
			testContext.Error("FIFO input reached HTTP")
			return nil, errors.New("unexpected request")
		})
		root := app.root()
		root.SetArgs(inputCommandArgs(operation, path))
		err := root.ExecuteContext(context.Background())
		if err == nil || code(err) != 2 || err.Error() != "input_file_must_be_regular" {
			testContext.Fatalf("FIFO input was not rejected: %v", err)
		}
		return
	}
	directory := testContext.TempDir()
	fifo := filepath.Join(directory, "input.fifo")
	if err := unix.Mkfifo(fifo, 0600); err != nil {
		testContext.Fatal(err)
	}
	link := filepath.Join(directory, "input-link")
	if err := os.Symlink(fifo, link); err != nil {
		testContext.Fatal(err)
	}
	for _, operation := range []string{"task", "remote", "upload", "raw"} {
		for _, path := range []string{fifo, link} {
			testContext.Run(operation+"/"+filepath.Base(path), func(testContext *testing.T) {
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				command := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestInputRejectsFIFO$", "--", "--dmctl-input-probe", operation, path)
				output, err := command.CombinedOutput()
				if ctx.Err() != nil {
					testContext.Fatalf("input handling blocked on a FIFO without a writer: %v %s", err, output)
				}
				if err != nil {
					testContext.Fatalf("input probe failed: %v %s", err, output)
				}
			})
		}
	}
}
