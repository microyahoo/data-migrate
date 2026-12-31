package dmctl

import (
	"context"
	"os"
)

func openRegularInput(ctx context.Context, path string) (*os.File, os.FileInfo, error) {
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	info, err := os.Stat(path)
	if err != nil {
		return nil, nil, failure(2, "input_file_unreadable")
	}
	if !info.Mode().IsRegular() {
		return nil, nil, failure(2, "input_file_must_be_regular")
	}
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	file, err := openInputFile(path)
	if err != nil {
		return nil, nil, failure(2, "input_file_unreadable")
	}
	info, err = file.Stat()
	if canceled := ctx.Err(); canceled != nil {
		file.Close()
		return nil, nil, canceled
	}
	if err != nil {
		file.Close()
		return nil, nil, failure(2, "input_file_unreadable")
	}
	if !info.Mode().IsRegular() {
		file.Close()
		return nil, nil, failure(2, "input_file_must_be_regular")
	}
	return file, info, nil
}
