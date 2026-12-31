package main

import (
	"context"
	"os"
	"os/signal"

	"github.com/microyahoo/dataflux/internal/dmctl"
)

func main() {
	ignoreSIGPIPE()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	code := dmctl.Run(ctx, os.Args[1:], os.Stdin, os.Stdout, os.Stderr)
	stop()
	os.Exit(code)
}
