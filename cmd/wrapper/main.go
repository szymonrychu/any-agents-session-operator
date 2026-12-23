// Command wrapper drives one interactive Claude Code session and serves it over HTTP.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/szymonrychu/any-agents-session-operator/internal/logs"
	"github.com/szymonrychu/any-agents-session-operator/internal/settings"
	"github.com/szymonrychu/any-agents-session-operator/internal/wrapper"
)

func main() {
	logs.Setup(os.Stderr, "wrapper")
	flags := flag.NewFlagSet("wrapper", flag.ContinueOnError)
	flags.SetOutput(io.Discard) // the returned error is logged
	managed := flags.Bool("print-managed-settings", false, "print Claude's managed settings and exit")
	if err := flags.Parse(os.Args[1:]); err != nil {
		slog.Error("wrapper failed", "err", err)
		os.Exit(2)
	}
	if *managed {
		raw, err := settings.RenderManaged()
		if err != nil {
			slog.Error("render managed settings", "err", err)
			os.Exit(1)
		}
		fmt.Println(string(raw))
		return
	}
	code, err := run()
	if err != nil {
		slog.Error("wrapper failed", "err", err)
		os.Exit(1)
	}
	os.Exit(code)
}

func run() (int, error) {
	cfg, err := wrapper.FromEnv(os.Environ())
	if err != nil {
		return 0, err
	}
	runtime, err := wrapper.New(cfg)
	if err != nil {
		return 0, err
	}
	defer runtime.Close()
	listener, err := net.Listen("tcp", cfg.Listen)
	if err != nil {
		return 0, err
	}
	server := &http.Server{Handler: runtime.Handler(), ReadHeaderTimeout: 10 * time.Second}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()
	served, cancel := context.WithCancel(ctx)
	defer cancel()
	serveErr := make(chan error, 1)
	go func() {
		if err := server.Serve(listener); !errors.Is(err, http.ErrServerClosed) {
			serveErr <- err
			cancel()
		}
	}()
	code := runtime.Run(served)
	shutdown, done := context.WithTimeout(context.Background(), 500*time.Millisecond) // within the grace period
	defer done()
	if err := server.Shutdown(shutdown); err != nil {
		_ = server.Close()
	}
	select {
	case err := <-serveErr:
		return 0, err
	default:
		return code, nil
	}
}
