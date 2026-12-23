package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/szymonrychu/any-agents-session-operator/internal/queue"
)

const (
	retryFirst = time.Second
	retryMax   = 15 * time.Second
	attemptMax = time.Minute
)

// problem says why the database cannot be used, without the connection string. waiting is true
// while that is expected to pass by itself.
func problem(err error) (reason string, waiting bool) {
	var refused *pgconn.PgError
	if errors.As(err, &refused) {
		switch {
		case strings.HasPrefix(refused.Code, "28"):
			return "database refuses the credentials (SQLSTATE " + refused.Code + ")", false
		case strings.HasPrefix(refused.Code, "57"), strings.HasPrefix(refused.Code, "53"):
			return "database not ready (SQLSTATE " + refused.Code + ")", true
		}
		return fmt.Sprintf("database error: %s (SQLSTATE %s)", refused.Message, refused.Code), false
	}
	var connect *pgconn.ConnectError
	var network net.Error
	if errors.As(err, &connect) || errors.As(err, &network) || errors.Is(err, context.DeadlineExceeded) {
		return "database not reachable", true
	}
	// What is left may quote the connection string.
	return "database cannot be opened, check DATABASE_URL", false
}

// retry calls open until it works or ctx ends, pausing from first to longest. Each change of
// state is logged once; report gets the reason for readiness.
func retry(ctx context.Context, open func(context.Context) error, first, longest time.Duration, report func(string)) error {
	last := ""
	for pause := first; ; pause = min(2*pause, longest) {
		attempt, cancel := context.WithTimeout(ctx, attemptMax)
		err := open(attempt)
		cancel()
		if err == nil {
			if last != "" {
				slog.Info("database ready")
			}
			return nil
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if reason, waiting := problem(err); reason != last {
			last = reason
			report(reason)
			if waiting {
				slog.Warn("waiting for the database", "reason", reason)
			} else {
				slog.Error("the database cannot be used", "reason", reason)
			}
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(pause):
		}
	}
}

// waiting is alive and not ready.
func waiting(reason *atomic.Value) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(http.ResponseWriter, *http.Request) {})
	mux.HandleFunc("/", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
		_ = json.NewEncoder(w).Encode(map[string]any{"error": reason.Load()})
	})
	return mux
}

// openQueue opens the queue, serving the health endpoints on address until it is there, so
// that a database that comes up late does not restart the process.
func openQueue(ctx context.Context, address, dsn string) (*queue.Postgres, error) {
	var reason atomic.Value
	reason.Store("database not opened yet")
	if address != "" && address != "0" {
		listener, err := net.Listen("tcp", address)
		if err != nil {
			return nil, err
		}
		server := &http.Server{Handler: waiting(&reason), ReadHeaderTimeout: 10 * time.Second}
		go func() { _ = server.Serve(listener) }()
		defer func() { _ = server.Close() }()
	}
	var store *queue.Postgres
	err := retry(ctx, func(ctx context.Context) (err error) {
		store, err = queue.Open(ctx, queue.Config{DSN: dsn})
		return err
	}, retryFirst, retryMax, func(why string) { reason.Store(why) })
	return store, err
}
