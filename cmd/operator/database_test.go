package main

import (
	"context"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/szymonrychu/any-agents-session-operator/internal/queue"
)

func TestTheDatabaseIsWaitedFor(t *testing.T) {
	const dsn = "postgres://someone:hunter2@127.0.0.1:1/aaso"
	var reasons []string
	attempts := 0
	err := retry(t.Context(), func(ctx context.Context) error {
		if attempts++; attempts > 3 {
			return nil
		}
		_, err := queue.Open(ctx, queue.Config{DSN: dsn})
		return err
	}, time.Millisecond, time.Millisecond, func(r string) { reasons = append(reasons, r) })
	if err != nil || !slices.Equal(reasons, []string{"database not reachable"}) {
		t.Errorf("%v %q", err, reasons)
	}
	_, err = queue.Open(t.Context(), queue.Config{DSN: "postgres://someone:hunter2@127.0.0.1:notaport/aaso"})
	if reason, waiting := problem(err); waiting || strings.Contains(reason, "hunter2") {
		t.Errorf("%q %v", reason, waiting)
	}
}
