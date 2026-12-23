package mcpgateway

import (
	"context"
	"errors"
	"io"
	"time"

	"golang.org/x/sync/semaphore"
)

const (
	// memoryBudget bounds what one copy reads, decodes and encodes at the same time, well
	// inside the memory limit of the chart.
	memoryBudget = 384 << 20
	// budgetWait is how long a message waits for its share.
	budgetWait = 5 * time.Second
	// maxItems bounds the members and elements of one message: each costs far more than its
	// bytes once decoded, up to about itemCost.
	maxItems = 300_000
	itemCost = 200
)

var (
	errBusy    = errors.New("the gateway is busy")
	errTooMany = errors.New("the message has too many values")
)

// share is the part of the budget one message holds.
type share struct {
	of   *semaphore.Weighted
	wait time.Duration
	held int64
}

func (s *share) take(ctx context.Context, bytes int) error {
	n := int64(bytes)
	if !s.of.TryAcquire(n) {
		ctx, cancel := context.WithTimeout(ctx, s.wait)
		defer cancel()
		if s.of.Acquire(ctx, n) != nil {
			return errBusy
		}
	}
	s.held += n
	return nil
}

func (s *share) release() {
	s.of.Release(s.held)
	s.held = 0
}

type budgetReader struct {
	ctx context.Context
	s   *share
	r   io.Reader
}

func (b budgetReader) Read(p []byte) (int, error) {
	n, err := b.r.Read(p)
	// The buffer holds the bytes twice while it grows.
	if e := b.s.take(b.ctx, 2*n); e != nil {
		return 0, e
	}
	return n, err
}

// read reads r to its end, taking the bytes from the share as they arrive.
func (s *share) read(ctx context.Context, r io.Reader) ([]byte, error) {
	return io.ReadAll(budgetReader{ctx: ctx, s: s, r: r})
}

// decoding takes what decoding and encoding data costs beyond reading it. A message with more
// items than decode accepts costs nothing.
func (s *share) decoding(ctx context.Context, data []byte) error {
	items := countItems(data)
	if items > maxItems {
		return nil
	}
	return s.take(ctx, 2*len(data)+itemCost*items)
}

// countItems counts the openings and commas outside strings: about the number of values.
func countItems(data []byte) int {
	n, quoted := 0, false
	for i := 0; i < len(data); i++ {
		switch c := data[i]; {
		case quoted && c == '\\':
			i++
		case c == '"':
			quoted = !quoted
		case !quoted && (c == '{' || c == '[' || c == ','):
			n++
		}
	}
	return n
}
