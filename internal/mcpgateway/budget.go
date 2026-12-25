package mcpgateway

import (
	"bytes"
	"context"
	"errors"
	"io"
	"sync"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"golang.org/x/sync/semaphore"
)

// The memory of the messages in the works is held to three pools. Each share is reserved whole,
// and a holder of one pool waits only for a later one, so no order of arrivals gets stuck: a
// holder of decode waits for nothing, so decode frees up, so answers do, so requests do.
const (
	// requestPool: request bodies, from before they are read until the server's answer headers.
	requestPool = 64 << 20
	// answerPool: answers of servers from before they are read until they are passed on.
	answerPool = 96 << 20
	// decodePool: decoding and encoding one message, two of the most expensive at once.
	decodePool = 192 << 20

	// budgetWait is how long a request that is not sent yet waits for its share.
	budgetWait = 5 * time.Second
	// finishTimeout bounds a JSON answer, or an event that has begun.
	finishTimeout = time.Minute

	// sessionCalls and sessionRequests bound what one Session has in flight.
	sessionCalls    = 128
	sessionRequests = requestPool / 2

	// smallEvent is the size up to which an event holds no share.
	smallEvent = 64 << 10
	// maxEvent bounds all the lines of one event.
	maxEvent = maxAnswer + smallEvent

	// maxItems bounds the members and elements of one message: each costs far more than its
	// bytes once decoded, up to about itemCost.
	maxItems = 300_000
	itemCost = 200
	minShare = 4 << 10
)

var (
	errBusy    = errors.New("the gateway is busy")
	errTooMany = errors.New("the message has too many values")
	errSlow    = errors.New("the answer of the MCP server took too long")
)

type pool struct {
	sem        *semaphore.Weighted
	size       int64
	held, high atomic.Int64
}

func newPool(size int64) *pool { return &pool{sem: semaphore.NewWeighted(size), size: size} }

// take reserves bytes and returns what gives them back. It waits as long as ctx lives, and no
// longer than wait when that is set.
func (p *pool) take(ctx context.Context, wait time.Duration, bytes int) (func(), error) {
	n := min(max(int64(bytes), minShare), p.size)
	if !p.sem.TryAcquire(n) {
		if wait > 0 {
			var cancel context.CancelFunc
			ctx, cancel = context.WithTimeout(ctx, wait)
			defer cancel()
		}
		if p.sem.Acquire(ctx, n) != nil {
			return func() {}, errBusy
		}
	}
	for held := p.held.Add(n); ; {
		high := p.high.Load()
		if held <= high || p.high.CompareAndSwap(high, held) {
			break
		}
	}
	return sync.OnceFunc(func() {
		p.held.Add(-n)
		p.sem.Release(n)
	}), nil
}

var poolUsedDesc = prometheus.NewDesc("aaso_mcp_gateway_pool_used_ratio",
	"Used share of a memory pool of the gateway.", []string{"pool"}, nil)

// poolUsed reads the pools, by name, at each scrape.
type poolUsed map[string]*pool

func (poolUsed) Describe(ch chan<- *prometheus.Desc) { ch <- poolUsedDesc }

func (u poolUsed) Collect(ch chan<- prometheus.Metric) {
	for name, p := range u {
		ch <- prometheus.MustNewConstMetric(poolUsedDesc, prometheus.GaugeValue, float64(p.held.Load())/float64(p.size), name)
	}
}

// sessions counts what each Session has in flight.
type sessions struct {
	mu    sync.Mutex
	calls map[string]int
	bytes map[string]int
}

func (s *sessions) add(counts *map[string]int, session string, n, limit int) (func(), bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if *counts == nil {
		*counts = map[string]int{}
	}
	if (*counts)[session]+n > limit {
		return func() {}, false
	}
	(*counts)[session] += n
	return sync.OnceFunc(func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		if (*counts)[session] -= n; (*counts)[session] == 0 {
			delete(*counts, session)
		}
	}), true
}

// readSized reads r into a buffer made for size bytes, so it never grows past them.
func readSized(r io.Reader, size int) ([]byte, error) {
	b := bytes.NewBuffer(make([]byte, 0, size+bytes.MinRead))
	_, err := b.ReadFrom(r)
	return b.Bytes(), err
}

// decodeCost is what decoding and encoding data takes. A message with more items than decode
// accepts is not decoded.
func decodeCost(data []byte) int {
	items := countItems(data)
	if items > maxItems {
		return 0
	}
	return 4*len(data) + itemCost*items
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
