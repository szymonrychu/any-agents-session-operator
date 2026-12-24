// Package queue keeps the session queue and the session message box in PostgreSQL.
//
// Order of queued items, defined here and nowhere else:
//
//	resumes before new work, then higher sort priority, then lower rank.
//
// Sort priority starts as the item's Priority and rank as its arrival order.
// MoveBefore(x, y) gives x the sort priority of y and a rank right before it,
// so x is ahead of y and of everything behind y; later arrivals with a higher
// priority than y's still go ahead of both. MoveFirst(x) and Release(x, false)
// give x the top sort priority, so no later arrival passes it: only another
// move, a release or (for new work) a resume goes ahead. Moves stay within one
// pool and one kind. The order is global, so under Limits.Overall a moved item
// also wins the next free slot over other pools.
package queue

import (
	"context"
	"errors"
	"strconv"
	"time"

	"github.com/google/uuid"

	"github.com/szymonrychu/any-agents-session-operator/internal/metrics"
)

var (
	ErrNotFound  = errors.New("queue: not found")
	ErrNotQueued = errors.New("queue: item is not queued")
	ErrTooLarge  = errors.New("queue: text is larger than 256 KiB")
	ErrBadMove   = errors.New("queue: items differ in pool or kind")
)

type SessionRef struct{ Namespace, Name string }

type PoolRef struct{ Namespace, Name string }

type Kind string

const (
	KindNew    Kind = "new"
	KindResume Kind = "resume"
)

type State string

const (
	StateQueued  State = "queued"
	StateClaimed State = "claimed"
	StateDone    State = "done"
	StateRemoved State = "removed"
)

type Lane string

const (
	LaneRegular   Lane = "next"
	LaneInterrupt Lane = "interrupt"
)

type MessageState string

const (
	MessagePending   MessageState = "pending"
	MessageDelivered MessageState = "delivered"
	// MessageUnconfirmed is a slash command that may or may not have run; it is not repeated.
	MessageUnconfirmed MessageState = "unconfirmed"
)

type Event struct {
	Pool     PoolRef
	DedupID  string // empty: never a duplicate
	Prompt   string
	Priority int
	Labels   map[string]string
}

type Item struct {
	ID        uuid.UUID
	Kind      Kind
	Pool      PoolRef // zero for a session without a pool
	Session   SessionRef
	Prompt    string
	Labels    map[string]string
	Priority  int
	State     State
	Position  int // 1-based within the pool, 0 unless queued
	DedupID   string
	CreatedAt time.Time
	ClaimedAt time.Time // zero unless claimed at least once
	Run       int32     // the Session run holding a claimed item, 0 until it starts
	Reason    string    // why the operator removed it
}

// Limits caps claimed items. A pool missing from Pools uses Default; zero stops
// the pool. Items without a pool are bound only by Overall, and Overall zero
// means no overall limit.
type Limits struct {
	Pools   map[PoolRef]int
	Default int
	Overall int
}

type Message struct {
	ID        uuid.UUID
	DedupID   string
	Text      string
	Lane      Lane
	State     MessageState
	TurnID    string
	CreatedAt time.Time
	Reason    string // why the wrapper refused it; it counts as delivered then
	Attempts  int    // deliveries claude dropped
	SentRun   int32  // the run it was last sent to, 0 if it did not arrive
}

// WireID is the message id the wrapper gets; it changes after a drop, as the wrapper takes an
// id once.
func (m Message) WireID() string {
	if m.Attempts == 0 {
		return m.ID.String()
	}
	return m.ID.String() + "." + strconv.Itoa(m.Attempts)
}

type Queue interface {
	// Enqueue returns false and the first item for a DedupID already seen in the pool.
	Enqueue(ctx context.Context, e Event) (Item, bool, error)
	EnqueueSession(ctx context.Context, s SessionRef, p PoolRef, priority int) (Item, error)
	// Finished is to be read before deciding that a resume is due, and handed to EnqueueResume.
	Finished(ctx context.Context, s SessionRef) (int, error)
	// EnqueueResume returns the open resume of the session, or queues one. It queues none, and
	// returns a zero Item, if an item of the session ended since Finished answered finished.
	EnqueueResume(ctx context.Context, s SessionRef, p PoolRef, finished int) (Item, error)
	// Claim returns nil when nothing can start.
	Claim(ctx context.Context, l Limits) (*Item, error)
	Assigned(ctx context.Context, s SessionRef) (*Item, error)
	Release(ctx context.Context, itemID uuid.UUID, done bool) error
	// List returns the queued items in order, then the claimed ones.
	List(ctx context.Context, p PoolRef) ([]Item, error)
	Get(ctx context.Context, itemID uuid.UUID) (Item, error)
	MoveBefore(ctx context.Context, itemID, before uuid.UUID) error
	MoveFirst(ctx context.Context, itemID uuid.UUID) error
	Remove(ctx context.Context, itemID uuid.UUID) error
	Counts(ctx context.Context, p PoolRef) (queued, running int, err error)
	AddMessage(ctx context.Context, s SessionRef, dedupID, text string, lane Lane) (Message, bool, error)
	// AddFirst is AddMessage ahead of every message of the session.
	AddFirst(ctx context.Context, s SessionRef, dedupID, text string) error
	// Pending returns undelivered messages in arrival order, both lanes.
	Pending(ctx context.Context, s SessionRef) ([]Message, error)
	// Messages returns every message of a session, delivered ones too, in arrival order.
	Messages(ctx context.Context, s SessionRef) ([]Message, error)
	MarkDelivered(ctx context.Context, messageID uuid.UUID, turnID string) error
	Unread(ctx context.Context, s SessionRef) (int, error)
	Forget(ctx context.Context, s SessionRef) error
	// The counters of the business metrics; Forget leaves them.
	RunState(ctx context.Context, uid string, run int32) (metrics.RunState, int64, error)
	CountEvents(ctx context.Context, run metrics.Run, upTo int64, s metrics.RunState, samples []metrics.Sample) error
	EndRun(ctx context.Context, run metrics.Run, reason string) error
	Totals(ctx context.Context) ([]metrics.Sample, error)
	Gauges(ctx context.Context) (metrics.Gauges, error)
	// The finished runs; Forget leaves them.
	ListRuns(ctx context.Context, f RunFilter) ([]Run, error)
	GetRun(ctx context.Context, uid string, run int32) (Run, error)
	EraseRun(ctx context.Context, uid string, run int32) error
	// Wait signals when something may have become claimable and closes when ctx ends.
	// Signals can be lost or spurious, so callers still poll slowly.
	Wait(ctx context.Context) <-chan struct{}
}
