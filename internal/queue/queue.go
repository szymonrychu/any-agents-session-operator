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
// pool and one kind.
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
	// KindWarm is an empty Session no event took yet; it becomes KindNew when one does.
	KindWarm Kind = "warm"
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

// Trigger says what started a Session or sent a message.
type Trigger struct {
	Kind string    `json:"kind"`
	Name string    `json:"name"`
	ID   string    `json:"id"`
	From string    `json:"from"`
	At   time.Time `json:"at"`
}

// Log is how the trigger log keeps an event.
type Log struct {
	ID      uuid.UUID // zero: a random one
	Hours   int32     // 0 keeps none
	Headers map[string]string
	Body    []byte
}

// Event is one thing for a pool.
type Event struct {
	Pool     PoolRef
	DedupID  string // taken once per pool; empty: never a duplicate
	Key      string // empty: always a new session
	Prompt   string // of a new session
	Followup string // for the living session of Key; empty: Prompt
	// Why a prompt cannot be used; empty: it can. Only the one that is needed fails the event.
	PromptReason, FollowupReason string
	Priority                     int
	Labels                       map[string]string
	Trigger                      Trigger
	Log                          Log
	// Slots above 0 is the size of the pool: a new session is then stored only if the waiting
	// and the running ones leave one free, else the outcome is missed.
	Slots int
	// PoolGeneration is that of the pool the event was taken for; 0 takes no warm Session.
	PoolGeneration int64
}

type Outcome string

const (
	OutcomeStarted  Outcome = "started"
	OutcomeSent     Outcome = "sent"
	OutcomeFiltered Outcome = "filtered"
	OutcomeMissed   Outcome = "missed"
	OutcomeFailed   Outcome = "failed"
)

type Stored struct {
	Outcome   Outcome
	Duplicate bool
	Session   SessionRef // set also before the object exists
	Item      Item       // of a new session
	Message   Message    // of a living one
	Log       uuid.UUID  // zero if no entry is kept
}

// Session is the row of a Session object.
type Session struct {
	Ref            SessionRef
	UID, Pool, Key string
	Trigger        *Trigger
	Unread         int
	Ended          bool
	Reason         string // of the end: idle, self_closed, stopped, removed, failed or that of Drop
	Message        string // the explanation of a self_closed one
}

// The ends the operator agrees with the pod.
const (
	ReasonIdle       = "idle"
	ReasonSelfClosed = "self_closed"
)

type TriggerEntry struct {
	ID                                   uuid.UUID
	Trigger                              Trigger
	Namespace, Pool, Session, SessionUID string
	Outcome                              Outcome
	Reason                               string
	Run                                  int32
	EraseAt                              time.Time
	Headers                              map[string]string // GetTrigger only
	Body                                 []byte            // GetTrigger only
}

// TriggerCursor names an entry in the order of the list.
type TriggerCursor struct {
	At time.Time
	ID uuid.UUID
}

// TriggerFilter: zero fields do not filter.
type TriggerFilter struct {
	Namespaces                              []string  // the served ones
	Pools                                   []PoolRef // those of a pool token; nil: all
	Namespace, Kind, Name, Pool, SessionUID string
	Run                                     int32
	Outcome                                 Outcome
	Since, Until                            time.Time // Since <= at < Until
	After                                   TriggerCursor
	Limit                                   int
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
// the pool. Items without a pool are not capped. No new item of a pool in Held
// is claimed; its resumes are.
type Limits struct {
	Pools   map[PoolRef]int
	Default int
	Held    map[PoolRef]bool
}

// WarmPool is what one pool wants of empty Sessions.
type WarmPool struct {
	Pool       PoolRef
	Generation int64
	// Want is warmSessions; Slots is what Limits.Pools has, 0 for a refused pool.
	Want, Slots int
	Held        bool // as in Limits.Held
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
	Trigger   *Trigger
	Attempts  int   // deliveries claude dropped
	SentRun   int32 // the run it was last sent to, 0 if it did not arrive
}

// WireID is the message id the wrapper gets; it changes after a drop, as the wrapper takes an
// id once.
func (m Message) WireID() string {
	if m.Attempts == 0 {
		return m.ID.String()
	}
	return m.ID.String() + "." + strconv.Itoa(m.Attempts)
}

// TokenFilter: empty Namespaces, Agent and Model do not filter.
type TokenFilter struct {
	Since, Until time.Time // days, both included
	Namespaces   []string
	Agent, Model string // Agent is "namespace/name"
}

// TokenDay is what an agent used of a model on one UTC day.
type TokenDay struct {
	Day                                     time.Time
	Agent, Model                            string
	Input, Output, CacheRead, CacheCreation float64
}

type Queue interface {
	// Store takes an event for a pool.
	Store(ctx context.Context, e Event) (Stored, error)
	// EnqueueSession queues a Session object once and makes or completes its row.
	EnqueueSession(ctx context.Context, s SessionRef, uid string, p PoolRef, priority int, t Trigger, l Log) (Item, error)
	// Session returns the living one of the name, else the last that ended, else ErrNotFound.
	Session(ctx context.Context, s SessionRef) (Session, error)
	// End marks it ended for good. Repeated it does nothing; the first reason stays.
	End(ctx context.Context, s SessionRef, uid, reason string) error
	// EndIdle marks it ended with ReasonIdle or ReasonSelfClosed unless a message waits, and
	// reports whether it is ended now.
	EndIdle(ctx context.Context, s SessionRef, uid, reason, message string) (bool, error)
	// Revive takes the mark of EndIdle back, and no other.
	Revive(ctx context.Context, s SessionRef, uid string) error
	// LogTrigger writes an entry for an event that started nothing. An id that is there stays
	// as it is.
	LogTrigger(ctx context.Context, e TriggerEntry, l Log) error
	// ListTriggers returns the entries that still have time, the newest first, without headers
	// and body.
	ListTriggers(ctx context.Context, f TriggerFilter) ([]TriggerEntry, error)
	GetTrigger(ctx context.Context, id uuid.UUID) (TriggerEntry, error)
	// EraseTriggers removes those whose time is over, and such chat messages.
	EraseTriggers(ctx context.Context) error
	// SendChat stores a chat message with its deliveries, ErrNotFound if its single receiver
	// ended.
	SendChat(ctx context.Context, s ChatSend) ([]SessionRef, error)
	// ListChat returns the messages that still have time, the newest first.
	ListChat(ctx context.Context, f ChatFilter) (messages []ChatMessage, more bool, err error)
	GetChat(ctx context.Context, namespace, chat string, id uuid.UUID) (ChatMessage, error)
	// Living returns the Sessions of the namespace that did not end, waiting ones too.
	Living(ctx context.Context, namespace string) ([]Living, error)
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
	// AddMessage stores for the living Session, else ErrNotFound; an id taken before is a
	// duplicate also after the end.
	AddMessage(ctx context.Context, s SessionRef, dedupID, text string, lane Lane, t Trigger, l Log) (Stored, error)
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
	// RunContext is how full the agents of the run are, else of the run of the session before it
	// that said so; nil if none did.
	RunContext(ctx context.Context, uid string, run int32) (*metrics.Context, error)
	// LiveContexts are those of the runs that did not end or ended a moment ago, one per session.
	LiveContexts(ctx context.Context) ([]metrics.RunContext, error)
	CountEvents(ctx context.Context, run metrics.Run, upTo int64, s metrics.RunState, samples []metrics.Sample) error
	EndRun(ctx context.Context, run metrics.Run, reason string) error
	Totals(ctx context.Context) ([]metrics.Sample, error)
	Gauges(ctx context.Context) (metrics.Gauges, error)
	// Usage is what the monitored logins have used.
	Usage(ctx context.Context) (metrics.Usage, error)
	// TokenDays returns the tokens per day, agent and model, the oldest day first.
	TokenDays(ctx context.Context, f TokenFilter) ([]TokenDay, error)
	// The finished runs; Forget leaves them.
	ListRuns(ctx context.Context, f RunFilter) ([]Run, error)
	GetRun(ctx context.Context, uid string, run int32) (Run, error)
	EraseRun(ctx context.Context, uid string, run int32) error
	// Wait signals when something may have become claimable and closes when ctx ends.
	// Signals can be lost or spurious, so callers still poll slowly.
	Wait(ctx context.Context) <-chan struct{}
}
