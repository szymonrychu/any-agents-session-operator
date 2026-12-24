// Package archive keeps session transcripts and event logs in S3.
//
// Objects, under <prefix>/<namespace>/<name>/<uid>/:
//
//	transcript.jsonl                        latest transcript; metadata holds the Claude session id and run
//	events/<run>-<first seq>-<last seq>.jsonl  one immutable chunk per append, numbers zero padded
//	subagents/<run>.tar.gz                  files of the subagents of a run, packed by its wrapper
package archive

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"iter"
	"math"

	names "github.com/szymonrychu/any-agents-session-operator/internal/events"
)

var ErrNotFound = errors.New("archive: not found")

type SessionKey struct{ Namespace, Name, UID string }

type Event struct {
	Run  int
	Seq  int64 // 1 or more; OperatorSeq for what the operator says of a run
	Data json.RawMessage
}

// MaxChunkEvents is how many events one append takes, so a chunk that holds an event begins at
// most that far before it.
const MaxChunkEvents = 200

// RunCompleteSeq is the seq of the marker that closes the events of a run. The controller
// appends RunComplete after the last save of every run, one that saved nothing too; a stream
// does not move on to the next run without it.
const RunCompleteSeq = math.MaxInt64

// OperatorSeq is the seq of an event of the operator: ahead of everything the pod of the run
// says, and no seq of a wrapper.
const OperatorSeq = 0

// RunComplete is that marker; appending it again changes nothing.
func RunComplete() Event {
	return Event{Seq: RunCompleteSeq, Data: json.RawMessage(`{"type":"` + names.RunComplete + `"}`)}
}

// Cursor is the last event already seen; the zero value means from the start.
type Cursor struct {
	Run int
	Seq int64
}

type Archive interface {
	// PutTranscript replaces the transcript; the last completed write wins.
	PutTranscript(ctx context.Context, k SessionKey, run int, claudeSessionID string, r io.ReaderAt, size int64) error
	// Transcript returns the latest transcript and its Claude session id.
	Transcript(ctx context.Context, k SessionKey) (io.ReadCloser, string, error)
	// AppendEvents stores a chunk of at most MaxChunkEvents with consecutive Seq. The run argument applies, not Event.Run.
	AppendEvents(ctx context.Context, k SessionKey, run int, events []Event) error
	// Events yields the events after the cursor by run and seq.
	Events(ctx context.Context, k SessionKey, after Cursor) iter.Seq2[Event, error]
	// RunEvents yields the events of one run after seq after, -1 for all of them, and lists only
	// as far as it is read.
	RunEvents(ctx context.Context, k SessionKey, run int, after int64) iter.Seq2[Event, error]
	// Delete erases everything of a Session but the events of the runs in keep.
	Delete(ctx context.Context, k SessionKey, keep ...int) error
	// DeleteRun erases the events of one run.
	DeleteRun(ctx context.Context, k SessionKey, run int) error
}
