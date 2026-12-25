// Package wrapperclient calls the HTTP API of the wrapper in a session pod.
package wrapperclient

import (
	"bufio"
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/szymonrychu/any-agents-session-operator/internal/events"
)

// Protocol of the API between the operator and the wrapper image; both must speak the same.
const Protocol = "4"

const (
	defaultPort    = 8080
	sessionHeader  = "X-Claude-Session-Id"
	runHeader      = "X-Aaso-Run"
	protocolHeader = "X-Aaso-Protocol"
)

// Bounds on what a pod answers: the agent shares the wrapper's uid and could take its port.
const (
	maxHeader = 64 << 10
	maxBody   = 64 << 10
	maxLine   = 1 << 20

	defaultMaxTranscript   = 256 << 20
	defaultMaxSubagents    = 256 << 20
	defaultCallTimeout     = time.Minute
	defaultTransferTimeout = 5 * time.Minute
	// defaultIdleTimeout is three heartbeats of the wrapper.
	defaultIdleTimeout = 45 * time.Second
)

// Exit codes of the wrapper. 0 is an idle end (Close) or a signal while no turn ran.
const (
	ExitClaudeDied   = 1 // also: the wrapper could not start
	ExitBootFailed   = 3 // claude never became ready
	ExitNeverStarted = 4 // no /v1/start came
	ExitInterrupted  = 5 // a signal cut a turn short
)

// ErrViolation means the pod answers as no wrapper does. Asking again is pointless: give the
// run up.
var ErrViolation = errors.New("wrapper: protocol violation")

func violation(format string, args ...any) error {
	return fmt.Errorf("%w: "+format, append([]any{ErrViolation}, args...)...)
}

// ErrWrongRun means another run than the expected one answers at the address.
var ErrWrongRun = errors.New("wrapper: another run answers")

// Target is the pod of one run. Pod addresses are reused, so every call names the run too.
type Target struct {
	IP    string
	RunID string // RunID(session uid, run)
}

// RunID names a run of a Session; the wrapper of its pod knows the same.
func RunID(sessionUID string, run int32) string {
	return sessionUID + "/" + strconv.Itoa(int(run))
}

// direct reaches pods without a proxy of the operator's environment.
var direct = &http.Client{Transport: &http.Transport{
	IdleConnTimeout: 90 * time.Second, MaxResponseHeaderBytes: maxHeader, DisableCompression: true,
}}

// ErrNoTranscript means the wrapper has none yet.
var ErrNoTranscript = errors.New("no transcript")

// ErrNoSubagents means the run has no subagent files.
var ErrNoSubagents = errors.New("no subagent files")

// Error is a refusal of the wrapper.
type Error struct {
	Status int
	Code   string
}

func (e *Error) Error() string { return fmt.Sprintf("wrapper: %d %s", e.Status, e.Code) }

// Permanent reports that the same request will be refused again.
func (e *Error) Permanent() bool {
	return e.Status >= 400 && e.Status < 500 && e.Status != http.StatusConflict
}

// State of the wrapper; State is waiting, starting, idle, busy or exiting.
type State struct {
	State           string    `json:"state"`
	ClaudeSessionID string    `json:"claude_session_id"`
	TurnID          string    `json:"turn_id"`
	LastActivity    time.Time `json:"last_activity"`
	RunID           string    `json:"run_id"`
	// LastSeq is the seq of the newest event.
	LastSeq uint64 `json:"last_seq"`
	// ReadyOnce tells that claude was ready at least once.
	ReadyOnce bool `json:"ready_once"`
	// Background counts the unfinished background tasks.
	Background int `json:"background"`
	// TranscriptBytes is the size of the transcript Transcript returns: it grows with the
	// conversation, so an unchanged one of the same session needs no download.
	TranscriptBytes int64 `json:"transcript_bytes"`
	// IdleMS is for how long nothing has run: 0 while a turn, a delivery, the boot or
	// background work does.
	IdleMS int64 `json:"idle_ms"`
	// SelfClose is set once claude asked for the end of the session.
	SelfClose *SelfClose `json:"self_close"`
}

// SelfCompaction is WRAPPER_SELF_COMPACTION: when the wrapper nudges claude to compact.
type SelfCompaction struct {
	MinTokens       int           `json:"minTokens"`
	IdleAfter       time.Duration `json:"idleAfter"`
	UrgentIdleAfter time.Duration `json:"urgentIdleAfter"`
	MaxTokens       int           `json:"maxTokens"`
	RepeatTokens    int           `json:"repeatTokens"`
}

// SelfClose is the end claude asked for.
type SelfClose struct {
	Explanation string `json:"explanation"`
}

// Message for a session; Lane is next (default) or interrupt.
type Message struct {
	ID   string `json:"id"`
	Text string `json:"text"`
	Lane string `json:"lane,omitempty"`
}

// States of a message.
const (
	MessageUnknown   = "unknown"   // never typed: send it
	MessageTyped     = "typed"     // claude has not recorded it yet, a crash loses it
	MessageConfirmed = "confirmed" // in the transcript, a resume knows it
	MessageDropped   = "dropped"   // claude gave it up
)

// Delivery of a message; Disposition is started, delivered, queued or duplicate.
type Delivery struct {
	Disposition string `json:"disposition"`
	TurnID      string `json:"turn_id"`
	Confirmed   bool   `json:"confirmed"`
	State       string `json:"state"`
}

// MessageStatus of an id.
type MessageStatus struct {
	ID     string `json:"id"`
	State  string `json:"state"`
	TurnID string `json:"turn_id"`
}

// Event is one server-sent event. The gap event has no ID.
type Event struct {
	ID   uint64
	Type string
	Data json.RawMessage
}

// Client of the wrappers. Zero limits take the defaults.
type Client struct {
	HTTP *http.Client
	Port int
	// MaxTranscript bounds a downloaded transcript (256 MiB).
	MaxTranscript int64
	// MaxSubagents bounds the downloaded subagent files (256 MiB).
	MaxSubagents int64
	// CallTimeout bounds a small call (1m), TransferTimeout a transcript either way or the
	// subagent files (5m).
	CallTimeout, TransferTimeout time.Duration
	// IdleTimeout ends an event stream that says nothing, heartbeats included (45s).
	IdleTimeout time.Duration
}

func (c *Client) do(ctx context.Context, method string, to Target, path string, body io.Reader, header http.Header) (*http.Response, error) {
	port := c.Port
	if port == 0 {
		port = defaultPort
	}
	if to.RunID == "" {
		return nil, ErrWrongRun
	}
	req, err := http.NewRequestWithContext(ctx, method, "http://"+net.JoinHostPort(to.IP, strconv.Itoa(port))+path, body)
	if err != nil {
		return nil, err
	}
	for k, v := range header {
		req.Header[k] = v
	}
	req.Header.Set(runHeader, to.RunID)
	client := c.HTTP
	if client == nil {
		client = direct
	}
	own := *client
	// A redirect would let the pod choose where the operator sends its requests.
	own.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	res, err := own.Do(req)
	if err != nil {
		return nil, err
	}
	// Before anything of the answer is used.
	if res.StatusCode == http.StatusMisdirectedRequest || res.Header.Get(runHeader) != to.RunID {
		_ = res.Body.Close()
		return nil, ErrWrongRun
	}
	if got := res.Header.Get(protocolHeader); got != Protocol {
		_ = res.Body.Close()
		return nil, violation("wrapper protocol %q, operator %q: set Agent spec.harness.image to the image of the operator's release", got, Protocol)
	}
	if res.StatusCode >= 300 {
		defer func() { _ = res.Body.Close() }()
		var refusal struct {
			Error string `json:"error"`
		}
		_ = json.NewDecoder(io.LimitReader(res.Body, 4096)).Decode(&refusal)
		return nil, &Error{Status: res.StatusCode, Code: refusal.Error}
	}
	return res, nil
}

// call sends in as JSON when set and decodes the answer into out when set.
func (c *Client) call(ctx context.Context, method string, to Target, path string, in, out any) error {
	var body io.Reader
	if in != nil {
		raw, err := json.Marshal(in)
		if err != nil {
			return err
		}
		body = bytes.NewReader(raw)
	}
	ctx, cancel := context.WithTimeout(ctx, cmp.Or(c.CallTimeout, defaultCallTimeout))
	defer cancel()
	res, err := c.do(ctx, method, to, path, body, nil)
	if err != nil {
		return err
	}
	defer func() { _ = res.Body.Close() }()
	if out == nil {
		return nil
	}
	raw, err := io.ReadAll(io.LimitReader(res.Body, maxBody+1))
	if err != nil {
		return err
	}
	if len(raw) > maxBody {
		return violation("answer to %s above %d bytes", path, maxBody)
	}
	return json.Unmarshal(raw, out)
}

// Ready reports an error while the wrapper does not serve.
func (c *Client) Ready(ctx context.Context, to Target) error {
	return c.call(ctx, http.MethodGet, to, "/readyz", nil, nil)
}

// State of the wrapper.
func (c *Client) State(ctx context.Context, to Target) (State, error) {
	var out State
	err := c.call(ctx, http.MethodGet, to, "/v1/state", nil, &out)
	return out, err
}

// PutTranscript uploads the conversation to resume, before Start.
func (c *Client) PutTranscript(ctx context.Context, to Target, claudeSessionID string, transcript io.Reader) error {
	ctx, cancel := context.WithTimeout(ctx, cmp.Or(c.TransferTimeout, defaultTransferTimeout))
	defer cancel()
	res, err := c.do(ctx, http.MethodPut, to, "/v1/transcript?claude_session_id="+url.QueryEscape(claudeSessionID), transcript, nil)
	if err != nil {
		return err
	}
	return res.Body.Close()
}

// Start boots claude once, resuming the conversation resume when set, and returns its session
// id at once. The prompt is the first message, once State says ReadyOnce.
func (c *Client) Start(ctx context.Context, to Target, resume string) (string, error) {
	var out struct {
		ClaudeSessionID string `json:"claude_session_id"`
	}
	err := c.call(ctx, http.MethodPost, to, "/v1/start", map[string]string{"resume": resume}, &out)
	return out.ClaudeSessionID, err
}

// Messages starts a turn or types into the running one, and waits for claude to confirm the
// text. A repeated id is not typed again. Not ready is a 409 not_ready.
func (c *Client) Messages(ctx context.Context, to Target, m Message) (Delivery, error) {
	var out Delivery
	err := c.call(ctx, http.MethodPost, to, "/v1/messages", m, &out)
	return out, err
}

// Message is the present state of an id.
func (c *Client) Message(ctx context.Context, to Target, id string) (MessageStatus, error) {
	var out MessageStatus
	err := c.call(ctx, http.MethodGet, to, "/v1/messages/"+url.PathEscape(id), nil, &out)
	return out, err
}

// Interrupt stops the running turn.
func (c *Client) Interrupt(ctx context.Context, to Target) error {
	return c.call(ctx, http.MethodPost, to, "/v1/interrupt", nil, nil)
}

// Close ends an idle run. A 409 busy means something runs; a repeated call succeeds.
func (c *Client) Close(ctx context.Context, to Target) error {
	return c.call(ctx, http.MethodPost, to, "/v1/close", nil, nil)
}

// Saved tells the wrapper that every event up to seq is in the archive.
func (c *Client) Saved(ctx context.Context, to Target, seq uint64) error {
	return c.call(ctx, http.MethodPost, to, "/v1/saved", map[string]uint64{"seq": seq}, nil)
}

// download is a file of the pod with its limits.
type download struct {
	io.ReadCloser
	left   int64
	cancel context.CancelFunc
}

func (d *download) Read(p []byte) (int, error) {
	if int64(len(p)) > d.left+1 {
		p = p[:d.left+1]
	}
	n, err := d.ReadCloser.Read(p)
	if int64(n) > d.left {
		return int(d.left), violation("download above its limit")
	}
	d.left -= int64(n)
	return n, err
}

func (d *download) Close() error {
	defer d.cancel()
	return d.ReadCloser.Close()
}

// Transcript returns the current transcript (JSONL) and its session id. Reading it fails past
// MaxTranscript and TransferTimeout.
func (c *Client) Transcript(ctx context.Context, to Target) (io.ReadCloser, string, error) {
	body, header, err := c.fetch(ctx, to, "/v1/transcript", cmp.Or(c.MaxTranscript, defaultMaxTranscript), ErrNoTranscript)
	return body, header.Get(sessionHeader), err
}

// Subagents returns the files of the run's subagents as a gzipped tar. Reading it fails past
// MaxSubagents and TransferTimeout.
func (c *Client) Subagents(ctx context.Context, to Target) (io.ReadCloser, error) {
	body, _, err := c.fetch(ctx, to, "/v1/subagents", cmp.Or(c.MaxSubagents, defaultMaxSubagents), ErrNoSubagents)
	return body, err
}

// fetch downloads at most limit bytes of path; none is the error of a 404.
func (c *Client) fetch(ctx context.Context, to Target, path string, limit int64, none error) (io.ReadCloser, http.Header, error) {
	ctx, cancel := context.WithTimeout(ctx, cmp.Or(c.TransferTimeout, defaultTransferTimeout))
	res, err := c.do(ctx, http.MethodGet, to, path, nil, nil)
	if err != nil {
		cancel()
		var refusal *Error
		if errors.As(err, &refusal) && refusal.Status == http.StatusNotFound {
			return nil, nil, none
		}
		return nil, nil, err
	}
	return &download{ReadCloser: res.Body, left: limit, cancel: cancel}, res.Header, nil
}

// check refuses what a wrapper never sends; after is the seq the stream is past.
func (e Event) check(after uint64) error {
	var data struct {
		Seq *uint64 `json:"seq"`
	}
	if err := json.Unmarshal(e.Data, &data); err != nil {
		return violation("event %d: data is not an event", e.ID)
	}
	switch {
	case e.ID > math.MaxInt64-1:
		return violation("seq %d is too large", e.ID)
	case data.Seq != nil && *data.Seq != e.ID:
		return violation("event %d carries another seq", e.ID)
	case e.Type != string(events.Gap) && e.ID <= after:
		return violation("seq %d after %d", e.ID, after)
	}
	return nil
}

// Events hands every event after lastEventID to handle, until the stream ends (nil) or handle
// fails. Reconnect with the ID of the last event handled. ErrViolation is final for the run.
func (c *Client) Events(ctx context.Context, to Target, lastEventID uint64, handle func(Event) error) error {
	header := http.Header{}
	if lastEventID > 0 {
		header.Set("Last-Event-ID", strconv.FormatUint(lastEventID, 10))
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	timeout := cmp.Or(c.IdleTimeout, defaultIdleTimeout)
	idle := time.AfterFunc(timeout, cancel)
	defer idle.Stop()
	res, err := c.do(ctx, http.MethodGet, to, "/v1/events", nil, header)
	if err != nil {
		return err
	}
	defer func() { _ = res.Body.Close() }()
	lines := bufio.NewScanner(res.Body)
	lines.Buffer(make([]byte, 4096), maxLine)
	var event Event
	after := lastEventID
	for lines.Scan() {
		idle.Reset(timeout)
		field, value, _ := strings.Cut(lines.Text(), ": ")
		switch field {
		case "id":
			if event.ID, err = strconv.ParseUint(value, 10, 64); err != nil {
				return violation("bad seq")
			}
		case "event":
			event.Type = value
		case "data":
			event.Data = json.RawMessage(value)
		case "":
			if event.Data != nil {
				if err := event.check(after); err != nil {
					return err
				}
				after = event.ID
				// The time the handler takes is not silence of the pod.
				idle.Stop()
				if err := handle(event); err != nil {
					return err
				}
				idle.Reset(timeout)
			}
			event = Event{}
		}
	}
	if errors.Is(lines.Err(), bufio.ErrTooLong) {
		return violation("event line above %d bytes", maxLine)
	}
	return lines.Err()
}
