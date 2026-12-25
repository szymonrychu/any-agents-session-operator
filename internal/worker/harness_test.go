package worker_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"iter"
	"log"
	"maps"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-logr/logr"
	"github.com/jackc/pgx/v5"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/config"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	"github.com/szymonrychu/any-agents-session-operator/api/v1alpha1"
	"github.com/szymonrychu/any-agents-session-operator/internal/archive"
	"github.com/szymonrychu/any-agents-session-operator/internal/queue"
	"github.com/szymonrychu/any-agents-session-operator/internal/render"
	"github.com/szymonrychu/any-agents-session-operator/internal/worker"
	"github.com/szymonrychu/any-agents-session-operator/internal/wrapperclient"
)

var (
	cfg     *rest.Config
	k8s     client.Client
	dsn     string
	scheme  = runtime.NewScheme()
	schemas atomic.Int64
)

func TestMain(m *testing.M) {
	os.Exit(run(m))
}

func run(m *testing.M) int {
	ctrl.SetLogger(logr.Discard())
	if os.Getenv("KUBEBUILDER_ASSETS") == "" {
		log.Print("FAIL: KUBEBUILDER_ASSETS is not set: use mise run test")
		return 1
	}
	stop, err := startPostgres()
	if err != nil {
		log.Printf("FAIL: the worker tests need PostgreSQL in Docker: %v", err)
		return 1
	}
	defer stop()
	_ = clientgoscheme.AddToScheme(scheme)
	_ = v1alpha1.AddToScheme(scheme)
	env := &envtest.Environment{CRDDirectoryPaths: []string{"../../config/crd", "../controller/testdata"}, ErrorIfCRDPathMissing: true}
	if cfg, err = env.Start(); err != nil {
		log.Print(err)
		return 1
	}
	defer func() { _ = env.Stop() }()
	cfg.QPS, cfg.Burst = 500, 1000
	if k8s, err = client.New(cfg, client.Options{Scheme: scheme}); err != nil {
		log.Print(err)
		return 1
	}
	return m.Run()
}

func startPostgres() (func(), error) {
	out, err := exec.Command("docker", "run", "-d", "--rm", "--tmpfs", "/var/lib/postgresql/data", "-p", "127.0.0.1::5432",
		"-e", "POSTGRES_HOST_AUTH_METHOD=trust", "--entrypoint", "timeout",
		"postgres:17-alpine", "600", "docker-entrypoint.sh", "postgres", "-c", "max_connections=300").Output()
	if err != nil {
		return nil, err
	}
	id := strings.TrimSpace(string(out))
	stop := func() { _ = exec.Command("docker", "rm", "-f", "-v", id).Run() }
	port, err := exec.Command("docker", "port", id, "5432/tcp").Output()
	if err != nil {
		stop()
		return nil, err
	}
	addr, _, _ := strings.Cut(strings.TrimSpace(string(port)), "\n")
	dsn = "postgres://postgres@" + addr + "/postgres?sslmode=disable"
	for deadline := time.Now().Add(time.Minute); ; time.Sleep(200 * time.Millisecond) {
		c, err := pgx.Connect(context.Background(), dsn)
		if err == nil {
			_ = c.Close(context.Background())
			return stop, nil
		}
		if time.Now().After(deadline) {
			stop()
			return nil, err
		}
	}
}

// memory is an Archive that refuses a repeated or reordered seq.
type memory struct {
	mu          sync.Mutex
	transcripts map[archive.SessionKey][2]string
	events      map[archive.SessionKey][]archive.Event
	broken      []string
	// failPuts refuses that many transcripts.
	failPuts int
	// slow delays every append of events.
	slow time.Duration
	// down refuses the events of the session of this name; most is the largest refused append.
	down string
	most int
	// past is added to the size of every run.
	past      int64
	subagents map[string]string // by session name
	// erased are the transcripts Delete removed, kept for the tests that look after the end.
	erased map[archive.SessionKey][2]string
}

func newMemory() *memory {
	return &memory{transcripts: map[archive.SessionKey][2]string{}, events: map[archive.SessionKey][]archive.Event{}, subagents: map[string]string{}, erased: map[archive.SessionKey][2]string{}}
}

func (a *memory) PutTranscript(_ context.Context, k archive.SessionKey, _ int, id string, r io.ReaderAt, size int64) error {
	raw, err := io.ReadAll(io.NewSectionReader(r, 0, size))
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.failPuts > 0 {
		a.failPuts--
		return errors.New("s3 is down")
	}
	a.transcripts[k] = [2]string{id, string(raw)}
	return err
}

func (a *memory) Transcript(_ context.Context, k archive.SessionKey) (io.ReadCloser, string, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	t, ok := a.transcripts[k]
	if !ok {
		return nil, "", archive.ErrNotFound
	}
	return io.NopCloser(strings.NewReader(t[1])), t[0], nil
}

func (a *memory) AppendEvents(_ context.Context, k archive.SessionKey, run int, events []archive.Event) error {
	a.mu.Lock()
	slow := a.slow
	a.mu.Unlock()
	time.Sleep(slow)
	a.mu.Lock()
	defer a.mu.Unlock()
	if k.Name == a.down {
		size := 0
		for _, e := range events {
			size += len(e.Data)
		}
		a.most = max(a.most, size)
		return errors.New("s3 is down")
	}
	if len(events) > archive.MaxChunkEvents || events[len(events)-1].Seq-events[0].Seq != int64(len(events)-1) {
		a.broken = append(a.broken, fmt.Sprintf("%s: append of %d events from seq %d", k.Name, len(events), events[0].Seq))
	}
	for _, e := range events {
		e.Run = run
		if (e.Seq == archive.RunCompleteSeq || e.Seq == archive.OperatorSeq) && slices.ContainsFunc(a.events[k], func(have archive.Event) bool {
			return have.Run == run && have.Seq == e.Seq
		}) {
			continue
		}
		if have := a.events[k]; len(have) > 0 {
			if last := have[len(have)-1]; last.Run > run || last.Run == run && last.Seq >= e.Seq {
				a.broken = append(a.broken, fmt.Sprintf("%s run %d seq %d after %d/%d", k.Name, run, e.Seq, last.Run, last.Seq))
			}
		}
		a.events[k] = append(a.events[k], e)
	}
	return nil
}

func (a *memory) Events(_ context.Context, k archive.SessionKey, after archive.Cursor) iter.Seq2[archive.Event, error] {
	a.mu.Lock()
	have := slices.Clone(a.events[k])
	a.mu.Unlock()
	return func(yield func(archive.Event, error) bool) {
		for _, e := range have {
			if (e.Run > after.Run || e.Run == after.Run && e.Seq > after.Seq) && !yield(e, nil) {
				return
			}
		}
	}
}

func (a *memory) RunEvents(ctx context.Context, k archive.SessionKey, run int, after int64) iter.Seq2[archive.Event, error] {
	return func(yield func(archive.Event, error) bool) {
		for e, err := range a.Events(ctx, k, archive.Cursor{Run: run, Seq: after}) {
			if e.Run != run || !yield(e, err) {
				return
			}
		}
	}
}

func (a *memory) LastSeq(_ context.Context, k archive.SessionKey, run int) (seq, size int64, err error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	size = a.past
	for _, e := range a.events[k] {
		if e.Run == run && e.Seq != archive.RunCompleteSeq {
			seq, size = max(seq, e.Seq), size+int64(len(e.Data))
		}
	}
	return seq, size, nil
}

func (a *memory) PutSubagents(_ context.Context, k archive.SessionKey, _ int, r io.Reader) error {
	raw, err := io.ReadAll(r)
	if err != nil {
		return err
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	a.subagents[k.Name] = string(raw)
	return nil
}

func (a *memory) Delete(_ context.Context, k archive.SessionKey, keep ...int) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if t, ok := a.transcripts[k]; ok {
		a.erased[k] = t
	}
	delete(a.transcripts, k)
	delete(a.subagents, k.Name)
	a.events[k] = slices.DeleteFunc(slices.Clone(a.events[k]), func(e archive.Event) bool { return !slices.Contains(keep, e.Run) })
	if len(a.events[k]) == 0 {
		delete(a.events, k)
	}
	return nil
}

func (a *memory) DeleteRun(_ context.Context, k archive.SessionKey, run int) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.events[k] = slices.DeleteFunc(slices.Clone(a.events[k]), func(e archive.Event) bool { return e.Run == run })
	if len(a.events[k]) == 0 {
		delete(a.events, k)
	}
	return nil
}

// holds fails the test unless the archive has the event seq of the run and the transcript.
func (a *memory) holds(t *testing.T, name, runID string, seq uint64, transcript string) {
	a.mu.Lock()
	defer a.mu.Unlock()
	uid, run, _ := strings.Cut(runID, "/")
	for k, events := range a.events {
		if k.Name == name && k.UID == uid && slices.ContainsFunc(events, func(e archive.Event) bool {
			return strconv.Itoa(e.Run) == run && e.Seq == int64(seq)
		}) && a.transcripts[k][1] == transcript {
			return
		}
	}
	t.Errorf("%s: told that run %s is saved before the archive had it", name, run)
}

// completed are the runs of a session whose end is marked.
func (a *memory) completed(name string) (runs []int) {
	a.mu.Lock()
	defer a.mu.Unlock()
	for k, events := range a.events {
		for _, e := range events {
			if k.Name == name && e.Seq == archive.RunCompleteSeq {
				runs = append(runs, e.Run)
			}
		}
	}
	return runs
}

// log of a session: the types of its archived events and its transcript.
func (a *memory) saved(name string) (types []string, transcript string, keys int) {
	a.mu.Lock()
	defer a.mu.Unlock()
	for k, events := range a.events {
		if k.Name != name {
			continue
		}
		keys++
		for _, e := range events {
			var d struct{ Type string }
			_ = json.Unmarshal(e.Data, &d)
			types = append(types, d.Type)
		}
	}
	all := maps.Clone(a.erased)
	maps.Copy(all, a.transcripts)
	for k, t := range all {
		if k.Name != name {
			continue
		}
		for line := range strings.Lines(t[1]) {
			var r struct{ Message struct{ Content string } }
			_ = json.Unmarshal([]byte(line), &r)
			text, _, _ := strings.Cut(r.Message.Content, "\n\n<!--")
			transcript += text + "\n"
		}
	}
	return types, transcript, keys
}

const (
	turnTime  = 100 * time.Millisecond
	exitGrace = 300 * time.Millisecond
	// savedWait is how long an ended pod waits for POST /v1/saved.
	savedWait = 5 * time.Second
)

type sse struct {
	id         int
	kind, data string
}

// record is a transcript line of claude for a delivered message.
func record(id, text string) string {
	line, _ := json.Marshal(map[string]any{"type": "user",
		"message": map[string]any{"role": "user", "content": text + "\n\n<!-- aaso message: " + id + " -->"}})
	return string(line) + "\n"
}

// pod is a fake wrapper.
type pod struct {
	c       *cluster
	session string
	run     string

	mu      sync.Mutex
	events  []sse
	changed chan struct{}
	state   string
	busy    int
	seen    map[string]bool
	// slow are the messages claude has not written down yet.
	slow, dropped map[string]string
	// texts are the messages claude got, streamed the events a follower has taken.
	texts []string
	// wish is the explanation of a self_close.
	wish         string
	streamed     int
	transcript   string
	claude       string
	last         time.Time
	exited       bool
	exitOnNextIn bool
	// loseNext takes the next message, then dies without answering.
	loseNext bool
	// crashed ends the Job as failed, with what the turn in progress did lost.
	crashed bool
	// failGets refuses that many reads of the transcript.
	failGets int
	// bootFails ends the pod before claude is ready.
	bootFails bool
	// stuck keeps an exiting pod from saying that it ended.
	stuck bool
	// subagents is what the pod packs; hangs never ends that download. savedWith is what the
	// archive had of it when the operator said it has everything.
	subagents, savedWith string
	hangs                bool
	// refuse answers that many POST /v1/close with 409; noClose fails every one; closed is
	// called once a close is taken.
	refuse  int
	noClose bool
	closed  func()
	// deaf fails every POST /v1/saved.
	deaf bool
	// ended is the seq of the run.ended event, savedSeq what the operator said it has.
	ended, savedSeq uint64
	saved           chan struct{}
	// wrote counts the bytes of the event stream that left the pod.
	wrote atomic.Int64
}

func (p *pod) stateOf(id string) string {
	switch {
	case p.dropped[id] != "":
		return "dropped"
	case p.slow[id] != "":
		return "typed"
	case p.seen[id]:
		return "confirmed"
	}
	return "unknown"
}

// interrupt ends the turns, dropping what claude had not recorded.
func (p *pod) interrupt(turnID string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for id := range p.slow {
		p.dropped[id] = turnID
		delete(p.slow, id)
	}
	p.busy = 0
	p.publishLocked("turn.interrupted", map[string]any{"turn_id": turnID})
}

// write has claude record a message it was slow with.
func (p *pod) write() {
	p.mu.Lock()
	defer p.mu.Unlock()
	for id, text := range p.slow {
		p.transcript += record(id, text)
		delete(p.slow, id)
	}
}

// lastText is the newest text claude got.
func (p *pod) lastText() string {
	p.mu.Lock()
	defer p.mu.Unlock()
	if len(p.texts) == 0 {
		return "nothing yet"
	}
	return p.texts[len(p.texts)-1]
}

// heard reports that every event so far went to the follower.
func (p *pod) heard() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.streamed == len(p.events)
}

func (p *pod) takeLose() bool {
	p.c.mu.Lock()
	defer p.c.mu.Unlock()
	lose := p.c.lose
	p.c.lose = false
	return lose
}

func (p *pod) crash() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.state, p.crashed, p.exited = "exiting", true, true
	close(p.changed)
	p.changed = make(chan struct{})
}

func (p *pod) publishLocked(kind string, fields map[string]any) {
	if fields == nil {
		fields = map[string]any{}
	}
	id := len(p.events) + 1
	fields["type"], fields["seq"] = kind, id
	data, _ := json.Marshal(fields)
	p.events = append(p.events, sse{id, kind, string(data)})
	close(p.changed)
	p.changed = make(chan struct{})
}

// crashOnce holds the first turn of a text "crash ..." for the test to crash the pod in it.
func (p *pod) crashOnce(text string) bool {
	p.c.mu.Lock()
	defer p.c.mu.Unlock()
	if !strings.HasPrefix(text, "crash") || p.c.crashed[text] {
		return false
	}
	p.c.crashed[text] = true
	return true
}

func (p *pod) turnLocked(id, text string) {
	p.busy++
	p.texts = append(p.texts, text)
	// claude writes a message down when it takes it, unless it is told to be slow at that.
	if strings.HasPrefix(text, "slow") {
		p.slow[id] = text
	} else {
		p.transcript += record(id, text)
	}
	p.publishLocked("turn.started", map[string]any{"text": text})
	if strings.HasPrefix(text, "long") || strings.HasPrefix(text, "slow") || p.crashOnce(text) || p.c.holds() {
		return
	}
	go func() {
		time.Sleep(turnTime)
		p.mu.Lock()
		defer p.mu.Unlock()
		p.busy--
		p.last = time.Now()
		if p.state == "exiting" {
			return
		}
		p.c.done(p.session, text)
		p.publishLocked("turn.completed", nil)
	}()
}

// idleMS is what the wrapper counts.
func (p *pod) idleMS() int64 {
	if p.busy > 0 || p.state == "waiting" {
		return 0
	}
	return time.Since(p.last).Milliseconds()
}

// selfClose is what the wrapper does when claude calls self_close.
func (p *pod) selfClose(explanation string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.selfCloseLocked(explanation)
}

func (p *pod) selfCloseLocked(explanation string) {
	p.wish = explanation
	p.publishLocked("session.close_requested", map[string]any{"text": explanation})
}

// exit plays the idle end as the operator agrees it: the mark, then the close. A Session with a
// message waiting takes no mark, and its run is then cut.
func (p *pod) exit() {
	uid, _, _ := strings.Cut(p.run, "/")
	if _, err := p.c.queue.EndIdle(context.Background(), queue.SessionRef{Namespace: p.c.ns, Name: p.session}, uid, queue.ReasonIdle, ""); err != nil {
		p.c.t.Error(err)
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.exitLocked()
}

func (p *pod) exitLocked() {
	if p.state == "exiting" {
		return
	}
	wait := savedWait
	// Nobody follows a pod claude never started in: no test waits for its 5s.
	if p.state == "waiting" {
		wait = exitGrace
	}
	p.state = "exiting"
	p.publishLocked("run.closing", map[string]any{"reason": "idle_timeout"})
	if p.stuck {
		return
	}
	go func() {
		time.Sleep(exitGrace)
		p.endWithin(0, wait)
		p.mu.Lock()
		defer p.mu.Unlock()
		p.exited = true
		close(p.changed)
		p.changed = make(chan struct{})
	}()
}

// end says that the run ended and waits, as the wrapper does, until the operator has saved it.
func (p *pod) end(code int) { p.endWithin(code, savedWait) }

func (p *pod) endWithin(code int, wait time.Duration) {
	p.mu.Lock()
	p.publishLocked("run.ended", map[string]any{"exit_code": code})
	p.ended = uint64(len(p.events))
	p.mu.Unlock()
	select {
	case <-p.saved:
	case <-time.After(wait):
	}
}

// drain plays a node drain that cuts a turn: the pod hands over, ends and its Job fails.
func (p *pod) drain() {
	p.mu.Lock()
	p.state = "exiting"
	p.publishLocked("run.closing", map[string]any{"reason": "signal"})
	p.publishLocked("turn.started", map[string]any{"text": "hand over"})
	p.publishLocked("turn.completed", nil)
	p.mu.Unlock()
	p.end(wrapperclient.ExitInterrupted)
	p.crash()
}

func (p *pod) savedUpTo() uint64 {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.savedSeq
}

// violate sends an event no wrapper would: one with a seq already past.
func (p *pod) violate() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.events = append(p.events, sse{1, "agent.message", `{"type":"agent.message","seq":1}`})
	close(p.changed)
	p.changed = make(chan struct{})
}

func (p *pod) failed() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.crashed
}

func (p *pod) gone() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.exited
}

func (p *pod) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	reply := func(code int, v any) {
		w.WriteHeader(code)
		_ = json.NewEncoder(w).Encode(v)
	}
	// Pod addresses are reused: a wrapper answers its own run only.
	if r.Header.Get("X-Aaso-Run") != p.run {
		w.WriteHeader(http.StatusMisdirectedRequest)
		return
	}
	w.Header().Set("X-Aaso-Run", p.run)
	w.Header().Set("X-Aaso-Protocol", wrapperclient.Protocol)
	p.mu.Lock()
	if p.exited {
		p.mu.Unlock()
		panic(http.ErrAbortHandler)
	}
	switch r.Method + " " + r.URL.Path {
	case "GET /readyz":
		if p.state == "exiting" {
			w.WriteHeader(http.StatusServiceUnavailable)
		}
	case "GET /v1/state":
		state := map[string]any{"idle_ms": p.idleMS(), "transcript_bytes": len(p.transcript), "state": p.state, "claude_session_id": p.claude, "ready_once": p.state != "waiting" && !p.bootFails}
		if p.wish != "" {
			state["self_close"] = map[string]any{"explanation": p.wish}
		}
		reply(200, state)
	case "POST /v1/close":
		switch {
		case p.noClose:
			reply(500, map[string]string{"error": "no_close"})
		case p.refuse > 0:
			p.refuse--
			p.last = time.Now() // as something that ran meanwhile
			reply(409, map[string]string{"error": "busy"})
		case p.state != "exiting" && p.busy > 0:
			reply(409, map[string]string{"error": "busy"})
		default:
			w.WriteHeader(http.StatusAccepted)
			p.exitLocked()
			if p.closed != nil {
				p.closed()
				p.closed = nil
			}
		}
	case "PUT /v1/transcript":
		raw, _ := io.ReadAll(r.Body)
		p.transcript, p.claude = string(raw), r.URL.Query().Get("claude_session_id")
	case "GET /v1/transcript":
		if p.failGets > 0 {
			p.failGets--
			w.WriteHeader(500)
			break
		}
		w.Header().Set("X-Claude-Session-Id", p.claude)
		_, _ = io.WriteString(w, p.transcript)
	case "POST /v1/start":
		var in struct{ Prompt, Resume string }
		_ = json.NewDecoder(r.Body).Decode(&in)
		p.c.started(p.session, in.Prompt+"|"+in.Resume)
		p.state, p.last = "idle", time.Now()
		if p.bootFails {
			p.publishLocked("run.boot_failed", nil)
			p.exitLocked()
			reply(202, map[string]string{"claude_session_id": "11111111-1111-4111-8111-111111111111"})
			break
		}
		if p.claude = in.Resume; p.claude == "" {
			p.claude = "11111111-1111-4111-8111-" + fmt.Sprintf("%012d", schemas.Add(1))
		}
		p.publishLocked("session.started", map[string]any{"claude_session_id": p.claude})
		reply(202, map[string]string{"claude_session_id": p.claude})
	case "POST /v1/messages":
		var in struct{ ID, Text string }
		_ = json.NewDecoder(r.Body).Decode(&in)
		if p.takeLose() {
			p.mu.Unlock()
			p.crash()
			panic(http.ErrAbortHandler)
		}
		if p.exitOnNextIn {
			p.exitOnNextIn = false
			p.exitLocked()
		}
		if p.loseNext {
			p.loseNext = false
			p.c.done(p.session, in.Text)
			p.exitLocked()
			p.mu.Unlock()
			panic(http.ErrAbortHandler)
		}
		switch {
		case p.state == "exiting":
			reply(409, map[string]string{"error": "exiting"})
		case strings.HasPrefix(in.Text, "/exit"):
			reply(422, map[string]string{"error": "blocked_command"})
		case p.seen[in.ID]:
			reply(202, map[string]any{"disposition": "duplicate", "state": p.stateOf(in.ID), "confirmed": p.stateOf(in.ID) == "confirmed"})
		default:
			p.seen[in.ID], p.last = true, time.Now()
			p.turnLocked(in.ID, in.Text)
			reply(202, map[string]any{"disposition": "started", "turn_id": "t-" + in.ID,
				"state": p.stateOf(in.ID), "confirmed": p.stateOf(in.ID) == "confirmed"})
		}
	case "GET /v1/subagents":
		files, hangs := p.subagents, p.hangs
		p.mu.Unlock()
		switch {
		case hangs:
			w.(http.Flusher).Flush()
			<-r.Context().Done()
		case files == "":
			reply(404, map[string]string{"error": "no_subagents"})
		default:
			_, _ = io.WriteString(w, files)
		}
		return
	case "POST /v1/saved":
		var in struct{ Seq uint64 }
		_ = json.NewDecoder(r.Body).Decode(&in)
		if p.deaf {
			reply(500, map[string]string{"error": "deaf"})
			break
		}
		if p.ended == 0 || in.Seq < p.ended {
			reply(409, map[string]string{"error": "not_ended"})
			break
		}
		p.c.archive.holds(p.c.t, p.session, p.run, p.ended, p.transcript)
		if p.savedSeq == 0 {
			close(p.saved)
			p.c.archive.mu.Lock()
			p.savedWith = p.c.archive.subagents[p.session]
			p.c.archive.mu.Unlock()
		}
		p.savedSeq = in.Seq
	case "GET /v1/events":
		p.mu.Unlock()
		p.stream(w, r)
		return
	default:
		if id, ok := strings.CutPrefix(r.URL.Path, "/v1/messages/"); ok {
			reply(200, map[string]string{"id": id, "state": p.stateOf(id), "turn_id": p.dropped[id]})
			break
		}
		w.WriteHeader(404)
	}
	p.mu.Unlock()
}

func (p *pod) stream(w http.ResponseWriter, r *http.Request) {
	next, _ := strconv.Atoi(r.Header.Get("Last-Event-ID"))
	flush := http.NewResponseController(w)
	w.Header().Set("Content-Type", "text/event-stream")
	for {
		p.mu.Lock()
		pending := p.events[min(next, len(p.events)):]
		changed, exited := p.changed, p.exited
		p.mu.Unlock()
		// One at a time, as a wrapper: a follower that stops reading stops the writes.
		for _, e := range pending {
			n, err := fmt.Fprintf(w, "id: %d\nevent: %s\ndata: %s\n\n", e.id, e.kind, e.data)
			if err != nil {
				return
			}
			p.wrote.Add(int64(n))
			next++
		}
		sent := next
		if flush.Flush() != nil || exited {
			return
		}
		p.mu.Lock()
		p.streamed = max(p.streamed, sent)
		p.mu.Unlock()
		select {
		case <-changed:
		case <-r.Context().Done():
			return
		}
	}
}

// cluster plays the Job controller, the kubelet and the garbage collector of one namespace.
type cluster struct {
	t       *testing.T
	ns      string
	archive *memory
	queue   *queue.Postgres

	mu        sync.Mutex
	pods      map[string]*pod // by IP
	byJob     map[string]string
	jobs      []string // every Job seen, in order
	processed map[string][]string
	starts    map[string][]string
	peak      int
	broken    string // sessions of this prompt never get a ready pod
	crashed   map[string]bool
	// hold keeps every turn running, for the test to crash its pod; lose has the first pod die
	// on its first message, unrecorded and unanswered.
	hold, lose bool
}

func (c *cluster) holds() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.hold
}

func (c *cluster) done(session, text string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.processed[session] = append(c.processed[session], text)
}

func (c *cluster) started(session, call string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.starts[session] = append(c.starts[session], call)
}

func (c *cluster) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	host, _, _ := net.SplitHostPort(r.Host)
	c.mu.Lock()
	p := c.pods[host]
	c.mu.Unlock()
	if p == nil {
		panic(http.ErrAbortHandler)
	}
	p.ServeHTTP(w, r)
}

var ips atomic.Int64

func (c *cluster) step(ctx context.Context) {
	var jobs batchv1.JobList
	if err := k8s.List(ctx, &jobs, client.InNamespace(c.ns)); err != nil {
		return
	}
	alive := 0
	for _, job := range jobs.Items {
		ip, known := c.byJob[job.Name]
		podName := job.Name + "-x"
		meta := metav1.ObjectMeta{Name: podName, Namespace: c.ns}
		if !job.DeletionTimestamp.IsZero() {
			if p := c.lookup(ip); p != nil {
				p.mu.Lock()
				p.exitLocked()
				gone := p.exited
				p.mu.Unlock()
				if !gone {
					continue
				}
			}
			_ = k8s.Delete(ctx, &corev1.Pod{ObjectMeta: meta}, client.GracePeriodSeconds(0))
			job.Finalizers = nil
			_ = k8s.Update(ctx, &job)
			continue
		}
		if len(job.Status.Conditions) > 0 {
			continue
		}
		alive++
		if !known {
			c.create(ctx, &job, meta)
			continue
		}
		p := c.lookup(ip)
		if p != nil && p.failed() {
			job.Status.Active, job.Status.Ready, job.Status.Failed = 0, ptr.To[int32](0), 1
			job.Status.Conditions = []batchv1.JobCondition{
				{Type: batchv1.JobFailureTarget, Status: corev1.ConditionTrue},
				{Type: batchv1.JobFailed, Status: corev1.ConditionTrue, Message: "OOMKilled"},
			}
			var running corev1.Pod
			if k8s.Get(ctx, types.NamespacedName{Namespace: c.ns, Name: podName}, &running) == nil {
				running.Status.Phase = corev1.PodFailed
				_ = k8s.Status().Update(ctx, &running)
			}
			if err := k8s.Status().Update(ctx, &job); err != nil && !apierrors.IsConflict(err) && ctx.Err() == nil {
				c.t.Error(err)
			}
			continue
		}
		if p == nil || !p.gone() {
			continue
		}
		var running corev1.Pod
		if k8s.Get(ctx, types.NamespacedName{Namespace: c.ns, Name: podName}, &running) == nil {
			running.Status.Phase = corev1.PodSucceeded
			// A pod that fails to boot ends while the run is Starting: nothing follows it, and
			// only its status says why.
			if p.bootFails {
				running.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: "agent", State: corev1.ContainerState{
					Terminated: &corev1.ContainerStateTerminated{ExitCode: wrapperclient.ExitBootFailed}}}}
			}
			_ = k8s.Status().Update(ctx, &running)
		}
		now := metav1.Now()
		job.Status.CompletionTime, job.Status.Succeeded, job.Status.Active, job.Status.Ready = &now, 1, 0, ptr.To[int32](0)
		job.Status.Conditions = []batchv1.JobCondition{
			{Type: batchv1.JobSuccessCriteriaMet, Status: corev1.ConditionTrue},
			{Type: batchv1.JobComplete, Status: corev1.ConditionTrue},
		}
		if err := k8s.Status().Update(ctx, &job); err != nil && !apierrors.IsConflict(err) && ctx.Err() == nil {
			c.t.Error(err)
		}
	}
	c.mu.Lock()
	c.peak = max(c.peak, alive)
	c.mu.Unlock()
}

func (c *cluster) lookup(ip string) *pod {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.pods[ip]
}

func (c *cluster) create(ctx context.Context, job *batchv1.Job, meta metav1.ObjectMeta) {
	session := job.Labels[render.LabelSession]
	var s v1alpha1.Session
	if err := k8s.Get(ctx, types.NamespacedName{Namespace: c.ns, Name: session}, &s); err != nil {
		return
	}
	n := ips.Add(1)
	ip := fmt.Sprintf("10.%d.%d.%d", n>>16&255, n>>8&255, n&255)
	meta.Labels = job.Spec.Template.Labels
	meta.Labels = map[string]string{"job-name": job.Name, render.LabelSession: session, render.LabelRun: job.Labels[render.LabelRun]}
	p := &corev1.Pod{ObjectMeta: meta, Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "agent", Image: "img"}}}}
	if err := k8s.Create(ctx, p); err != nil {
		return
	}
	broken := s.Spec.Prompt == c.broken && c.broken != ""
	if broken {
		now := metav1.Now()
		_ = k8s.Create(ctx, &corev1.Event{
			ObjectMeta:     metav1.ObjectMeta{Name: meta.Name, Namespace: c.ns},
			InvolvedObject: corev1.ObjectReference{Kind: "Pod", Name: meta.Name, Namespace: c.ns},
			Type:           corev1.EventTypeWarning, Reason: "FailedMount", Message: `secret "absent" not found`, LastTimestamp: now,
		})
	} else {
		p.Status.PodIP, p.Status.PodIPs, p.Status.Phase = ip, []corev1.PodIP{{IP: ip}}, corev1.PodRunning
		if err := k8s.Status().Update(ctx, p); err != nil {
			return
		}
		c.mu.Lock()
		run, _ := strconv.Atoi(job.Labels[render.LabelRun])
		c.pods[ip] = &pod{c: c, session: session, run: wrapperclient.RunID(string(s.UID), int32(run)), bootFails: s.Spec.Prompt == "bootfails", changed: make(chan struct{}), saved: make(chan struct{}), state: "waiting", seen: map[string]bool{}, slow: map[string]string{}, dropped: map[string]string{}}
		c.mu.Unlock()
	}
	c.mu.Lock()
	c.byJob[job.Name], c.jobs = ip, append(c.jobs, job.Name)
	c.mu.Unlock()
	job.Status.Active, job.Status.Ready = 1, ptr.To[int32](1)
	now := metav1.Now()
	job.Status.StartTime = &now
	_ = k8s.Status().Update(ctx, job)
}

type world struct {
	t       *testing.T
	ns      string
	schema  string
	queue   *queue.Postgres
	archive *memory
	cluster *cluster
	wrapper *wrapperclient.Client
	options func(*worker.Options)
	// funcs stand between the operator and the API server.
	funcs interceptor.Funcs
	// play starts the cluster; its settings are changed before that.
	play func()
}

// ran is what the cluster has seen so far.
func (w *world) ran() (peak int, jobs []string, starts map[string][]string) {
	w.cluster.mu.Lock()
	defer w.cluster.mu.Unlock()
	return w.cluster.peak, slices.Clone(w.cluster.jobs), maps.Clone(w.cluster.starts)
}

func newWorld(t *testing.T) *world {
	t.Helper()
	t.Parallel()
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "w-"}}
	must(t, k8s.Create(t.Context(), ns))
	w := &world{t: t, ns: ns.Name, schema: fmt.Sprintf("w%d", schemas.Add(1)), archive: newMemory()}
	w.cluster = &cluster{
		t: t, ns: ns.Name, archive: w.archive,
		pods: map[string]*pod{}, byJob: map[string]string{}, processed: map[string][]string{}, starts: map[string][]string{}, crashed: map[string]bool{},
	}
	var err error
	w.queue, err = queue.Open(t.Context(), queue.Config{DSN: dsn, Schema: w.schema})
	must(t, err)
	t.Cleanup(w.queue.Close)
	w.cluster.queue = w.queue
	server := httptest.NewServer(w.cluster)
	t.Cleanup(server.Close)
	w.wrapper = &wrapperclient.Client{HTTP: &http.Client{Transport: &http.Transport{
		DialContext: func(ctx context.Context, network, _ string) (net.Conn, error) {
			return (&net.Dialer{}).DialContext(ctx, network, server.Listener.Addr().String())
		},
		DisableKeepAlives: true,
	}}}
	w.play = sync.OnceFunc(func() {
		ctx, cancel := context.WithCancel(context.Background())
		stopped := make(chan struct{})
		go func() {
			defer close(stopped)
			for ctx.Err() == nil {
				w.cluster.step(ctx)
				time.Sleep(50 * time.Millisecond)
			}
		}()
		t.Cleanup(func() {
			cancel()
			<-stopped
		})
	})
	w.create(&v1alpha1.AgentAuth{ObjectMeta: w.meta("auth"), Spec: v1alpha1.AgentAuthSpec{
		Subscription: &v1alpha1.AuthSecret{SecretKeyRef: v1alpha1.SecretKeyRef{Name: "claude", Key: "token"}}}})
	w.create(&v1alpha1.Agent{ObjectMeta: w.meta("a"), Spec: v1alpha1.AgentSpec{AuthRef: "auth", Harness: v1alpha1.Harness{Image: "img:1"},
		IdleTimeout: metav1.Duration{Duration: time.Second}}})
	return w
}

// idle sets the idleTimeout of the Agent; 0 never ends a Session.
func (w *world) idle(d time.Duration) {
	w.t.Helper()
	var a v1alpha1.Agent
	must(w.t, w.get("a", &a))
	a.Spec.IdleTimeout = metav1.Duration{Duration: d}
	must(w.t, k8s.Update(context.Background(), &a))
}

// runsOf are the runs of a session in the history, the one that ended last first.
func (w *world) runsOf(session string) []queue.Run {
	w.t.Helper()
	return slices.DeleteFunc(w.runs(), func(r queue.Run) bool { return r.Session != session })
}

// gone reports that the object of a Session was deleted.
func (w *world) gone(session string) bool {
	return apierrors.IsNotFound(w.get(session, &v1alpha1.Session{}))
}

// eventsOf are the archived events of a session, those of every run.
func (w *world) eventsOf(session string) (out []string) {
	types, _, _ := w.archive.saved(session)
	return types
}

// over reports that a Session ran, ended and is deleted.
func (w *world) over(session string) bool {
	return w.gone(session) && len(w.runsOf(session)) > 0
}

// operate starts an operator and returns how to stop it.
func (w *world) operate() func() {
	w.t.Helper()
	w.play()
	mgr, err := ctrl.NewManager(cfg, ctrl.Options{
		Scheme:     scheme,
		Metrics:    metricsserver.Options{BindAddress: "0"},
		Cache:      cache.Options{DefaultNamespaces: map[string]cache.Config{w.ns: {}}},
		Controller: config.Controller{SkipNameValidation: ptr.To(true)},
		NewClient: func(c *rest.Config, o client.Options) (client.Client, error) {
			made, err := client.NewWithWatch(c, o)
			if err != nil {
				return nil, err
			}
			return interceptor.NewClient(made, w.funcs), nil
		},
	})
	must(w.t, err)
	o := worker.Options{
		Queue: w.queue, Archive: w.archive, Wrapper: w.wrapper,
		OperatorNamespace: "aaso-system", OperatorLabels: map[string]string{"app": "operator"},
		Namespaces: []string{w.ns}, StartTimeout: 20 * time.Second, Workers: 2,
		DedupRetention: time.Hour, Poll: 200 * time.Millisecond,
		DefaultHistoryHours: 72,
	}
	if w.options != nil {
		w.options(&o)
	}
	must(w.t, worker.Setup(mgr, o))
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- mgr.Start(ctx) }()
	stop := sync.OnceFunc(func() {
		cancel()
		if err := <-done; err != nil && !errors.Is(err, context.Canceled) {
			w.t.Errorf("manager: %v", err)
		}
	})
	w.t.Cleanup(stop)
	return stop
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func (w *world) meta(name string) metav1.ObjectMeta {
	return metav1.ObjectMeta{Name: name, Namespace: w.ns}
}

func (w *world) create(o client.Object) {
	w.t.Helper()
	must(w.t, k8s.Create(context.Background(), o))
}

func (w *world) get(name string, o client.Object) error {
	return k8s.Get(context.Background(), types.NamespacedName{Namespace: w.ns, Name: name}, o)
}

func (w *world) pool(name string, maxSessions int32, change ...func(*v1alpha1.SessionPool)) queue.PoolRef {
	p := &v1alpha1.SessionPool{ObjectMeta: w.meta(name), Spec: v1alpha1.SessionPoolSpec{
		AgentRef: "a", MaxSessions: maxSessions,
	}}
	for _, f := range change {
		f(p)
	}
	w.create(p)
	return queue.PoolRef{Namespace: w.ns, Name: name}
}

func (w *world) enqueue(p queue.PoolRef, prompt string) queue.Item {
	w.t.Helper()
	stored, err := w.queue.Store(context.Background(), queue.Event{Pool: p, Prompt: prompt, DedupID: prompt})
	must(w.t, err)
	item := stored.Item
	if stored.Duplicate {
		w.t.Fatalf("%s: not created", prompt)
	}
	return item
}

// row gives a Session made by hand what the controller would: a row, without an open item.
func (w *world) row(s *v1alpha1.Session) {
	w.t.Helper()
	ctx := context.Background()
	item, err := w.queue.EnqueueSession(ctx, queue.SessionRef{Namespace: s.Namespace, Name: s.Name}, string(s.UID),
		queue.PoolRef{}, 0, queue.Trigger{}, queue.Log{})
	must(w.t, err)
	_, err = w.queue.Claim(ctx, queue.Limits{})
	must(w.t, err)
	must(w.t, w.queue.Release(ctx, item.ID, true))
}

// name of the Session of an event.
func name(i queue.Item) string { return "session-" + i.ID.String() }

func (w *world) session(name string) v1alpha1.SessionStatus {
	var s v1alpha1.Session
	if err := w.get(name, &s); err != nil {
		return v1alpha1.SessionStatus{}
	}
	return s.Status
}

func (w *world) done(name string) []string {
	w.cluster.mu.Lock()
	defer w.cluster.mu.Unlock()
	return slices.Clone(w.cluster.processed[name])
}

func (w *world) eventually(what string, ok func() bool) {
	w.t.Helper()
	for end := time.Now().Add(30 * time.Second); time.Now().Before(end); time.Sleep(50 * time.Millisecond) {
		if ok() {
			return
		}
	}
	var sessions v1alpha1.SessionList
	_ = k8s.List(context.Background(), &sessions, client.InNamespace(w.ns))
	for _, s := range sessions.Items {
		w.t.Logf("%s: %+v", s.Name, s.Status)
	}
	w.cluster.mu.Lock()
	w.t.Logf("jobs %v starts %v processed %v", w.cluster.jobs, w.cluster.starts, w.cluster.processed)
	w.cluster.mu.Unlock()
	w.t.Fatalf("timed out waiting for %s", what)
}

func (w *world) claimed() int {
	items, err := w.queue.Active(context.Background())
	must(w.t, err)
	n := 0
	for _, i := range items {
		if i.State == queue.StateClaimed {
			n++
		}
	}
	return n
}

func (w *world) send(session, id, text string) {
	w.t.Helper()
	_, err := w.queue.AddMessage(context.Background(), queue.SessionRef{Namespace: w.ns, Name: session}, id, text,
		queue.LaneRegular, queue.Trigger{}, queue.Log{})
	must(w.t, err)
}

// pod of the last run of a session.
func (w *world) pod(session string) *pod {
	w.cluster.mu.Lock()
	defer w.cluster.mu.Unlock()
	for i := len(w.cluster.jobs) - 1; i >= 0; i-- {
		if job := w.cluster.jobs[i]; strings.HasPrefix(job, session+"-") {
			return w.cluster.pods[w.cluster.byJob[job]]
		}
	}
	return nil
}

func (w *world) clean() {
	w.t.Helper()
	w.archive.mu.Lock()
	defer w.archive.mu.Unlock()
	if len(w.archive.broken) > 0 {
		w.t.Errorf("event log order broken: %v", w.archive.broken)
	}
}
