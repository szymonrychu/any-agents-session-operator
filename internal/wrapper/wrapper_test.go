package wrapper

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"log/slog"
	"maps"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/szymonrychu/any-agents-session-operator/internal/events"
	"github.com/szymonrychu/any-agents-session-operator/internal/session"
	"github.com/szymonrychu/any-agents-session-operator/internal/testing/fakebin"
)

var fakeClaude string

func TestMain(m *testing.M) {
	path, cleanup, err := fakebin.Build()
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	fakeClaude = path
	code := m.Run()
	cleanup()
	os.Exit(code)
}

type rig struct {
	t       *testing.T
	url     string
	logPath string
	config  string
	cancel  context.CancelFunc
	exit    chan int
}

func newRig(t *testing.T, scenario string, mutate ...func(*Config)) *rig {
	t.Helper()
	dir := t.TempDir()
	g := &rig{t: t, logPath: filepath.Join(dir, "fake.log"), config: filepath.Join(dir, "config"), exit: make(chan int, 1)}
	if scenario == "" {
		scenario = `{"boot": {"min_seconds": 0.1}}`
	}
	cfg := Config{
		Workdir: filepath.Join(dir, "work"), ConfigDir: filepath.Join(dir, "config"), ClaudeBin: fakeClaude,
		StopGrace:      1800 * time.Millisecond,
		ConfirmTimeout: 10 * time.Second,
		Env:            append(os.Environ(), "FAKE_CLAUDE_SCENARIO="+scenario, "FAKE_CLAUDE_LOG="+g.logPath),
		Timings: session.Timings{
			Poll: 20 * time.Millisecond, DialogDelay: 20 * time.Millisecond, KeyGap: 40 * time.Millisecond,
			MinBoot: 250 * time.Millisecond, IdleReady: 400 * time.Millisecond, BootTimeout: 5 * time.Second,
			SubmitDelay: 150 * time.Millisecond, ClearGap: 20 * time.Millisecond, EscSpacing: 100 * time.Millisecond,
			InterruptSettle: 500 * time.Millisecond, TranscriptPoll: 20 * time.Millisecond,
			KillGrace: 500 * time.Millisecond, LocalCommandWait: 500 * time.Millisecond,
		},
	}
	for _, m := range mutate {
		m(&cfg)
	}
	r, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(r.Handler())
	ctx, cancel := context.WithCancel(context.Background())
	g.url, g.cancel = srv.URL, cancel
	done := make(chan struct{})
	go func() { g.exit <- r.Run(ctx); close(done) }()
	t.Cleanup(func() {
		cancel()
		<-done
		srv.Close()
		r.Close()
	})
	return g
}

func (g *rig) do(method, path, body string) (int, map[string]any) {
	g.t.Helper()
	req, _ := http.NewRequest(method, g.url+path, strings.NewReader(body))
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		g.t.Error(err)
		return 0, nil
	}
	defer func() { _ = resp.Body.Close() }()
	out := map[string]any{}
	_ = json.NewDecoder(resp.Body).Decode(&out)
	return resp.StatusCode, out
}

// start boots claude and, with a prompt, sends it as the first message once claude is ready.
func (g *rig) start(prompt string) {
	g.t.Helper()
	if code, out := g.do("POST", "/v1/start", `{}`); code != 202 {
		g.t.Fatalf("start = %d %v", code, out)
	}
	if g.ready() && prompt != "" {
		if code, out := g.message("prompt", prompt); code != 202 {
			g.t.Fatalf("prompt = %d %v", code, out)
		}
	}
}

// ready waits for claude; false when the wrapper gives up instead.
func (g *rig) ready() bool {
	g.t.Helper()
	for deadline := time.Now().Add(15 * time.Second); time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
		_, out := g.do("GET", "/v1/state", "")
		if out["ready_once"] == true {
			return true
		}
		if out["state"] == "exiting" {
			return false
		}
	}
	g.t.Fatal("claude never ready")
	return false
}

func (g *rig) messageState(id string) any {
	g.t.Helper()
	_, out := g.do("GET", "/v1/messages/"+id, "")
	return out["state"]
}

func (g *rig) message(id, text string) (int, map[string]any) {
	g.t.Helper()
	body, _ := json.Marshal(map[string]string{"id": id, "text": text, "lane": "next"})
	return g.do("POST", "/v1/messages", string(body))
}

type sse struct {
	ID   int
	Type string
	Data map[string]any
}

type stream struct {
	mu     sync.Mutex
	events []sse
	close  func()
}

func (g *rig) events(lastID string) *stream {
	g.t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	req, _ := http.NewRequestWithContext(ctx, "GET", g.url+"/v1/events", nil)
	if lastID != "" {
		req.Header.Set("Last-Event-ID", lastID)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		g.t.Fatal(err)
	}
	s := &stream{close: cancel}
	g.t.Cleanup(cancel)
	go func() {
		defer func() { _ = resp.Body.Close() }()
		sc := bufio.NewScanner(resp.Body)
		sc.Buffer(nil, 1<<20)
		var e sse
		for sc.Scan() {
			k, v, _ := strings.Cut(sc.Text(), ": ")
			switch k {
			case "id":
				e.ID, _ = strconv.Atoi(v)
			case "event":
				e.Type = v
			case "data":
				_ = json.Unmarshal([]byte(v), &e.Data)
			case "":
				if e.Type != "" {
					s.mu.Lock()
					s.events = append(s.events, e)
					s.mu.Unlock()
				}
				e = sse{}
			}
		}
	}()
	return s
}

func (s *stream) all() []sse {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]sse(nil), s.events...)
}

func (s *stream) wait(t *testing.T, what string, pred func(sse) bool) sse {
	t.Helper()
	for deadline := time.Now().Add(15 * time.Second); time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
		for _, e := range s.all() {
			if pred(e) {
				return e
			}
		}
	}
	t.Fatalf("timed out waiting for %s; got %v", what, s.all())
	return sse{}
}

func (s *stream) count(typ string) int {
	n := 0
	for _, e := range s.all() {
		if e.Type == typ {
			n++
		}
	}
	return n
}

func typed(typ string) func(sse) bool { return func(e sse) bool { return e.Type == typ } }

func textIs(text string) func(sse) bool {
	return func(e sse) bool { return e.Type == "agent.message" && e.Data["text"] == text }
}

func (g *rig) fakeLog(event string) []map[string]any {
	b, _ := os.ReadFile(g.logPath)
	var out []map[string]any
	for _, line := range strings.Split(string(b), "\n") {
		var m map[string]any
		if json.Unmarshal([]byte(line), &m) == nil && m["event"] == event {
			out = append(out, m)
		}
	}
	return out
}

func (g *rig) exitCode() int {
	g.t.Helper()
	select {
	case code := <-g.exit:
		return code
	case <-time.After(15 * time.Second):
		g.t.Fatal("wrapper did not exit")
		return -1
	}
}

func (g *rig) sessionID() string {
	_, out := g.do("GET", "/v1/state", "")
	id, _ := out["claude_session_id"].(string)
	return id
}

const slowTurn = `{"boot": {"min_seconds": 0.1}, "turns": [{"match": "slow", "steps": [
	{"sleep": 1.5}, {"tool": "Bash", "result": "ok"}, {"text": "slow done"}]}]}`

func TestSameMessageIDStartsOneTurn(t *testing.T) {
	g := newRig(t, "")
	ev := g.events("")
	g.start("")
	var wg sync.WaitGroup
	var mu sync.Mutex
	got := map[string]int{}
	turns := map[string]bool{}
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			code, out := g.message("m1", "hello")
			mu.Lock()
			defer mu.Unlock()
			got[fmt.Sprint(code, " ", out["disposition"])]++
			turns[fmt.Sprint(out["turn_id"])] = true
		}()
	}
	wg.Wait()
	if got["202 started"] != 1 || got["202 duplicate"] != 7 || len(turns) != 1 {
		t.Fatalf("responses = %v, turns = %v", got, turns)
	}
	ev.wait(t, "completed", typed("turn.completed"))
	if _, out := g.message("m1", "hello"); out["disposition"] != "duplicate" {
		t.Fatalf("sequential repeat = %v", out)
	}
	if n := len(g.fakeLog("turn")); n != 1 {
		t.Fatalf("claude ran %d turns", n)
	}
}

func TestMessageDuringATurnIsDeliveredIntoIt(t *testing.T) {
	g := newRig(t, `{"boot": {"min_seconds": 0.1}, "turns": [{"match": "^/cost", "local": true, "panel": true},
		{"match": "slow", "steps": [{"sleep": 1.5}, {"tool": "Bash", "result": "ok"}, {"text": "slow done"}]}]}`)
	ev := g.events("")
	g.start("slow one")
	started := ev.wait(t, "turn started", typed("turn.started"))
	code, out := g.message("m1", "also this")
	if code != 202 || out["disposition"] != "delivered" || out["turn_id"] != started.Data["turn_id"] {
		t.Fatalf("message = %d %v", code, out)
	}
	d := ev.wait(t, "delivered event", typed("message.delivered"))
	if d.Data["message_id"] != "m1" || d.Data["turn_id"] != started.Data["turn_id"] {
		t.Fatalf("delivered = %v", d.Data)
	}
	ev.wait(t, "completed", typed("turn.completed"))
	if n := ev.count("turn.started"); n != 1 {
		t.Fatalf("turns started = %d", n)
	}
}

func TestPanelOfAQueuedCommandDoesNotSwallowTheNextMessage(t *testing.T) {
	g := newRig(t, `{"boot": {"min_seconds": 0.1}, "turns": [{"match": "^/cost", "local": true, "panel": true},
		{"match": "slow", "steps": [{"sleep": 1}, {"text": "slow done"}]}]}`)
	ev := g.events("")
	g.start("slow one")
	ev.wait(t, "turn started", typed("turn.started"))
	if code, out := g.message("m1", "/cost"); code != 202 || out["disposition"] != "queued" {
		t.Fatalf("command = %d %v", code, out)
	}
	ev.wait(t, "completed", typed("turn.completed"))
	time.Sleep(300 * time.Millisecond) // the queued command runs now
	g.message("m2", "after")
	ev.wait(t, "reply", textIs("echo: after"))
}

func TestReplyFlushedAfterStopStillPrecedesTheCompletion(t *testing.T) {
	g := newRig(t, `{"boot": {"min_seconds": 0.1}, "turns": [{"match": "late", "late_flush": 0.3, "steps": [{"text": "late reply"}]}]}`)
	ev := g.events("")
	g.start("late one")
	done := ev.wait(t, "completed", typed("turn.completed"))
	if text := ev.wait(t, "reply", textIs("late reply")); text.ID > done.ID {
		t.Fatalf("reply %d after completion %d", text.ID, done.ID)
	}
}

func TestSelfStartedTurnHasEvents(t *testing.T) {
	for name, noHook := range map[string]bool{"prompt hook": false, "transcript only": true} {
		t.Run(name, func(t *testing.T) {
			g := newRig(t, fmt.Sprintf(`{"boot": {"min_seconds": 0.1}, "turns": [{"match": "bg", "steps": [{"text": "launched"}],
				"self": {"after": 0.3, "prompt": "<task-notification>done</task-notification>", "no_hook": %v,
					"steps": [{"sleep": 0.2}, {"text": "it finished"}]}}]}`, noHook))
			ev := g.events("")
			g.start("bg please")
			text := ev.wait(t, "self text", textIs("it finished"))
			started := ev.wait(t, "self turn", func(e sse) bool { return e.Type == "turn.started" && e.Data["source"] == "self" })
			if started.Data["turn_id"] == "" || text.Data["turn_id"] != started.Data["turn_id"] {
				t.Fatalf("started %v, text %v", started.Data, text.Data)
			}
			done := ev.wait(t, "self completed", func(e sse) bool {
				return e.Type == "turn.completed" && e.Data["turn_id"] == started.Data["turn_id"]
			})
			if done.Data["text"] != "it finished" {
				t.Fatalf("completed = %v", done.Data)
			}
		})
	}
}

func TestBlockedSlashCommandsAreRefused(t *testing.T) {
	g := newRig(t, "")
	g.start("")
	for i, text := range []string{"/exit", "  /QUIT now", "\n/Login", "/logout\n"} {
		if code, out := g.message(fmt.Sprint(i), text); code != 422 {
			t.Errorf("%q = %d %v", text, code, out)
		}
	}
	if n := len(g.fakeLog("turn")); n != 0 {
		t.Errorf("claude ran %d turns", n)
	}
}

func TestClearChangesTheSessionID(t *testing.T) {
	g := newRig(t, `{"boot": {"min_seconds": 0.1}, "turns": [{"match": "^/cost", "local": true, "panel": true}]}`)
	ev := g.events("")
	g.start("first")
	ev.wait(t, "completed", typed("turn.completed"))
	before := g.sessionID()
	_, out := g.message("m1", "/clear")
	changed := ev.wait(t, "session changed", typed("session.changed"))
	after, _ := changed.Data["claude_session_id"].(string)
	if after == "" || after == before || g.sessionID() != after {
		t.Fatalf("before %s, event %v, state %s", before, changed.Data, g.sessionID())
	}
	ends := func(turn any) func(sse) bool {
		return func(e sse) bool { return e.Type == "turn.completed" && e.Data["turn_id"] == turn }
	}
	ev.wait(t, "/clear turn ends", ends(out["turn_id"]))
	_, out = g.message("m2", "/cost")
	ev.wait(t, "local command turn ends", ends(out["turn_id"]))
	g.message("m3", "second")
	ev.wait(t, "reply in the new conversation", textIs("echo: second"))
	resp, err := http.Get(g.url + "/v1/transcript")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	body, _ := io.ReadAll(resp.Body)
	if resp.Header.Get("X-Claude-Session-Id") != after || !strings.Contains(string(body), "second") || strings.Contains(string(body), "first") {
		t.Fatalf("transcript of %s: %s", resp.Header.Get("X-Claude-Session-Id"), body)
	}
}

func (g *rig) idleMS() float64 {
	g.t.Helper()
	_, out := g.do("GET", "/v1/state", "")
	n, ok := out["idle_ms"].(float64)
	if !ok {
		g.t.Fatalf("no idle_ms in %v", out)
	}
	return n
}

// waitIdle waits until nothing has run for a moment.
func (g *rig) waitIdle() {
	g.t.Helper()
	for deadline := time.Now().Add(time.Minute); g.idleMS() < 100; time.Sleep(20 * time.Millisecond) {
		if time.Now().After(deadline) {
			g.t.Fatal("never idle")
		}
	}
}

func (g *rig) closeRun() (int, any) {
	g.t.Helper()
	code, out := g.do("POST", "/v1/close", "")
	return code, out["error"]
}

// closeWhenIdle closes as the operator does: it asks again while something runs.
func (g *rig) closeWhenIdle() {
	g.t.Helper()
	for deadline := time.Now().Add(time.Minute); ; time.Sleep(20 * time.Millisecond) {
		code, why := g.closeRun()
		if code == 202 {
			return
		}
		if why != "busy" || time.Now().After(deadline) {
			g.t.Fatalf("close = %d %v", code, why)
		}
	}
}

func TestCloseAgainstAMessage(t *testing.T) {
	var g *rig
	var ev *stream
	for i := range 50 {
		if g == nil {
			g = newRig(t, "")
			ev = g.events("")
			g.start("")
		}
		g.waitIdle()
		id, text := fmt.Sprint("m", i), fmt.Sprint("ping ", i)
		// Each side gets a head start in a third of the rounds.
		head := time.Duration(i%3-1) * 5 * time.Millisecond
		var code int
		var out map[string]any
		done := make(chan struct{})
		go func() {
			defer close(done)
			time.Sleep(head)
			code, out = g.message(id, text)
		}()
		time.Sleep(-head)
		closeCode, why := g.closeRun()
		<-done
		switch {
		case code == 202 && closeCode == 409 && why == "busy":
			ev.wait(t, "reply", textIs("echo: "+text))
		case code == 409 && out["error"] == "exiting" && closeCode == 202:
			if slices.ContainsFunc(g.turns(), func(p string) bool { return strings.Contains(p, text) }) {
				t.Fatalf("round %d: the refused message ran", i)
			}
			g = nil
		default:
			t.Fatalf("round %d: message %d %v, close %d %v", i, code, out, closeCode, why)
		}
	}
}

func TestCloseIsRefused(t *testing.T) {
	g := newRig(t, `{"boot": {"min_seconds": 0.1}, "turns": [{"match": "slow", "steps": [{"sleep": 1}, {"text": "slow done"}]},
		{"match": "^bg", "steps": [{"tool": "Bash", "background": 1.5}, {"text": "launched"}]}]}`)
	ev := g.events("")
	refused := func(when, want string) {
		t.Helper()
		if code, why := g.closeRun(); code != 409 || why != want {
			t.Fatalf("close %s = %d %v", when, code, why)
		}
	}
	refused("before the start", "not_started")
	g.do("POST", "/v1/start", `{}`)
	refused("while claude boots", "busy")
	g.ready()
	g.waitIdle()
	g.message("m1", "slow one")
	refused("in a turn", "busy")
	ev.wait(t, "the reply", textIs("slow done"))
	g.waitIdle()
	g.message("m2", "bg please")
	ev.wait(t, "launched", textIs("launched"))
	time.Sleep(500 * time.Millisecond)
	refused("with background work", "busy")
	g.closeWhenIdle()
	if code, why := g.closeRun(); code != 202 {
		t.Fatalf("closed twice = %d %v", code, why)
	}
	ended(t, g, ev, "idle_timeout", 0)
}

func TestIdleTime(t *testing.T) {
	g := newRig(t, `{"boot": {"min_seconds": 0.1}, "turns": [{"match": "slow", "steps": [{"sleep": 1}, {"text": "slow done"}]},
		{"match": "^bg", "steps": [{"tool": "Bash", "background": 1.5}, {"text": "launched"}]}]}`)
	ev := g.events("")
	g.start("slow one")
	if n := g.idleMS(); n != 0 {
		t.Fatalf("idle_ms in a turn = %v", n)
	}
	ev.wait(t, "the reply", textIs("slow done"))
	g.waitIdle()
	g.message("m1", "bg please")
	ev.wait(t, "launched", textIs("launched"))
	time.Sleep(500 * time.Millisecond)
	if n := g.idleMS(); n != 0 {
		t.Fatalf("idle_ms with background work = %v", n)
	}
	ev.wait(t, "the task reported back", func(e sse) bool { return e.Type == "turn.started" && e.Data["source"] == "self" })
	g.waitIdle()
	time.Sleep(time.Second)
	before := g.idleMS()
	if before < 1000 {
		t.Fatalf("idle_ms a second later = %v", before)
	}
	_, state := g.do("GET", "/v1/state", "")
	dir := filepath.Join(g.config, "projects", projectDir, state["claude_session_id"].(string), "subagents")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	line, _ := json.Marshal(says("s1", "from a subagent"))
	if err := os.WriteFile(filepath.Join(dir, "agent-a.jsonl"), append(line, '\n'), 0o600); err != nil {
		t.Fatal(err)
	}
	ev.wait(t, "the subagent's event", textIs("from a subagent"))
	if n := g.idleMS(); n < before {
		t.Fatalf("idle_ms after a subagent's event = %v, before %v", n, before)
	}
}

// ended waits for the last event of the process and checks it against the exit code.
func ended(t *testing.T, g *rig, ev *stream, reason string, code int) {
	t.Helper()
	last := ev.wait(t, "run.ended", typed("run.ended"))
	if last.Data["reason"] != reason || last.Data["exit_code"] != float64(code) {
		t.Errorf("run.ended = %v", last.Data)
	}
	if got := g.exitCode(); got != code {
		t.Errorf("exit code = %d, want %d", got, code)
	}
	if all := ev.all(); all[len(all)-1].Type != "run.ended" {
		t.Errorf("last event = %s", all[len(all)-1].Type)
	}
}

func TestAStartThatNeverComes(t *testing.T) {
	g := newRig(t, "", func(c *Config) {
		c.StartTimeout = 700 * time.Millisecond
	})
	at, ev := time.Now(), g.events("")
	ended(t, g, ev, "start_timeout", ExitNeverStarted)
	if time.Since(at) < 700*time.Millisecond {
		t.Error("the wait for the start was cut short")
	}
}

func TestCloseAfterATurn(t *testing.T) {
	g := newRig(t, slowTurn)
	ev := g.events("")
	g.start("slow one")
	ev.wait(t, "completed", typed("turn.completed"))
	g.closeWhenIdle()
	ended(t, g, ev, "idle_timeout", 0)
}

func TestExitTellsWhatWasCutShort(t *testing.T) {
	g := newRig(t, slowTurn)
	ev := g.events("")
	g.start("slow one")
	ev.wait(t, "turn", typed("turn.started"))
	g.cancel()
	ended(t, g, ev, "interrupted", ExitInterrupted)

	g = newRig(t, "")
	ev = g.events("")
	g.start("")
	ev.wait(t, "ready", typed("run.ready"))
	g.cancel()
	ended(t, g, ev, "signal", 0)

	g = newRig(t, `{"boot": {"min_seconds": 0.1}, "turns": [{"match": "die", "steps": [{"exit": 3}]}]}`)
	ev = g.events("")
	g.start("die")
	ev.wait(t, "dead", typed("session.dead"))
	ended(t, g, ev, "claude_died", ExitClaudeDied)
}

func TestReadyOnce(t *testing.T) {
	g := newRig(t, "")
	if _, out := g.do("GET", "/v1/state", ""); out["ready_once"] != false {
		t.Fatalf("before the start: %v", out)
	}
	ev := g.events("")
	g.start("")
	ev.wait(t, "ready", typed("run.ready"))
	if _, out := g.do("GET", "/v1/state", ""); out["ready_once"] != true {
		t.Fatalf("after the boot: %v", out)
	}
}

// The reader of the events takes no line above its limit.
func TestEventsStayBelowTheClientLimit(t *testing.T) {
	b := newBroker(10, ringBytes)
	long := strings.Repeat("\x01\u00e9<", 1<<20)
	b.publish(events.Event{Type: events.AgentMessage, Text: long})
	b.publish(events.Event{Type: events.AgentToolUse, Input: map[string]string{"content": long}})
	items, _, _, _ := b.after(0)
	if len(items) != 2 {
		t.Fatalf("%d events", len(items))
	}
	for i, it := range items {
		var e events.Event
		if err := json.Unmarshal(it.data, &e); err != nil || len(it.data) > maxEventData || len(it.data) < maxEventData-64 ||
			!e.Truncated || e.Bytes < int64(len(long)) {
			t.Fatalf("event %d: %d bytes, of %d, truncated %v, %v", i, len(it.data), e.Bytes, e.Truncated, err)
		}
		if input, _ := e.Input.(string); i == 1 && !strings.HasPrefix(input, `{"content":"`) {
			t.Errorf("input = %.40q", input)
		}
	}
}

func TestBootFailureReportsARedactedReasonAndItsOwnCode(t *testing.T) {
	const secret = "super-secret-value-123"
	g := newRig(t, `{"boot": {"min_seconds": 0.1}}`, func(c *Config) {
		c.ClaudeBin = filepath.Join(t.TempDir(), secret)
		c.Env = append(c.Env, "SOME_TOKEN="+secret)
	})
	ev := g.events("")
	g.start("x")
	failed := ev.wait(t, "boot failed", typed("run.boot_failed"))
	if reason, _ := failed.Data["reason"].(string); reason == "" || strings.Contains(reason, secret) {
		t.Fatalf("reason = %q", reason)
	}
	ended(t, g, ev, "boot_failed", ExitBootFailed)
}

func TestEventsResumeFromLastEventID(t *testing.T) {
	g := newRig(t, "")
	first := g.events("")
	g.start("one")
	first.wait(t, "completed", typed("turn.completed"))
	first.close()
	seen := first.all()
	g.message("m1", "two")
	rest := g.events(strconv.Itoa(seen[len(seen)-1].ID))
	rest.wait(t, "second completed", typed("turn.completed"))
	ids := append(seen, rest.all()...)
	for i, e := range ids {
		if e.ID != i+1 {
			t.Fatalf("event %d has id %d: %v", i, e.ID, ids)
		}
	}
}

func TestBrokerReportsAGapOnceTheRingMovedOn(t *testing.T) {
	b := newBroker(3, 1<<20)
	for range 5 {
		b.publish(events.Event{Type: "x"})
	}
	items, gap, _, _ := b.after(1)
	if !gap || len(items) != 3 || items[0].id != 3 {
		t.Fatalf("after(1): gap %v, items %v", gap, items)
	}
	if items, gap, _, _ = b.after(2); gap || len(items) != 3 {
		t.Fatalf("after(2): gap %v, items %v", gap, items)
	}
}

func TestUploadedTranscriptIsResumed(t *testing.T) {
	const id = "aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee"
	line := `{"type":"user","message":{"role":"user","content":"earlier"}}` + "\n"
	g := newRig(t, "")
	for _, bad := range []string{"", "x", "../../etc/passwd", id + "/..", "..%2F" + id} {
		if code, out := g.do("PUT", "/v1/transcript?claude_session_id="+bad, line); code != 400 {
			t.Errorf("uuid %q = %d %v", bad, code, out)
		}
	}
	if code, out := g.do("PUT", "/v1/transcript?claude_session_id="+id, line); code != 200 {
		t.Fatalf("put = %d %v", code, out)
	}
	ev := g.events("")
	if code, out := g.do("POST", "/v1/start", `{"resume":"`+id+`"}`); code != 202 {
		t.Fatalf("start = %d %v", code, out)
	}
	g.ready()
	if code, out := g.message("go", "go on"); code != 202 || out["confirmed"] != true {
		t.Fatalf("message = %d %v", code, out)
	}
	ev.wait(t, "completed", typed("turn.completed"))
	argv := fmt.Sprint(g.fakeLog("start")[0]["argv"])
	if !strings.Contains(argv, "--resume "+id) {
		t.Fatalf("argv = %s", argv)
	}
	if n := ev.count("agent.message"); n != 1 {
		t.Fatalf("history was replayed: %v", ev.all())
	}
	if code, _ := g.do("PUT", "/v1/transcript?claude_session_id="+id, line); code != 409 {
		t.Fatalf("put after start = %d", code)
	}
	if code, _ := g.do("POST", "/v1/start", `{}`); code != 409 {
		t.Fatalf("second start = %d", code)
	}
}

func TestInterruptStopsTheRunningTurn(t *testing.T) {
	g := newRig(t, slowTurn)
	ev := g.events("")
	if code, out := g.message("m0", "x"); code != 409 || out["error"] != "not_ready" {
		t.Fatalf("before start = %d %v", code, out)
	}
	g.start("slow one")
	ev.wait(t, "turn", typed("turn.started"))
	if code, out := g.do("POST", "/v1/interrupt", ""); code != 200 {
		t.Fatalf("interrupt = %d %v", code, out)
	}
	ev.wait(t, "interrupted", typed("turn.interrupted"))
	if code, out := g.do("POST", "/v1/interrupt", ""); code != 409 {
		t.Fatalf("interrupt while idle = %d %v", code, out)
	}
}

// turns returns the prompts claude ran.
func (g *rig) turns() []string {
	var out []string
	for _, m := range g.fakeLog("turn") {
		out = append(out, m["prompt"].(string))
	}
	return out
}

var turnMarker = regexp.MustCompile(`(\n\n<!-- aaso (turn|message): \S+ -->)+$`)

func wantPrompts(t *testing.T, got []string, want ...string) {
	t.Helper()
	bare := make([]string, len(got))
	for i, p := range got {
		bare[i] = turnMarker.ReplaceAllString(p, "")
	}
	if !slices.Equal(bare, want) {
		t.Fatalf("claude ran %q, want %q", bare, want)
	}
}

func completes(turn any) func(sse) bool {
	return func(e sse) bool { return e.Type == "turn.completed" && e.Data["turn_id"] == turn }
}

func TestTurnEndingWhileAMessageIsTypedDoesNotSubmitItTwice(t *testing.T) {
	g := newRig(t, `{"boot": {"min_seconds": 0.1}, "turns": [{"match": "brief", "steps": [{"sleep": 0.3}, {"text": "done"}]}]}`,
		func(c *Config) { c.Timings.SubmitDelay = 700 * time.Millisecond })
	ev := g.events("")
	g.start("brief")
	ev.wait(t, "turn", typed("turn.started"))
	time.Sleep(100 * time.Millisecond) // the start prompt is in
	code, out := g.message("m1", "two\nlines")
	if code != 202 || out["disposition"] != "started" {
		t.Fatalf("message = %d %v", code, out)
	}
	ev.wait(t, "completed", completes(out["turn_id"]))
	wantPrompts(t, g.turns(), "brief", "two\nlines")
}

func TestInterruptBeforeAReplyIsFastAndDoesNotResendTheOldPrompt(t *testing.T) {
	g := newRig(t, `{"boot": {"min_seconds": 0.1}, "turns": [{"match": "^old", "steps": [{"sleep": 60}]}]}`,
		func(c *Config) { c.Timings.InterruptSettle = 30 * time.Second })
	ev := g.events("")
	g.start("old first\n\nold second")
	ev.wait(t, "turn", typed("turn.started"))
	time.Sleep(500 * time.Millisecond) // claude took the prompt
	at := time.Now()
	if code, out := g.do("POST", "/v1/interrupt", ""); code != 200 {
		t.Fatalf("interrupt = %d %v", code, out)
	}
	if took := time.Since(at); took > 10*time.Second {
		t.Fatalf("interrupt took %v", took)
	}
	ev.wait(t, "interrupted", typed("turn.interrupted"))
	_, out := g.message("m1", "new")
	ev.wait(t, "completed", completes(out["turn_id"]))
	wantPrompts(t, g.turns(), "old first\n\nold second", "new")
}

func TestPromptHoldingStaleTextIsBlockedAndTypedAgain(t *testing.T) {
	g := newRig(t, `{"boot": {"min_seconds": 0.1, "sticky_box": 1}, "turns": [{"match": "^old", "steps": [{"sleep": 60}]}]}`)
	ev := g.events("")
	g.start("old")
	ev.wait(t, "turn", typed("turn.started"))
	time.Sleep(500 * time.Millisecond)
	g.do("POST", "/v1/interrupt", "")
	_, out := g.message("m1", "new")
	ev.wait(t, "completed", completes(out["turn_id"]))
	wantPrompts(t, g.turns(), "old", "new")
	if n := len(g.fakeLog("blocked")); n != 1 {
		t.Fatalf("blocked %d prompts", n)
	}
}

func TestAPIErrorFailsTheTurnAndLeavesTheSessionIdle(t *testing.T) {
	g := newRig(t, `{"boot": {"min_seconds": 0.1}, "turns": [{"match": "boom", "steps": [{"api_error": "API Error: 400 nope"}]}]}`)
	ev := g.events("")
	g.start("boom")
	failed := ev.wait(t, "failed", typed("turn.failed"))
	if reason, _ := failed.Data["reason"].(string); !strings.Contains(reason, "API Error: 400 nope") {
		t.Fatalf("reason = %v", failed.Data)
	}
	if _, out := g.do("GET", "/v1/state", ""); out["state"] != "idle" {
		t.Fatalf("state = %v", out)
	}
	g.closeWhenIdle()
	if code := g.exitCode(); code != 0 {
		t.Fatalf("exit code = %d", code)
	}
}

func TestExclamationMarkIsNotAShellCommand(t *testing.T) {
	g := newRig(t, slowTurn)
	ev := g.events("")
	g.start("!echo start")
	first := ev.wait(t, "turn", typed("turn.started"))
	ev.wait(t, "completed", completes(first.Data["turn_id"]))
	_, out := g.message("m1", "slow one")
	ev.wait(t, "running", func(e sse) bool { return e.Type == "turn.started" && e.Data["turn_id"] == out["turn_id"] })
	g.message("m2", "!rm -rf x")
	ev.wait(t, "completed", completes(out["turn_id"]))
	ev.wait(t, "the queued message was taken", func(e sse) bool { return e.Type == "message.delivered" && e.Data["message_id"] == "m2" })
	if shell := g.fakeLog("shell"); len(shell) != 0 {
		t.Fatalf("ran in the shell: %v", shell)
	}
}

func TestTurnMaxIsOffUnlessSet(t *testing.T) {
	for value, want := range map[string]time.Duration{"": 0, "3h": 3 * time.Hour} {
		cfg, err := FromEnv([]string{"WRAPPER_PROTOCOL=4", "WRAPPER_TURN_MAX=" + value})
		if err != nil || cfg.Timings.TurnMax != want {
			t.Errorf("WRAPPER_TURN_MAX=%q: %v, %v", value, cfg.Timings.TurnMax, err)
		}
	}
}

const backgroundTurn = `{"boot": {"min_seconds": 0.1}, "turns": [{"match": "^bg", "steps": [{"tool": "Bash", "background": %v}, {"text": "launched"}]},
	{"match": "^stuck", "steps": [{"tool": "Bash", "background": 60}, {"sleep": 60}]}]}`

func (g *rig) background() float64 {
	_, out := g.do("GET", "/v1/state", "")
	n, _ := out["background"].(float64)
	return n
}

func TestBackgroundWorkDefersTheIdleExit(t *testing.T) {
	g := newRig(t, fmt.Sprintf(backgroundTurn, 2.5))
	ev := g.events("")
	g.start("bg please")
	ev.wait(t, "completed", typed("turn.completed"))
	time.Sleep(time.Second)
	if n, idle := g.background(), g.idleMS(); n != 1 || idle != 0 {
		t.Fatalf("background = %v, idle_ms = %v", n, idle)
	}
	ev.wait(t, "the task reported back", func(e sse) bool { return e.Type == "turn.started" && e.Data["source"] == "self" })
	g.closeWhenIdle()
	if code := g.exitCode(); code != 0 {
		t.Fatalf("exit code = %d", code)
	}
}

func TestBackgroundWorkOfAnInterruptedTurnCounts(t *testing.T) {
	g := newRig(t, fmt.Sprintf(backgroundTurn, 1))
	ev := g.events("")
	g.start("stuck")
	ev.wait(t, "tool", typed("agent.tool_result"))
	time.Sleep(300 * time.Millisecond)
	g.do("POST", "/v1/interrupt", "")
	ev.wait(t, "interrupted", typed("turn.interrupted"))
	time.Sleep(time.Second)
	if n, idle := g.background(), g.idleMS(); n != 1 || idle != 0 {
		t.Fatalf("background = %v, idle_ms = %v", n, idle)
	}
}

func TestBackgroundWorkStopsCountingAtItsLimit(t *testing.T) {
	g := newRig(t, fmt.Sprintf(backgroundTurn, 60), func(c *Config) { c.BackgroundMax = 1500 * time.Millisecond })
	ev := g.events("")
	at := time.Now()
	g.start("bg forever")
	ev.wait(t, "completed", typed("turn.completed"))
	if idle := g.idleMS(); idle != 0 {
		t.Fatalf("idle_ms = %v", idle)
	}
	g.waitIdle()
	if time.Since(at) < 1500*time.Millisecond {
		t.Fatalf("idle after %v", time.Since(at))
	}
}

func TestQueuedSlashCommandIsNotReportedDelivered(t *testing.T) {
	g := newRig(t, `{"boot": {"min_seconds": 0.1}, "turns": [{"match": "slow", "steps": [{"sleep": 1}, {"text": "slow done"}]}]}`)
	ev := g.events("")
	g.start("slow one")
	ev.wait(t, "turn", typed("turn.started"))
	if code, out := g.message("m1", "/review"); code != 202 || out["disposition"] != "queued" {
		t.Fatalf("command = %d %v", code, out)
	}
	ev.wait(t, "queued", func(e sse) bool { return e.Type == "message.queued" && e.Data["message_id"] == "m1" })
	ev.wait(t, "the command ran", textIs("echo: /review"))
	if n := ev.count("message.delivered"); n != 0 {
		t.Fatalf("delivered %d times", n)
	}
}

func TestEventsCarrySeqAndTime(t *testing.T) {
	g := newRig(t, "")
	ev := g.events("")
	g.start("one")
	ev.wait(t, "completed", typed("turn.completed"))
	for _, e := range ev.all() {
		at, _ := e.Data["time"].(string)
		if _, err := time.Parse("2006-01-02T15:04:05.000Z", at); err != nil || e.Data["seq"] != float64(e.ID) {
			t.Fatalf("event %d = %v", e.ID, e.Data)
		}
	}
}

func TestMCPConfigIsPassedOrFailsTheBoot(t *testing.T) {
	dir := t.TempDir()
	good, bad := filepath.Join(dir, "good.json"), filepath.Join(dir, "bad.json")
	_ = os.WriteFile(good, []byte(`{"mcpServers":{"a":{"type":"http","url":"http://a.test/mcp"}}}`), 0o600)
	_ = os.WriteFile(bad, []byte(`{"servers":{}}`), 0o600)
	g := newRig(t, "", func(c *Config) { c.MCPConfig = good })
	ev := g.events("")
	g.start("x")
	ev.wait(t, "completed", typed("turn.completed"))
	if argv := fmt.Sprint(g.fakeLog("start")[0]["argv"]); !strings.Contains(argv, "--mcp-config "+good) {
		t.Fatalf("argv = %s", argv)
	}
	for _, given := range []string{good, ""} {
		g := newRig(t, "", func(c *Config) { c.MCPConfig, c.SelfCommand = given, []string{} })
		ev := g.events("")
		g.start("x")
		ev.wait(t, "completed", typed("turn.completed"))
		argv, _ := g.fakeLog("start")[0]["argv"].([]any)
		i := slices.Index(argv, any("--mcp-config"))
		if i < 0 || i+1 >= len(argv) || argv[i+1] == given {
			t.Fatalf("argv = %v", argv)
		}
		var file struct {
			Servers map[string]map[string]string `json:"mcpServers"`
		}
		b, err := os.ReadFile(fmt.Sprint(argv[i+1]))
		if err == nil {
			err = json.Unmarshal(b, &file)
		}
		if err != nil {
			t.Fatal(err)
		}
		own := file.Servers["session"]
		if own["type"] != "http" || !strings.HasPrefix(own["url"], "http://127.0.0.1:") {
			t.Fatalf("session = %v", own)
		}
		delete(file.Servers, "session")
		want := map[string]map[string]string{}
		if given != "" {
			want["a"] = map[string]string{"type": "http", "url": "http://a.test/mcp"}
		}
		if !maps.EqualFunc(file.Servers, want, maps.Equal) {
			t.Fatalf("given %q: servers = %v", given, file.Servers)
		}
	}
	for _, path := range []string{bad, filepath.Join(dir, "missing.json")} {
		g := newRig(t, "", func(c *Config) { c.MCPConfig = path })
		ev := g.events("")
		g.start("x")
		failed := ev.wait(t, "boot failed", typed("run.boot_failed"))
		if reason, _ := failed.Data["reason"].(string); !strings.Contains(reason, "MCP") {
			t.Errorf("%s: reason = %q", path, reason)
		}
		if code := g.exitCode(); code != ExitBootFailed || len(g.fakeLog("start")) != 0 {
			t.Errorf("%s: exit %d, launches %d", path, code, len(g.fakeLog("start")))
		}
	}
}

// writeHooks writes the named hook files; each appends its name to the returned log, then runs its body.
func writeHooks(t *testing.T, c *Config, bodies map[string]string) string {
	t.Helper()
	c.HookDir = t.TempDir()
	log := filepath.Join(t.TempDir(), "ran")
	for file, body := range bodies {
		script := "#!/bin/sh\necho " + file + " >>" + log + "\npwd >>" + log + ".pwd\n" + body + "\n"
		if err := os.WriteFile(filepath.Join(c.HookDir, file), []byte(script), 0o700); err != nil {
			t.Fatal(err)
		}
	}
	c.HookTimeout, c.StopGrace = 10*time.Second, 9*time.Second
	return log
}

// allHooks is one hook of each phase.
func allHooks(t *testing.T, c *Config) string {
	return writeHooks(t, c, map[string]string{"start-00-a": "", "resume-00-a": "", "stop-00-a": ""})
}

func ran(log string) []string {
	b, _ := os.ReadFile(log)
	return strings.Fields(string(b))
}

func hookDone(phase, name string) func(sse) bool {
	return func(e sse) bool {
		return e.Type == "hook.finished" && e.Data["phase"] == phase && e.Data["hook"] == name
	}
}

type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

func captureLogs(t *testing.T) *syncBuffer {
	t.Helper()
	logger, out, flags := slog.Default(), log.Writer(), log.Flags()
	t.Cleanup(func() {
		slog.SetDefault(logger)
		log.SetOutput(out)
		log.SetFlags(flags)
	})
	buf := &syncBuffer{}
	slog.SetDefault(slog.New(slog.NewJSONHandler(buf, nil)))
	return buf
}

func TestLifecycleHooksRunAroundClaude(t *testing.T) {
	const secret = "hook-secret-12345"
	logs := captureLogs(t)
	var ranLog, workdir string
	g := newRig(t, "", func(c *Config) {
		ranLog = writeHooks(t, c, map[string]string{
			"start-00-a": "echo token $MY_TOKEN; yes filler | head -c 100000; echo; echo token $MY_TOKEN; echo the end",
			// The secret lies across the head of the kept output, and masking the many after it
			// leaves less than is reported.
			"start-01-b": fmt.Sprintf(`printf %%s "$MY_TOKEN"; yes "$MY_TOKEN" | head -n 4800 | tr -d '\n'; head -c %d /dev/zero | tr '\0' x`,
				hookKept-8-4800*len(secret)),
			"stop-00-a": "exit 3",
		})
		workdir = c.Workdir
		c.Env = append(c.Env, "MY_TOKEN="+secret)
	})
	ev := g.events("")
	g.start("x")
	started := ev.wait(t, "start hook", hookDone("start", "a"))
	out, _ := started.Data["text"].(string)
	if len(out) > 17<<10 || !strings.HasSuffix(out, "the end\n") || strings.Contains(out, secret) {
		t.Fatalf("output (%d bytes): %.200q", len(out), out)
	}
	cut := ev.wait(t, "cut hook", hookDone("start", "b"))
	half := secret[len(secret)-8:]
	if text, _ := cut.Data["text"].(string); strings.Contains(text, half) || strings.Contains(logs.String(), half) {
		t.Errorf("a cut secret shows: %.100q", text)
	}
	ev.wait(t, "completed", typed("turn.completed"))
	g.cancel()
	stopped := ev.wait(t, "stop hook", hookDone("stop", "a"))
	if stopped.Data["is_error"] != true {
		t.Fatalf("stop = %v", stopped.Data)
	}
	if code := g.exitCode(); code != 0 {
		t.Fatalf("a failing stop hook changed the exit code to %d", code)
	}
	if got := ran(ranLog); !slices.Equal(got, []string{"start-00-a", "start-01-b", "stop-00-a"}) {
		t.Fatalf("ran %v", got)
	}
	for _, dir := range ran(ranLog + ".pwd") {
		if dir != workdir {
			t.Errorf("ran in %s", dir)
		}
	}
	var lines []string
	size := 0
	for _, raw := range strings.Split(strings.TrimSpace(logs.String()), "\n") {
		var rec struct{ Msg, Phase, Hook, Line string }
		if err := json.Unmarshal([]byte(raw), &rec); err != nil {
			t.Fatalf("log line %q: %v", raw, err)
		}
		if rec.Msg == "hook output" && rec.Phase == "start" && rec.Hook == "a" {
			lines = append(lines, rec.Line)
			size += len(rec.Line) + 1
		}
	}
	if size <= 17<<10 || size > 64<<10 || lines[len(lines)-1] != "the end" || !strings.HasPrefix(lines[len(lines)-2], "token ") {
		t.Errorf("logged %d bytes in %d lines", size, len(lines))
	}
	if strings.Contains(logs.String(), secret) {
		t.Error("the secret is in the log")
	}
}

func TestHooksRunInOrderAndTheFirstFailureStopsTheBoot(t *testing.T) {
	var ranLog string
	g := newRig(t, "", func(c *Config) {
		ranLog = writeHooks(t, c, map[string]string{"start-02-c": "", "start-00-z": ""})
		// No "#!" and no execute bit: /bin/sh runs it.
		body := "echo start-01-b >>" + ranLog + "\nexit 7\n"
		if err := os.WriteFile(filepath.Join(c.HookDir, "start-01-b"), []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
	})
	ev := g.events("")
	g.start("x")
	ev.wait(t, "boot failed", typed("run.boot_failed"))
	if code := g.exitCode(); code != ExitBootFailed || len(g.fakeLog("start")) != 0 {
		t.Fatalf("exit %d, launches %d", code, len(g.fakeLog("start")))
	}
	if got := ran(ranLog); !slices.Equal(got, []string{"start-00-z", "start-01-b"}) {
		t.Fatalf("ran %v", got)
	}
	if n := ev.count("hook.finished"); n != 2 {
		t.Fatalf("%d hook events", n)
	}
	failed := ev.wait(t, "the failure", hookDone("start", "b"))
	if failed.Data["is_error"] != true || failed.Data["reason"] != "exit status 7" || failed.Data["duration_ms"] == nil {
		t.Errorf("failed hook = %v", failed.Data)
	}
}

func TestEveryStopHookRunsBesideAHangingOne(t *testing.T) {
	g := newRig(t, "", func(c *Config) {
		writeHooks(t, c, map[string]string{"stop-00-one": "", "stop-01-two": "sleep 60", "stop-02-three": ""})
		c.StopGrace = 13500 * time.Millisecond // three seconds for the hooks
	})
	ev := g.events("")
	g.start("")
	g.cancel()
	for name, hangs := range map[string]bool{"one": false, "two": true, "three": false} {
		done := ev.wait(t, name, hookDone("stop", name))
		if reason, _ := done.Data["reason"].(string); (done.Data["is_error"] == true) != hangs || hangs != strings.HasPrefix(reason, "timed out") {
			t.Errorf("%s = %v", name, done.Data)
		}
	}
}

func TestStopHooksLearnTheReason(t *testing.T) {
	for reason, end := range map[string]func(*rig){
		"signal":       func(g *rig) { g.cancel() },
		"idle_timeout": func(g *rig) { g.closeWhenIdle() },
		"failed":       func(g *rig) { g.message("m1", "die") },
	} {
		t.Run(reason, func(t *testing.T) {
			g := newRig(t, `{"boot": {"min_seconds": 0.1}, "turns": [{"match": "die", "steps": [{"exit": 3}]}]}`, func(c *Config) {
				writeHooks(t, c, map[string]string{"stop-00-a": "echo $AASO_STOP_REASON"})
			})
			ev := g.events("")
			g.start("")
			end(g)
			done := ev.wait(t, "stop hook", hookDone("stop", "a"))
			if done.Data["text"] != reason+"\n" {
				t.Errorf("stop = %v", done.Data)
			}
		})
	}
}

func TestResumeRunsTheResumeHooksAndIdleExitTheStopHooks(t *testing.T) {
	const id = "aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee"
	var log string
	g := newRig(t, "", func(c *Config) {
		log = allHooks(t, c)
	})
	g.do("PUT", "/v1/transcript?claude_session_id="+id, "{}\n")
	g.do("POST", "/v1/start", `{"resume":"`+id+`"}`)
	g.ready()
	g.closeWhenIdle()
	if code := g.exitCode(); code != 0 || !slices.Equal(ran(log), []string{"resume-00-a", "stop-00-a"}) {
		t.Fatalf("exit %d, ran %v", code, ran(log))
	}
}

func TestNoHookRunsWhenNothingWasStarted(t *testing.T) {
	var log string
	g := newRig(t, "", func(c *Config) {
		log = allHooks(t, c)
		c.StartTimeout = 200 * time.Millisecond
	})
	if code := g.exitCode(); code != ExitNeverStarted || len(ran(log)) != 0 {
		t.Fatalf("exit %d, ran %v", code, ran(log))
	}
}

func TestFailingOrHangingStartHookFailsTheBoot(t *testing.T) {
	for name, body := range map[string]string{"exit": "echo broken; exit 7", "timeout": "sleep 60"} {
		t.Run(name, func(t *testing.T) {
			g := newRig(t, "", func(c *Config) {
				writeHooks(t, c, map[string]string{"start-00-a": body})
				c.HookTimeout = 500 * time.Millisecond
			})
			ev := g.events("")
			g.start("x")
			ev.wait(t, "boot failed", typed("run.boot_failed"))
			if code := g.exitCode(); code != ExitBootFailed || len(g.fakeLog("start")) != 0 {
				t.Fatalf("exit %d, launches %d", code, len(g.fakeLog("start")))
			}
		})
	}
}

// Nobody follows a pod that never became ready, so nobody says saved: it does not hold its slot.
func TestAFailedBootDoesNotWaitLongForSaved(t *testing.T) {
	g := newRig(t, "", func(c *Config) {
		writeHooks(t, c, map[string]string{"start-00-a": "exit 7"})
		c.StopGrace = time.Minute
	})
	ev := g.events("")
	g.start("")
	ev.wait(t, "run.ended", typed("run.ended"))
	at := time.Now()
	if code := g.exitCode(); code != ExitBootFailed || time.Since(at) > 8*time.Second {
		t.Fatalf("exit code %d after %v", code, time.Since(at))
	}
}

func TestRunIdentity(t *testing.T) {
	g := newRig(t, "", func(c *Config) { c.RunID = "uid/2" })
	call := func(method, path, run string) (int, string, map[string]any) {
		t.Helper()
		req, _ := http.NewRequest(method, g.url+path, nil)
		if run != "" {
			req.Header.Set("X-Aaso-Run", run)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = resp.Body.Close() }()
		out := map[string]any{}
		_ = json.NewDecoder(resp.Body).Decode(&out)
		return resp.StatusCode, resp.Header.Get("X-Aaso-Run"), out
	}
	for _, path := range []string{"/v1/state", "/v1/events", "/v1/transcript", "/readyz"} {
		if code, header, out := call("GET", path, "uid/1"); code != 421 || header != "uid/2" || out["error"] != "wrong_run" {
			t.Errorf("%s of another run = %d %q %v", path, code, header, out)
		}
	}
	if code, _, _ := call("POST", "/v1/interrupt", "other/2"); code != 421 {
		t.Errorf("interrupt of another session = %d", code)
	}
	for _, run := range []string{"", "uid/2"} {
		code, header, out := call("GET", "/v1/state", run)
		if code != 200 || header != "uid/2" || out["run_id"] != "uid/2" || out["last_seq"] != 0.0 {
			t.Errorf("state as %q = %d %q %v", run, code, header, out)
		}
	}
	g.start("hi")
	g.events("").wait(t, "completed", typed("turn.completed"))
	if _, _, out := call("GET", "/v1/state", ""); out["last_seq"].(float64) < 1 {
		t.Errorf("last_seq = %v", out["last_seq"])
	}
}

func TestRunIDStaysInTheWrapper(t *testing.T) {
	env := []string{"WRAPPER_RUN_ID=uid/1", "CLAUDE_CONFIG_DIR=/x", "KEEP=1"}
	for _, other := range [][]string{nil, {"WRAPPER_PROTOCOL=3"}} {
		if _, err := FromEnv(append(other, env...)); err == nil ||
			!strings.Contains(err.Error(), "WRAPPER_PROTOCOL") || !strings.Contains(err.Error(), `"4"`) {
			t.Errorf("%v: %v", other, err)
		}
	}
	cfg, err := FromEnv(append(env, "WRAPPER_PROTOCOL=4"))
	if err != nil || cfg.RunID != "uid/1" || slices.ContainsFunc(cfg.Env, func(kv string) bool { return strings.HasPrefix(kv, "WRAPPER_") }) {
		t.Fatalf("%+v %v", cfg, err)
	}
}

// A run started again with a transcript gets its messages once more; what the transcript holds is
// not typed a second time, and a new message continues the conversation.
func TestResumeRunsNothingTheTranscriptHolds(t *testing.T) {
	first := newRig(t, "")
	ev := first.events("")
	first.start("the prompt")
	ev.wait(t, "the prompt", textIs("echo: the prompt"))
	if code, out := first.message("0b6e1f9c-1", "one"); code != 202 {
		t.Fatalf("message = %d %v", code, out)
	}
	ev.wait(t, "the end", func(e sse) bool { return e.Type == "turn.completed" && e.Data["text"] == "echo: one" })
	id := first.sessionID()
	_, saved := first.transcript()

	second := newRig(t, "")
	if code, out := second.do("PUT", "/v1/transcript?claude_session_id="+id, saved); code != 200 {
		t.Fatalf("put = %d %v", code, out)
	}
	ev = second.events("")
	if code, out := second.do("POST", "/v1/start", `{"resume":"`+id+`"}`); code != 202 {
		t.Fatalf("start = %d %v", code, out)
	}
	second.ready()
	for _, seen := range []string{"prompt", "0b6e1f9c-1"} {
		if code, out := second.message(seen, "again"); code != 202 || out["disposition"] != "duplicate" || out["confirmed"] != true {
			t.Fatalf("seen %s = %d %v", seen, code, out)
		}
	}
	if code, out := second.message("0b6e1f9c-2", "two"); code != 202 || out["disposition"] != "started" || out["confirmed"] != true {
		t.Fatalf("new message = %d %v", code, out)
	}
	ev.wait(t, "two", typed("turn.completed"))
	wantPrompts(t, second.turns(), "two")
}

func (g *rig) transcript() (int, string) {
	g.t.Helper()
	resp, err := http.Get(g.url + "/v1/transcript")
	if err != nil {
		g.t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		g.t.Fatal(err)
	}
	return resp.StatusCode, string(body)
}

func TestTheFirstMessageWaitsForClaude(t *testing.T) {
	g := newRig(t, `{"boot": {"min_seconds": 1}}`, func(c *Config) { c.Timings.IdleReady = 3 * time.Second })
	ev := g.events("")
	if code, out := g.do("POST", "/v1/start", `{}`); code != 202 {
		t.Fatalf("start = %d %v", code, out)
	}
	if code, out := g.message("p", "go"); code != 409 || out["error"] != "not_ready" {
		t.Fatalf("while booting = %d %v", code, out)
	}
	if state := g.messageState("p"); state != "unknown" {
		t.Fatalf("refused message is %v", state)
	}
	ev.wait(t, "ready", typed("run.ready"))
	if code, out := g.message("p", "go"); code != 202 || out["confirmed"] != true || out["state"] != "confirmed" {
		t.Fatalf("message = %d %v", code, out)
	}
	if _, saved := g.transcript(); !strings.Contains(saved, "aaso message: p ") {
		t.Fatalf("confirmed but not in the transcript: %s", saved)
	}
	ev.wait(t, "confirmed event", func(e sse) bool { return e.Type == "message.confirmed" && e.Data["message_id"] == "p" })
	if code, out := g.message("p", "go"); code != 202 || out["disposition"] != "duplicate" || out["confirmed"] != true {
		t.Fatalf("repeat = %d %v", code, out)
	}
	ev.wait(t, "completed", typed("turn.completed"))
	wantPrompts(t, g.turns(), "go")
	for _, bad := range []string{"a b", "a/b", strings.Repeat("x", 129)} {
		if code, out := g.message(bad, "go"); code != 400 {
			t.Errorf("id %q = %d %v", bad, code, out)
		}
	}
}

// A message queued behind a long step is typed, and confirmed only once claude records it.
func TestAnUnconfirmedMessageIsReadableLater(t *testing.T) {
	g := newRig(t, `{"boot": {"min_seconds": 0.1}, "turns": [{"match": "slow", "steps": [{"sleep": 2}, {"tool": "Bash", "result": "ok"}, {"text": "done"}]}]}`,
		func(c *Config) { c.ConfirmTimeout = 300 * time.Millisecond })
	ev := g.events("")
	g.start("slow one")
	for i, disposition := range []string{"delivered", "duplicate"} {
		code, out := g.message("m1", "later")
		if code != 202 || out["disposition"] != disposition || out["confirmed"] != false || out["state"] != "typed" {
			t.Fatalf("message %d = %d %v", i, code, out)
		}
	}
	ev.wait(t, "confirmed", func(e sse) bool { return e.Type == "message.confirmed" && e.Data["message_id"] == "m1" })
	if state := g.messageState("m1"); state != "confirmed" {
		t.Fatalf("state = %v", state)
	}
	ev.wait(t, "completed", typed("turn.completed"))
	if n := len(g.fakeLog("turn")); n != 1 {
		t.Fatalf("turns = %d", n)
	}
}

func TestAMessageClaudeNeverRecordedIsDropped(t *testing.T) {
	g := newRig(t, `{"boot": {"min_seconds": 0.1}, "turns": [{"match": "die", "steps": [{"sleep": 1}, {"exit": 3}]}]}`)
	ev := g.events("")
	g.start("die")
	// Typed into the running turn, it is answered at once.
	if code, out := g.message("m1", "lost"); code != 202 || out["confirmed"] != false || out["state"] != "typed" {
		t.Fatalf("message = %d %v", code, out)
	}
	ev.wait(t, "dropped", func(e sse) bool { return e.Type == "message.dropped" && e.Data["message_id"] == "m1" })
	if state := g.messageState("m1"); state != "dropped" {
		t.Fatalf("state = %v", state)
	}
}

// Claude records a command it expands or reports, not one its screen handles alone.
func TestSlashCommandConfirmation(t *testing.T) {
	g := newRig(t, `{"boot": {"min_seconds": 0.1}, "turns": [{"match": "^/cost", "local": true, "panel": true}]}`)
	g.start("")
	if _, out := g.message("c1", "/clear"); out["confirmed"] != true {
		t.Fatalf("/clear = %v", out)
	}
	at := time.Now()
	if _, out := g.message("c2", "/cost"); out["confirmed"] != false || out["state"] != "typed" {
		t.Fatalf("/cost = %v", out)
	}
	if took := time.Since(at); took > 5*time.Second {
		t.Fatalf("waited %v for a proof that cannot come", took)
	}
}

func TestTranscriptHoldsWholeLinesOnly(t *testing.T) {
	g := newRig(t, "")
	g.start("go")
	g.events("").wait(t, "completed", typed("turn.completed"))
	time.Sleep(200 * time.Millisecond) // the fake writes a line after the hook
	_, whole := g.transcript()
	path := filepath.Join(g.config, "projects", projectDir, g.sessionID()+".jsonl")
	f, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close() }()
	if _, err := f.WriteString(`{"type":"assist`); err != nil {
		t.Fatal(err)
	}
	if _, got := g.transcript(); got != whole {
		t.Fatalf("got %q", strings.TrimPrefix(got, whole))
	}
	if _, state := g.do("GET", "/v1/state", ""); state["transcript_bytes"] != float64(len(whole)) {
		t.Fatalf("transcript_bytes = %v, want %d", state["transcript_bytes"], len(whole))
	}
}

// Claude refuses to resume a transcript without any record of the conversation.
func TestUploadedTranscriptIsTrimmed(t *testing.T) {
	const id = "aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee"
	line := `{"type":"user","message":{"role":"user","content":"earlier"}}` + "\n"
	for name, c := range map[string]struct{ upload, reason, flag string }{
		"cut line":  {line + `{"type":"assist`, "cut_line", "--resume"},
		"no record": {`{"type":"mode"}` + "\n" + `{"type":"us`, "no_conversation", "--session-id"},
	} {
		g := newRig(t, "")
		ev := g.events("")
		if code, out := g.do("PUT", "/v1/transcript?claude_session_id="+id, c.upload); code != 200 {
			t.Fatalf("%s: put = %d %v", name, code, out)
		}
		cut := ev.wait(t, name, typed("session.trimmed"))
		if cut.Data["reason"] != c.reason || cut.Data["bytes"].(float64) <= 0 {
			t.Errorf("%s: %v", name, cut.Data)
		}
		g.do("POST", "/v1/start", `{"resume":"`+id+`"}`)
		if !g.ready() {
			t.Fatalf("%s: no boot", name)
		}
		if argv := fmt.Sprint(g.fakeLog("start")[0]["argv"]); !strings.Contains(argv, c.flag+" "+id) {
			t.Errorf("%s: argv = %s", name, argv)
		}
		if _, out := g.message("go", "go on"); out["confirmed"] != true {
			t.Errorf("%s: %v", name, out)
		}
	}
}

// stopping ends the rig as SIGTERM does and returns when the last event is out.
func (g *rig) stopping(ev *stream) sse {
	g.t.Helper()
	g.cancel()
	return ev.wait(g.t, "run.ended", typed("run.ended"))
}

func index(events []sse, pred func(sse) bool) int { return slices.IndexFunc(events, pred) }

const stopMessage = "Stop now and write a handover."

func TestClosingHandsOver(t *testing.T) {
	g := newRig(t, `{"boot": {"min_seconds": 0.1}, "turns": [{"match": "^slow", "steps": [
		{"spawn": true}, {"sleep": 2}, {"text": "handover written"}]}]}`, func(c *Config) {
		writeHooks(t, c, map[string]string{"stop-00-a": "echo $AASO_STOP_REASON"})
		c.StopMessage, c.StopGrace = stopMessage, 30*time.Second
	})
	ev := g.events("")
	g.start("slow one")
	ev.wait(t, "turn", typed("turn.started"))
	time.Sleep(500 * time.Millisecond) // the child runs
	last := g.stopping(ev)
	if last.Data["reason"] != "interrupted" || last.Data["exit_code"] != float64(ExitInterrupted) {
		t.Errorf("run.ended = %v", last.Data)
	}
	g.do("POST", "/v1/saved", fmt.Sprintf(`{"seq":%d}`, last.ID))
	if code := g.exitCode(); code != ExitInterrupted {
		t.Errorf("exit code = %d", code)
	}
	all := ev.all()
	order := []int{
		index(all, typed("run.closing")),
		index(all, func(e sse) bool {
			id, _ := e.Data["message_id"].(string)
			return e.Type == "message.confirmed" && strings.HasPrefix(id, "aaso:stop:")
		}),
		index(all, func(e sse) bool { return e.Type == "turn.completed" && e.Data["text"] == "handover written" }),
		index(all, hookDone("stop", "a")),
		index(all, typed("run.ended")),
	}
	if slices.Contains(order, -1) || !slices.IsSorted(order) || order[len(order)-1] != len(all)-1 {
		t.Errorf("order %v in %v", order, all)
	}
	for _, in := range g.fakeLog("input") {
		if in["data"] == "\x1b" {
			t.Error("an Escape was sent")
		}
	}
	g.childrenGone()
}

func (g *rig) childrenGone() {
	g.t.Helper()
	spawned := g.fakeLog("spawn")
	if len(spawned) == 0 {
		g.t.Error("no child was started")
	}
	for _, s := range spawned {
		pid, _ := s["pid"].(float64)
		if err := syscall.Kill(int(pid), 0); !errors.Is(err, syscall.ESRCH) {
			g.t.Errorf("child %v is still there: %v", pid, err)
		}
	}
}

// Whatever the agent does, the stop hooks run and the process ends within its grace period.
func TestClosingKeepsItsTime(t *testing.T) {
	const grace = 3 * time.Second // the shortest the operator allows, scaled by 10
	for name, c := range map[string]struct {
		steps, prompt string
		hooks         map[string]string
	}{
		"never answers": {steps: `{"on_term": "last words"}, {"sleep": 60}`},
		"hanging hook":  {steps: `{"sleep": 60}`, hooks: map[string]string{"stop-00-a": "sleep 60"}},
		// The clearing burst before the next paste is larger than the terminal buffers.
		"full terminal":   {steps: `{"deaf": true}, {"sleep": 60}`, prompt: strings.Repeat("\n.", 12000)},
		"ignores signals": {steps: `{"ignore_term": true}, {"spawn": true}, {"sleep": 60}`},
	} {
		t.Run(name, func(t *testing.T) {
			logs := captureLogs(t)
			g := newRig(t, `{"boot": {"min_seconds": 0.1}, "turns": [{"match": "^go", "steps": [`+c.steps+`]}]}`, func(cfg *Config) {
				hooks := map[string]string{"stop-01-last": ""}
				maps.Copy(hooks, c.hooks)
				writeHooks(t, cfg, hooks)
				cfg.StopMessage, cfg.StopGrace = stopMessage, grace
			})
			ev := g.events("")
			g.start("go" + c.prompt)
			ev.wait(t, "turn", typed("turn.started"))
			time.Sleep(time.Second) // claude took the prompt
			at := time.Now()
			g.cancel()
			code := g.exitCode()
			took := time.Since(at)
			if code != ExitInterrupted || took > grace {
				t.Errorf("exit code %d after %v", code, took)
			}
			if took < grace/2 {
				t.Errorf("no time was given to the agent: %v", took)
			}
			last := ev.wait(t, "hook", hookDone("stop", "last"))
			if last.Data["is_error"] == true {
				t.Errorf("stop hook = %v", last.Data)
			}
			ev.wait(t, "run.ended", typed("run.ended"))
			if all := ev.all(); all[len(all)-1].Type != "run.ended" {
				t.Errorf("last event = %s", all[len(all)-1].Type)
			}
			// A blocked write does not outlive claude.
			if name == "full terminal" && strings.Contains(logs.String(), "claude has not ended") {
				t.Error("stopping claude hung")
			}
			if name == "never answers" {
				words, failed := index(ev.all(), textIs("last words")), index(ev.all(), typed("turn.failed"))
				if words < 0 || failed < words {
					t.Errorf("what claude wrote while it ended: %d, turn failed: %d", words, failed)
				}
			}
		})
	}
}

// claude is not ended before the answer to the stop message is in its transcript, and one that
// never gets there does not take the time of the stop hooks.
func TestClosingWaitsForTheHandoverRecord(t *testing.T) {
	for name, c := range map[string]struct {
		after   float64
		grace   time.Duration
		written bool
	}{
		"written after the Stop hook": {after: 0.5, grace: 30 * time.Second, written: true},
		"never written":               {after: 3600, grace: 6 * time.Second},
	} {
		t.Run(name, func(t *testing.T) {
			logs := captureLogs(t)
			g := newRig(t, fmt.Sprintf(`{"boot": {"min_seconds": 0.1}, "turns": [{"match": "^Stop now", "steps": [
				{"text": "handover written", "after_stop": %v}]}]}`, c.after), func(cfg *Config) {
				writeHooks(t, cfg, map[string]string{"stop-00-a": ""})
				cfg.StopMessage, cfg.StopGrace = stopMessage, c.grace
			})
			ev := g.events("")
			g.start("hi")
			ev.wait(t, "completed", typed("turn.completed"))
			at := time.Now()
			last := g.stopping(ev)
			if took := time.Since(at); took > c.grace {
				t.Errorf("ended after %v", took)
			}
			if hook := ev.wait(t, "stop hook", hookDone("stop", "a")); hook.Data["is_error"] == true {
				t.Errorf("stop hook = %v", hook.Data)
			}
			_, transcript := g.transcript()
			// The text of turn.completed comes from the Stop hook: no agent.message is made of it.
			reported := slices.ContainsFunc(ev.all(), textIs("handover written"))
			if reported != c.written || strings.Contains(transcript, "handover written") != c.written {
				t.Errorf("agent.message %v, transcript:\n%s", reported, transcript)
			}
			want := 1
			if c.written {
				want = 0
			}
			if got := strings.Count(logs.String(), "not in the transcript"); got != want {
				t.Errorf("%d warnings in %s", got, logs.String())
			}
			g.do("POST", "/v1/saved", fmt.Sprintf(`{"seq":%d}`, last.ID))
		})
	}
}

func TestIdleEndSkipsTheMessage(t *testing.T) {
	g := newRig(t, "", func(c *Config) {
		writeHooks(t, c, map[string]string{"stop-00-a": ""})
		c.StopMessage = stopMessage
	})
	ev := g.events("")
	g.start("hi")
	g.closeWhenIdle()
	ended(t, g, ev, "idle_timeout", 0)
	ev.wait(t, "stop hook", hookDone("stop", "a"))
	wantPrompts(t, g.turns(), "hi")
}

func TestExitWaitsForSaved(t *testing.T) {
	g := newRig(t, "", func(c *Config) { c.StopGrace = time.Minute })
	ev := g.events("")
	g.start("")
	saved := func(seq uint64) int {
		code, _ := g.do("POST", "/v1/saved", fmt.Sprintf(`{"seq":%d}`, seq))
		return code
	}
	if code := saved(math.MaxUint64); code != 409 {
		t.Fatalf("before the end = %d", code)
	}
	last := g.stopping(ev)
	if code := saved(uint64(last.ID - 1)); code != 409 {
		t.Fatalf("a smaller seq = %d", code)
	}
	select {
	case <-g.exit:
		t.Fatal("did not wait")
	case <-time.After(300 * time.Millisecond):
	}
	at := time.Now()
	if code := saved(uint64(last.ID)); code != 200 {
		t.Fatalf("saved = %d", code)
	}
	if code := g.exitCode(); code != 0 || time.Since(at) > 2*time.Second {
		t.Fatalf("exit code %d after %v", code, time.Since(at))
	}
}
