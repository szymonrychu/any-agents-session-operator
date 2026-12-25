package pty

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode/utf8"
)

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

func sh(t *testing.T, script string, opts Options) (*Process, *Ring) {
	t.Helper()
	ring := NewRing(0)
	opts.Argv = []string{"sh", "-c", script}
	opts.Ring = ring
	p, err := Start(opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { p.Close(time.Second) })
	return p, ring
}

func TestStartSetsWindowSize(t *testing.T) {
	_, ring := sh(t, "stty size", Options{})
	waitFor(t, "stty output", func() bool { return ring.Contains("50 200") })
}

func TestStartGivesControllingTerminal(t *testing.T) {
	_, ring := sh(t, "echo viatty > /dev/tty && echo done-ctty", Options{})
	waitFor(t, "tty write", func() bool { return ring.Contains("viatty") && ring.Contains("done-ctty") })
}

func TestOnExitReportsCode(t *testing.T) {
	codes := make(chan int, 1)
	p, _ := sh(t, "exit 3", Options{OnExit: func(c int) { codes <- c }})
	select {
	case c := <-codes:
		if c != 3 {
			t.Fatalf("code = %d", c)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("no exit callback")
	}
	<-p.Done()
	if p.Alive() {
		t.Fatal("still alive")
	}
	if err := p.Write([]byte("x")); err == nil {
		t.Fatal("write after exit must fail")
	}
}

// echoer runs cat in raw mode: every byte written to the PTY comes back, with its arrival time.
type echoer struct {
	mu   sync.Mutex
	got  []chunk
	proc *Process
}

type chunk struct {
	at   time.Time
	data []byte
}

func newEcho(t *testing.T, opts Options) *echoer {
	t.Helper()
	e := &echoer{}
	opts.OnOutput = func(b []byte) {
		e.mu.Lock()
		e.got = append(e.got, chunk{time.Now(), append([]byte(nil), b...)})
		e.mu.Unlock()
	}
	p, _ := sh(t, "stty raw -echo; echo READY; exec cat", opts)
	e.proc = p
	waitFor(t, "READY", func() bool { return bytes.Contains(e.all(), []byte("READY")) })
	return e
}

func (e *echoer) all() []byte {
	e.mu.Lock()
	defer e.mu.Unlock()
	var b []byte
	for _, c := range e.got {
		b = append(b, c.data...)
	}
	return b
}

// arrival is when the n-th occurrence of needle finished arriving.
func (e *echoer) arrival(needle string) (time.Time, bool) {
	e.mu.Lock()
	defer e.mu.Unlock()
	var acc []byte
	for _, c := range e.got {
		acc = append(acc, c.data...)
		if bytes.Contains(acc, []byte(needle)) {
			return c.at, true
		}
	}
	return time.Time{}, false
}

func TestSendPromptPastesThenSubmitsAfterDelay(t *testing.T) {
	e := newEcho(t, Options{SubmitDelay: 300 * time.Millisecond})
	ok, err := e.proc.SendPrompt("hi \x1b[201~there", "\r", nil)
	if err != nil || !ok {
		t.Fatalf("ok=%v err=%v", ok, err)
	}
	waitFor(t, "echo of CR", func() bool { return bytes.HasSuffix(e.all(), []byte("\x1b[201~\r")) })
	if got := string(e.all()); !strings.Contains(got, "\x1b[200~hi [201~there\x1b[201~\r") {
		t.Fatalf("echo = %q (ESC must be removed from the paste)", got)
	}
	pasteAt, _ := e.arrival("\x1b[200~hi [201~there\x1b[201~")
	crAt, _ := e.arrival("there\x1b[201~\r")
	if crAt.Sub(pasteAt) < 150*time.Millisecond {
		t.Fatalf("CR arrived %v after the paste, want the submit delay", crAt.Sub(pasteAt))
	}
}

// A bare CR starts a line in the input box too: the kill burst has to cover it.
func TestCountLinesCountsCR(t *testing.T) {
	if got := countLines("a\rb\r\nc\nd"); got != 4 {
		t.Fatalf("countLines = %d, want 4", got)
	}
}

func TestPieces(t *testing.T) {
	text := "/compact " + strings.Repeat("a\u0105\U0001F642", 400) + strings.Repeat("x\r\n", 5) + "\n\n\r\nend\n\n\n"
	got := pieces(text)
	if joined := strings.Join(got, ""); joined != text {
		t.Fatalf("joined = %q", joined)
	}
	for i, p := range got {
		breaks := strings.Count(p, "\n") + strings.Count(p, "\r")
		if !utf8.ValidString(p) || utf8.RuneCountInString(p) > 400 || breaks > 2 {
			t.Errorf("piece %d = %q", i, p)
		}
		if i > 0 && strings.HasSuffix(got[i-1], "\r") && strings.HasPrefix(p, "\n") {
			t.Errorf("piece %d splits a CR LF", i)
		}
	}
}

func TestSendPromptClearsWhatARefusedPromptLeft(t *testing.T) {
	e := newEcho(t, Options{SubmitDelay: 50 * time.Millisecond, ClearGap: 20 * time.Millisecond})
	calls := 0
	ok, err := e.proc.SendPrompt("first", "\r", func() bool { calls++; return calls == 1 })
	if err != nil || ok {
		t.Fatalf("ok=%v err=%v, want refused", ok, err)
	}
	if bytes.Contains(e.all(), []byte("first\x1b[201~\r")) {
		t.Fatal("a refused prompt must not be submitted")
	}
	ok, err = e.proc.SendPrompt("second", "\x1b[13;5u", nil)
	if err != nil || !ok {
		t.Fatalf("ok=%v err=%v", ok, err)
	}
	waitFor(t, "second prompt", func() bool { return bytes.Contains(e.all(), []byte("second\x1b[201~\x1b[13;5u")) })
	if !bytes.Contains(e.all(), []byte(KeyKillLine+"\x1b[200~second")) {
		t.Fatalf("echo = %q, want ctrl+u before the paste", e.all())
	}
}

func TestSendPromptGuardRefusedBeforePasteWritesNothing(t *testing.T) {
	e := newEcho(t, Options{SubmitDelay: 10 * time.Millisecond})
	ok, err := e.proc.SendPrompt("nope", "\r", func() bool { return false })
	if err != nil || ok {
		t.Fatalf("ok=%v err=%v", ok, err)
	}
	time.Sleep(100 * time.Millisecond)
	if bytes.Contains(e.all(), []byte("nope")) {
		t.Fatal("nothing must be written")
	}
}

func TestEscapeKeepsSpacing(t *testing.T) {
	e := newEcho(t, Options{EscSpacing: 200 * time.Millisecond})
	var returned []time.Time // Escape blocks until the spacing passed: its own returns are the clock
	for i := 0; i < 2; i++ {
		if ok, err := e.proc.Escape(nil); err != nil || !ok {
			t.Fatalf("ok=%v err=%v", ok, err)
		}
		returned = append(returned, time.Now())
	}
	waitFor(t, "two escapes", func() bool { return bytes.Count(e.all(), []byte("\x1b")) == 2 })
	if gap := returned[1].Sub(returned[0]); gap < 190*time.Millisecond {
		t.Fatalf("escapes %v apart, want at least the spacing", gap)
	}
}

func TestCloseEscalatesToKill(t *testing.T) {
	p, ring := sh(t, `trap "" TERM; echo trapped; while :; do sleep 1; done`, Options{})
	waitFor(t, "trap installed", func() bool { return ring.Contains("trapped") })
	start := time.Now()
	p.Close(300 * time.Millisecond)
	if p.Alive() {
		t.Fatal("process survived Close")
	}
	if d := time.Since(start); d < 250*time.Millisecond || d > 5*time.Second {
		t.Fatalf("Close took %v, want about the grace period", d)
	}
	p.Close(time.Second) // idempotent
	if err := p.Write([]byte("x")); err == nil {
		t.Fatal("write after close must fail")
	}
}

func TestCloseTerminatesWholeGroup(t *testing.T) {
	p, ring := sh(t, `sleep 300 & echo child=$!; wait`, Options{})
	waitFor(t, "child pid", func() bool { return strings.Contains(ring.Text(), "child=") })
	m := regexp.MustCompile(`child=(\d+)`).FindStringSubmatch(ring.Text())
	p.Close(time.Second)
	// A killed orphan may linger as a zombie when pid 1 does not reap; that is dead.
	waitFor(t, "child gone", func() bool {
		b, err := os.ReadFile("/proc/" + m[1] + "/stat")
		return err != nil || strings.Contains(string(b), ") Z")
	})
}

// gone reports whether pid no longer runs (missing or a zombie awaiting its reaper).
func gone(pid int) bool {
	b, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", pid))
	if err != nil {
		return true
	}
	i := bytes.LastIndexByte(b, ')')
	return i >= 0 && i+2 < len(b) && b[i+2] == 'Z'
}

func TestLeftoverGroupMembersAreKilledWhenLeaderExits(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("needs waitid")
	}
	pidFile := filepath.Join(t.TempDir(), "child.pid")
	p, _ := sh(t, "sleep 300 & echo $! > "+pidFile+"; exit 0", Options{})
	select {
	case <-p.Done():
	case <-time.After(10 * time.Second):
		t.Fatal("leader did not exit")
	}
	var pid int
	waitFor(t, "child pid file", func() bool {
		b, err := os.ReadFile(pidFile)
		if err != nil {
			return false
		}
		pid, err = strconv.Atoi(strings.TrimSpace(string(b)))
		return err == nil
	})
	waitFor(t, "child killed", func() bool { return gone(pid) })
}
