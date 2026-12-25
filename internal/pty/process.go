package pty

import (
	"errors"
	"os"
	"os/exec"
	"strings"
	"sync"
	"syscall"
	"time"
	"unicode/utf8"

	creack "github.com/creack/pty"
)

// Keys sent to the interactive TUI.
const (
	KeyEnter     = "\r"
	KeyCtrlEnter = "\x1b[13;5u" // CSI-u Ctrl+Enter: claude's send-now key
	KeyDown      = "\x1b[B"
	KeyEsc       = "\x1b"
	KeyKillLine  = "\x1b[117;5u" // CSI-u Ctrl+U: claude deletes the input line before the cursor
)

const (
	pasteStart = "\x1b[200~"
	pasteEnd   = "\x1b[201~"
	readSize   = 32 * 1024

	// The kill-line burst before a paste covers what these last pastes may have left in the box.
	recentPastes = 8
	maxKills     = 20000
	wrapRunes    = 80 // well under the window width, so wrapped lines are never undercounted

	// Claude Code marks a paste of more than 800 UTF-16 units or 2 line breaks as pasted content
	// and runs no slash command in it. Recheck both limits at a Claude Code version bump.
	pieceRunes  = 400 // at most 800 UTF-16 units
	pieceBreaks = 2
)

// ErrClosed is returned by writes after the process exited or was closed.
var ErrClosed = errors.New("pty: process closed")

// Options configure Start.
type Options struct {
	Argv []string
	Env  []string // nil inherits the current environment
	Dir  string
	// Rows and Cols default to 50 x 200.
	Rows, Cols uint16
	// Ring receives all output; a new 64 KiB Ring is made when nil.
	Ring *Ring
	// OnOutput is called, in order, from the reader goroutine with each chunk.
	OnOutput func([]byte)
	// OnExit is called once after the child exited and its output was drained. The code is -1
	// when the child was killed by a signal.
	OnExit func(code int)
	// SubmitDelay is the pause between a paste and its submit key (default 400ms); the key must
	// arrive in a later read than the paste end or the TUI takes it as a newline.
	SubmitDelay time.Duration
	// ClearGap is the pause after clearing the input box before the paste (default 250ms).
	ClearGap time.Duration
	// EscSpacing is the minimum gap between two ESCs (default 1s): two ESCs at an empty prompt
	// open the rewind menu.
	EscSpacing time.Duration
	// Split says which texts SendPrompt pastes in pieces small enough not to be marked as pasted
	// content; nil and false keep the text one paste.
	Split func(text string) bool
}

// Process is one child under a PTY with its own session and controlling terminal.
type Process struct {
	opts Options
	cmd  *exec.Cmd
	ptmx *os.File
	ring *Ring

	writeMu sync.Mutex // one prompt (clear, paste, pause, key) at a time
	pastes  []int      // line counts of the latest pastes
	lastEsc time.Time

	sigMu  sync.Mutex // orders signalGroup against the reap
	reaped bool       // the child was waited for: its pid may be reused

	stateMu  sync.Mutex
	closed   bool
	exited   bool
	exitCode int

	readDone chan struct{}
	done     chan struct{}
	closing  chan struct{}
	closeSet sync.Once
}

// Start runs argv under a new PTY.
func Start(opts Options) (*Process, error) {
	if len(opts.Argv) == 0 {
		return nil, errors.New("pty: empty argv")
	}
	if opts.Rows == 0 {
		opts.Rows = 50
	}
	if opts.Cols == 0 {
		opts.Cols = 200
	}
	if opts.SubmitDelay == 0 {
		opts.SubmitDelay = 400 * time.Millisecond
	}
	if opts.ClearGap == 0 {
		opts.ClearGap = 250 * time.Millisecond
	}
	if opts.EscSpacing == 0 {
		opts.EscSpacing = time.Second
	}
	if opts.Ring == nil {
		opts.Ring = NewRing(DefaultRingSize)
	}
	cmd := exec.Command(opts.Argv[0], opts.Argv[1:]...)
	cmd.Dir = opts.Dir
	cmd.Env = opts.Env
	ptmx, err := creack.StartWithAttrs(cmd,
		&creack.Winsize{Rows: opts.Rows, Cols: opts.Cols},
		&syscall.SysProcAttr{Setsid: true, Setctty: true})
	if err != nil {
		return nil, err
	}
	p := &Process{
		opts: opts, cmd: cmd, ptmx: ptmx, ring: opts.Ring,
		readDone: make(chan struct{}), done: make(chan struct{}), closing: make(chan struct{}),
	}
	go p.readLoop()
	go p.waitLoop()
	return p, nil
}

func (p *Process) readLoop() {
	defer close(p.readDone)
	buf := make([]byte, readSize)
	for {
		n, err := p.ptmx.Read(buf)
		if n > 0 {
			chunk := append([]byte(nil), buf[:n]...)
			p.ring.Append(chunk)
			if p.opts.OnOutput != nil {
				p.opts.OnOutput(chunk)
			}
		}
		if err != nil { // EIO: every slave fd is closed, the normal PTY EOF
			return
		}
	}
}

func (p *Process) waitLoop() {
	// While the leader is a zombie its pid, hence the group id, cannot be reused: kill what the
	// group left behind (a tool's children) before reaping. The reap then holds sigMu so no
	// signal races it. Without waitid (non-Linux, an error) the wait runs unlocked and only the
	// flag is set under the lock: the pid-reuse window is accepted rather than blocking Close.
	if waitExited(p.Pid()) {
		p.signalGroup(syscall.SIGKILL)
		p.sigMu.Lock()
		_ = p.cmd.Wait()
		p.reaped = true
		p.sigMu.Unlock()
	} else {
		_ = p.cmd.Wait()
		p.sigMu.Lock()
		p.reaped = true
		p.sigMu.Unlock()
	}
	code := p.cmd.ProcessState.ExitCode()
	// Drain what the child said last; a grandchild holding the slave must not hold us up.
	select {
	case <-p.readDone:
	case <-time.After(500 * time.Millisecond):
	}
	p.stateMu.Lock()
	p.exited, p.exitCode = true, code
	p.stateMu.Unlock()
	if p.opts.OnExit != nil {
		p.opts.OnExit(code)
	}
	close(p.done)
}

// Pid is the child's process id (also its process group id).
func (p *Process) Pid() int { return p.cmd.Process.Pid }

// Ring is the output ring this process feeds.
func (p *Process) Ring() *Ring { return p.ring }

// Done is closed once the child exited and OnExit returned.
func (p *Process) Done() <-chan struct{} { return p.done }

// Alive reports whether the child is still running.
func (p *Process) Alive() bool {
	p.stateMu.Lock()
	defer p.stateMu.Unlock()
	return !p.exited
}

// ExitCode is the child's exit code, valid once Done is closed.
func (p *Process) ExitCode() int {
	p.stateMu.Lock()
	defer p.stateMu.Unlock()
	return p.exitCode
}

// Resize sets the window size.
func (p *Process) Resize(rows, cols uint16) error {
	return creack.Setsize(p.ptmx, &creack.Winsize{Rows: rows, Cols: cols})
}

func (p *Process) writable() bool {
	p.stateMu.Lock()
	defer p.stateMu.Unlock()
	return !p.closed && !p.exited
}

func (p *Process) writeLocked(data []byte) error {
	if !p.writable() {
		return ErrClosed
	}
	// The write blocks while the child reads nothing, and closing the master does not end it, nor
	// does the child's exit. It is left behind then.
	written := make(chan error, 1)
	go func() {
		_, err := p.ptmx.Write(data)
		written <- err
	}()
	select {
	case err := <-written:
		if err != nil {
			return errors.Join(ErrClosed, err)
		}
		return nil
	case <-p.closing:
	case <-p.done:
	}
	return ErrClosed
}

// sleep waits d, or returns false when the process is closing.
func (p *Process) sleep(d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return true
	case <-p.closing:
		return false
	case <-p.done:
		return false
	}
}

// Write sends raw bytes (keys) to the child, serialised with prompts.
func (p *Process) Write(data []byte) error {
	p.writeMu.Lock()
	defer p.writeMu.Unlock()
	return p.writeLocked(data)
}

// SendPrompt empties the input box and pastes text as one bracketed paste, or as several in one
// write when Options.Split says so (ESC removed so the text cannot end a paste early), waits the
// submit delay and then writes the submit key (KeyEnter or KeyCtrlEnter), all under one lock hold
// so no other writer can interleave. guard, when not nil, is checked under the lock before the
// paste and again before the key; SendPrompt then returns false and writes nothing more.
//
// The box may hold text of an earlier prompt: a paste that was never submitted, or a prompt
// claude put back after an interrupt. ctrl+l does not clear it and one ctrl+u removes only one
// line, so every paste is preceded by more ctrl+u than the latest pastes have lines.
func (p *Process) SendPrompt(text, submit string, guard func() bool) (bool, error) {
	p.writeMu.Lock()
	defer p.writeMu.Unlock()
	if guard != nil && !guard() {
		return false, nil
	}
	lines := 0
	for _, n := range p.pastes {
		lines += n
	}
	if err := p.writeLocked([]byte(strings.Repeat(KeyKillLine, min(2*lines+10, maxKills)))); err != nil {
		return false, err
	}
	if !p.sleep(p.opts.ClearGap) {
		return false, ErrClosed
	}
	p.pastes = append(p.pastes, countLines(text))
	p.pastes = p.pastes[max(0, len(p.pastes)-recentPastes):]
	parts := []string{removeESC(text)}
	if p.opts.Split != nil && p.opts.Split(text) {
		parts = pieces(parts[0])
	}
	paste := pasteStart + strings.Join(parts, pasteEnd+pasteStart) + pasteEnd
	if err := p.writeLocked([]byte(paste)); err != nil {
		return false, err
	}
	if !p.sleep(p.opts.SubmitDelay) {
		return false, ErrClosed
	}
	if guard != nil && !guard() {
		return false, nil
	}
	if err := p.writeLocked([]byte(submit)); err != nil {
		return false, err
	}
	return true, nil
}

// pieces cuts text into parts of at most pieceRunes runes and pieceBreaks line breaks, never
// inside a CR LF pair.
func pieces(text string) []string {
	var out []string
	start, runes, breaks := 0, 0, 0
	for i := 0; i < len(text); {
		r, size := utf8.DecodeRuneInString(text[i:])
		n, br := 1, 0
		switch {
		case strings.HasPrefix(text[i:], "\r\n"):
			size, n, br = 2, 2, 2
		case r == '\n' || r == '\r':
			br = 1
		}
		if runes+n > pieceRunes || breaks+br > pieceBreaks {
			out = append(out, text[start:i])
			start, runes, breaks = i, 0, 0
		}
		runes, breaks = runes+n, breaks+br
		i += size
	}
	return append(out, text[start:])
}

// countLines bounds the lines text takes in the input box.
func countLines(text string) int {
	n := 0
	text = strings.ReplaceAll(strings.ReplaceAll(text, "\r\n", "\n"), "\r", "\n")
	for _, line := range strings.Split(text, "\n") {
		n += 1 + utf8.RuneCountInString(line)/wrapRunes
	}
	return n
}

func removeESC(s string) string {
	out := make([]byte, 0, len(s))
	for i := 0; i < len(s); i++ {
		if s[i] != 0x1b {
			out = append(out, s[i])
		}
	}
	return string(out)
}

// Escape sends one ESC, at least EscSpacing after the previous one. guard, when not nil, is
// checked under the lock after the wait; false means nothing was written.
func (p *Process) Escape(guard func() bool) (bool, error) {
	p.writeMu.Lock()
	defer p.writeMu.Unlock()
	if wait := p.opts.EscSpacing - time.Since(p.lastEsc); wait > 0 && !p.lastEsc.IsZero() {
		if !p.sleep(wait) {
			return false, ErrClosed
		}
	}
	if guard != nil && !guard() {
		return false, nil
	}
	if err := p.writeLocked([]byte(KeyEsc)); err != nil {
		return false, err
	}
	p.lastEsc = time.Now()
	return true, nil
}

// signalGroup signals the child's process group unless the child was reaped (waitLoop kills the group once
// the leader exited, before it reaps it): its pid (and so the
// group id) may be reused by then.
func (p *Process) signalGroup(sig syscall.Signal) {
	p.sigMu.Lock()
	defer p.sigMu.Unlock()
	if p.reaped {
		return
	}
	_ = syscall.Kill(-p.Pid(), sig)
}

// Close stops the child: SIGTERM to its process group, closes the master, then SIGKILL to the
// group once grace ran out (neither when the child is already reaped). It returns once the child
// is reaped.
// Idempotent and safe to call concurrently.
func (p *Process) Close(grace time.Duration) {
	p.closeSet.Do(func() {
		p.stateMu.Lock()
		p.closed = true
		p.stateMu.Unlock()
		close(p.closing)
		p.signalGroup(syscall.SIGTERM)
		_ = p.ptmx.Close()
	})
	select {
	case <-p.done:
	case <-time.After(grace):
	}
	p.signalGroup(syscall.SIGKILL) // stragglers of the group; ESRCH when it is gone
	select {
	case <-p.done:
	case <-time.After(2 * time.Second):
	}
}
