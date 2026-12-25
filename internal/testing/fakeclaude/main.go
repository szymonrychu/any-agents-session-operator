// Command fakeclaude is a scripted stand-in for the interactive claude TUI, used by the PTY and
// session tests. It needs a TTY, prints a banner, answers boot dialogs (Down then CR), shows the
// "? for shortcuts" footer, takes bracketed pastes submitted by a CR in a later read, honours ESC
// as an interrupt, queues input typed while busy, calls the http and command hooks of its --settings file and
// writes a transcript JSONL.
//
// The input box behaves like claude 2.1.357: ctrl+l leaves it alone, ctrl+u (CSI-u) deletes one
// line, a long pasted slash command is marked as pasted content and does not run, an ESC before
// any reply or a prompt blocked by its hook puts the prompt back into it, text starting with "!"
// runs in the shell without UserPromptSubmit, and a message queued while busy runs
// UserPromptSubmit at once, behind a "!" only when the command is over.
//
// A "!" text writes no record while it runs ("seconds" of its turn), then both records of the
// command, and is answered like any turn. With "quiet" (respondToBashCommands false) a caveat
// comes first and no answer and no Stop follow. ESC while it runs leaves no record and no hook,
// and the text goes back into the box.
//
// Environment:
//
//	CLAUDE_CONFIG_DIR             config root; transcripts go to projects/<dir>/<session>.jsonl
//	CLAUDE_CODE_PROJECT_DIR_NAME  transcript project dir name (default "workdir")
//	FAKE_CLAUDE_SCENARIO          scenario JSON, a file path or inline JSON
//	FAKE_CLAUDE_LOG               file receiving one JSON line per launch, input chunk, hook, turn
//
// Scenario:
//
//	{"boot": {"dialogs": ["bypass","trust","auto"], "min_seconds": 0.3, "no_footer": false,
//	          "no_session_start": false, "status": {...}},
//	 "turns": [{"match": "regex", "no_stop": false, "ignore_esc": 0, "drop_queue": false, "steps": [...]}]}
//
// "/clear" starts a new conversation (SessionStart hook, source clear) and runs no other hook.
// "/compact", unless a turn matches it, runs the SessionStart hook (source compact) and then
// records the summary and the command.
// "status" in boot, and the step of that name, run the statusLine command of --settings with that
// JSON on stdin, and do nothing without one.
// A turn with "local" only prints, and without "panel" records the command and its output; one
// with "self" is followed by a turn nobody typed.
//
// Steps (first turn whose regex matches the prompt runs; default: reply "echo: <prompt>"):
//
//	{"text": s, "after_stop": seconds}  the record is written that long after the Stop hook returned
//	{"text": s}  {"thinking": s}  {"sleep": seconds}  {"print": raw screen text}  {"exit": code}
//	{"call": name, "input": {...}}  tools/call of the MCP server "session" of --mcp-config
//	{"await_input": true}  holds the turn until a message was typed into it
//	{"tool": name, "input": {...}, "result": s, "sleep": seconds, "fail": bool, "permission": bool,
//	 "echo_input": bool}
//	{"tool": ..., "persisted": s}  s goes to tool-results/<id>.txt, which the record names
//	                               (an mcp__ tool: only the text of the result does; $FILE in s)
//	{"status": {...}, "after_stop": seconds}  the status line runs, that long after the Stop hook
//	{"write": {"file": f, "lines": [s]}}  appended to <session dir>/f, a .json file is replaced
//	{"spawn": true}  a child in its own process group, killed when SIGTERM ends the fake
//	{"on_term": s}   replied when SIGTERM ends the fake
//	{"ignore_term": true}  SIGTERM and the loss of the terminal do not end it
//	{"deaf": true}   the terminal is not read any more, so writes to it block
//
// A tool step runs its tool without a permission hook.
//
// "--version" prints FAKE_CLAUDE_VERSION (default "9.9.9 (Claude Code)") and exits.
//
// A tool step with "permission" draws the permission prompt and waits for
// CR or 1 (run the tool) or ESC (interrupt). Text typed while busy is queued and written to the
// transcript as a queued_command attachment at the next tool boundary; Ctrl+Enter (send now)
// delivers it at once, also in the middle of a sleep. Text still queued when the turn ends runs as
// a turn of its own, also after an interrupt.
package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
	"unicode/utf16"

	"golang.org/x/sys/unix"
)

const (
	pasteStart = "\x1b[200~"
	pasteEnd   = "\x1b[201~"
	keyDown    = "\x1b[B"
	keyCtrlEnt = "\x1b[13;5u"
	keyCtrlU   = "\x1b[117;5u"
	footerText = "? for shortcuts"
)

type step struct {
	Text *string `json:"text"`
	// Context is the input tokens of the answers from this step on, until a compaction.
	Context int `json:"context"`
	// AwaitInput holds the turn until a message is queued.
	AwaitInput bool `json:"await_input"`
	// AfterStop writes the record of Text, or runs the status line of Status, that many seconds
	// after the Stop hook has returned.
	AfterStop float64  `json:"after_stop"`
	Thinking  *string  `json:"thinking"`
	Sleep     *float64 `json:"sleep"`
	Print     *string  `json:"print"`
	Exit      *int     `json:"exit"`
	APIError  *string  `json:"api_error"` // the turn ends with StopFailure, not Stop
	// Background makes a tool step a background task running for that many seconds. It is listed
	// in every Stop hook until then, and reports back with a task notification.
	Background float64 `json:"background"`
	Tool       string  `json:"tool"`
	// Call runs that tool of the MCP server "session" of --mcp-config, with Input.
	Call       string         `json:"call"`
	Input      map[string]any `json:"input"`
	Result     string         `json:"result"`
	Fail       bool           `json:"fail"`
	Permission bool           `json:"permission"`
	Spawn      bool           `json:"spawn"`
	OnTerm     string         `json:"on_term"`
	IgnoreTerm bool           `json:"ignore_term"`
	Deaf       bool           `json:"deaf"`
	Persisted  string         `json:"persisted"`
	Write      *writeSpec     `json:"write"`
	Status     map[string]any `json:"status"`
}

type writeSpec struct {
	File  string   `json:"file"`
	Lines []string `json:"lines"`
}

type turnSpec struct {
	Match     string `json:"match"`
	Steps     []step `json:"steps"`
	NoStop    bool   `json:"no_stop"`
	IgnoreEsc int    `json:"ignore_esc"`
	// DropQueue discards the text still queued when the turn ends instead of running it.
	DropQueue bool `json:"drop_queue"`
	// Local is a command handled by the TUI alone: no transcript, no hooks.
	Local bool `json:"local"`
	// Panel leaves a full screen view open that swallows all input until ESC (as /cost does).
	Panel bool `json:"panel"`
	// LateFlush writes the text records that many seconds after they were made, past the Stop
	// hook, as claude's buffered transcript writer does.
	LateFlush float64 `json:"late_flush"`
	// Seconds is how long a "!" command runs; Quiet is one claude does not answer.
	Seconds float64 `json:"seconds"`
	Quiet   bool    `json:"quiet"`
	// Self is a turn claude starts by itself after this one (a background task reporting back).
	Self *selfSpec `json:"self"`
}

type selfSpec struct {
	After  float64 `json:"after"`
	Prompt string  `json:"prompt"`
	// NoHook skips UserPromptSubmit, so only the transcript shows the turn.
	NoHook bool   `json:"no_hook"`
	Steps  []step `json:"steps"`
}

type scenario struct {
	Boot struct {
		Dialogs        []string `json:"dialogs"`
		MinSeconds     *float64 `json:"min_seconds"`
		NoFooter       bool     `json:"no_footer"`
		NoSessionStart bool     `json:"no_session_start"`
		// Status is the document of the status line at session start.
		Status map[string]any `json:"status"`
	} `json:"boot"`
	Turns []turnSpec `json:"turns"`
}

var dialogText = map[string]string{
	"bypass": "WARNING: Claude Code running in Bypass Permissions mode\r\n 1. No, exit\r\n 2. Yes, I accept\r\n",
	"trust":  "Is this a project you created or one you trust?\r\n 1. Yes, I trust this folder\r\n 2. No, exit\r\n",
	"auto":   "Make auto mode your default permission mode?\r\n 1. Yes, switch\r\n 2. No\r\n",
}

type queued struct {
	text string
	now  bool
	hook bool // UserPromptSubmit is still to run: it was typed behind a "!" command
}

type fake struct {
	context     atomic.Int64
	sc          scenario
	sessionID   string
	settings    map[string]any
	transcript  string
	logPath     string
	mcpPath     string
	outMu       sync.Mutex
	logMu       sync.Mutex
	trMu        sync.Mutex
	stateMu     sync.Mutex
	busy        bool
	permWaiting bool
	queue       []queued
	escCh       chan struct{}
	keyCh       chan string
	clears      int
	queuedRun   bool // the next turn was queued and its hook already ran
	shell       bool // a "!" command runs
	tasks       map[string]bool
	boxMu       sync.Mutex
	box         strings.Builder
	panel       atomic.Bool
	wakeCh      chan struct{}
	seq         int

	deaf       atomic.Bool
	termed     atomic.Bool // SIGTERM is handled: the end of the input does not end the fake
	ignoreTerm atomic.Bool
	termOnce   sync.Once
	children   []*exec.Cmd // guarded by stateMu
	lastWords  string      // guarded by stateMu
}

func main() {
	f := &fake{tasks: map[string]bool{}, escCh: make(chan struct{}, 16), keyCh: make(chan string, 16), wakeCh: make(chan struct{}, 16)}
	if err := f.run(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, "fakeclaude:", err)
		os.Exit(2)
	}
}

func (f *fake) run(args []string) error {
	var settingsPath string
	var resumed bool
	f.sessionID = "fake-session"
	for _, a := range args {
		if a == "--version" {
			version := os.Getenv("FAKE_CLAUDE_VERSION")
			if version == "" {
				version = "9.9.9 (Claude Code)"
			}
			fmt.Println(version)
			return nil
		}
	}
	for i := 0; i < len(args); i++ {
		next := func() string {
			if i+1 < len(args) {
				i++
				return args[i]
			}
			return ""
		}
		switch args[i] {
		case "--settings":
			settingsPath = next()
		case "--mcp-config":
			f.mcpPath = next()
		case "--session-id":
			f.sessionID = next()
		case "--resume", "-r":
			f.sessionID, resumed = next(), true
		}
	}
	f.logPath = os.Getenv("FAKE_CLAUDE_LOG")
	termios, err := unix.IoctlGetTermios(0, unix.TCGETS)
	if err != nil {
		fmt.Fprintln(os.Stderr, "fakeclaude: stdin is not a TTY")
		os.Exit(2)
	}
	termios.Iflag &^= unix.IGNBRK | unix.BRKINT | unix.PARMRK | unix.ISTRIP | unix.INLCR | unix.IGNCR | unix.ICRNL | unix.IXON
	termios.Lflag &^= unix.ECHO | unix.ECHONL | unix.ICANON | unix.ISIG | unix.IEXTEN
	termios.Cc[unix.VMIN], termios.Cc[unix.VTIME] = 1, 0
	if err := unix.IoctlSetTermios(0, unix.TCSETS, termios); err != nil {
		return err
	}
	ws, _ := unix.IoctlGetWinsize(0, unix.TIOCGWINSZ)
	cwd, _ := os.Getwd()
	f.log(map[string]any{"event": "start", "argv": args, "cwd": cwd, "env_term": os.Getenv("TERM"),
		"rows": ws.Row, "cols": ws.Col})
	if err := f.load(settingsPath); err != nil {
		return err
	}
	if _, err := os.Stat(f.transcript); resumed && err != nil {
		return fmt.Errorf("no conversation found with session ID: %s", f.sessionID)
	}
	return f.boot()
}

func (f *fake) load(settingsPath string) error {
	if raw := os.Getenv("FAKE_CLAUDE_SCENARIO"); raw != "" {
		if !strings.HasPrefix(strings.TrimSpace(raw), "{") {
			b, err := os.ReadFile(raw)
			if err != nil {
				return err
			}
			raw = string(b)
		}
		if err := json.Unmarshal([]byte(raw), &f.sc); err != nil {
			return fmt.Errorf("scenario: %w", err)
		}
	}
	if settingsPath != "" {
		b, err := os.ReadFile(settingsPath)
		if err != nil {
			return err
		}
		if err := json.Unmarshal(b, &f.settings); err != nil {
			return err
		}
	}
	dir := os.Getenv("CLAUDE_CODE_PROJECT_DIR_NAME")
	if dir == "" {
		dir = "workdir"
	}
	f.transcript = filepath.Join(os.Getenv("CLAUDE_CONFIG_DIR"), "projects", dir, f.sessionID+".jsonl")
	return nil
}

func (f *fake) log(v map[string]any) {
	if f.logPath == "" {
		return
	}
	b, _ := json.Marshal(v)
	f.logMu.Lock()
	defer f.logMu.Unlock()
	if file, err := os.OpenFile(f.logPath, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o600); err == nil {
		_, _ = file.Write(append(b, '\n'))
		_ = file.Close()
	}
}

func (f *fake) emit(s string) {
	f.outMu.Lock()
	defer f.outMu.Unlock()
	_, _ = os.Stdout.WriteString(s)
}

func (f *fake) boot() error {
	in := make(chan string, 64)
	go func() {
		buf := make([]byte, 65536)
		for {
			n, err := os.Stdin.Read(buf)
			if n > 0 {
				chunk := string(buf[:n])
				f.log(map[string]any{"event": "input", "data": chunk})
				in <- chunk
			}
			if err != nil {
				close(in)
				return
			}
			if f.deaf.Load() {
				select {}
			}
		}
	}()
	start := time.Now()
	f.emit("\x1b[1;38;5;208mClaude Code (fake)\x1b[0m\r\n")
	for _, d := range f.sc.Boot.Dialogs {
		f.emit(dialogText[d])
		if c, ok := <-in; !ok || c != keyDown {
			f.emit("exiting\r\n")
			os.Exit(1)
		}
		if c, ok := <-in; !ok || c != "\r" {
			f.emit("exiting\r\n")
			os.Exit(1)
		}
	}
	minBoot := 0.3
	if f.sc.Boot.MinSeconds != nil {
		minBoot = *f.sc.Boot.MinSeconds
	}
	ready := time.After(time.Until(start.Add(time.Duration(minBoot * float64(time.Second)))))
wait:
	for {
		select {
		case <-in:
			f.emit("input before ready\r\n")
			os.Exit(1)
		case <-ready:
			break wait
		}
	}
	if !f.sc.Boot.NoFooter {
		f.emit("\r\n" + footerText + "\r\n")
	}
	if f.sc.Boot.Status != nil {
		f.status(f.sc.Boot.Status)
	}
	if !f.sc.Boot.NoSessionStart { // after the footer: the session may take the hook as ready, so input can follow
		f.hook("SessionStart", map[string]any{"source": "startup"})
	}
	f.inputLoop(in)
	if f.termed.Load() {
		select {}
	}
	return nil
}

// onTerm takes over SIGTERM, and the SIGHUP of the terminal going away.
func (f *fake) onTerm() {
	f.termOnce.Do(func() {
		f.termed.Store(true)
		signals := make(chan os.Signal, 4)
		signal.Notify(signals, syscall.SIGTERM, syscall.SIGHUP)
		go func() {
			for s := range signals {
				if s != syscall.SIGTERM || f.ignoreTerm.Load() {
					continue
				}
				f.stateMu.Lock()
				children, words := f.children, f.lastWords
				f.stateMu.Unlock()
				for _, c := range children {
					_ = c.Process.Kill()
					_ = c.Wait()
				}
				if words != "" {
					f.assistantLine(map[string]any{"type": "text", "text": words})
				}
				os.Exit(143)
			}
		}()
	})
}

func (f *fake) spawn() {
	f.onTerm()
	cmd := exec.Command("sleep", "60")
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if err := cmd.Start(); err != nil {
		f.log(map[string]any{"event": "spawn", "err": err.Error()})
		return
	}
	f.stateMu.Lock()
	f.children = append(f.children, cmd)
	f.stateMu.Unlock()
	f.log(map[string]any{"event": "spawn", "pid": cmd.Process.Pid})
}

// restore puts text back into the input box.
func (f *fake) restore(text string) {
	f.boxMu.Lock()
	defer f.boxMu.Unlock()
	rest := f.box.String()
	f.box.Reset()
	f.box.WriteString(text + rest)
}

func (f *fake) insert(text string) {
	f.boxMu.Lock()
	defer f.boxMu.Unlock()
	f.box.WriteString(text)
}

// paste puts one bracketed paste into the box. Claude 2.1.357 marks a paste of more than 800
// UTF-16 units or 2 line breaks as pasted content, so a slash command in it does not run. The fake
// marks only such a command: other long pastes it records as typed.
func (f *fake) paste(text string) {
	f.boxMu.Lock()
	defer f.boxMu.Unlock()
	lf := strings.ReplaceAll(text, "\r\n", "\n")
	long := len(utf16.Encode([]rune(text))) > 800 || strings.Count(lf, "\n")+strings.Count(lf, "\r") > 2
	if long && strings.HasPrefix(f.box.String()+text, "/") {
		text = "<pasted_content id=\"1\">\n" + text + "\n</pasted_content>"
	}
	f.box.WriteString(text)
}

// killLine deletes back to the start of the line, or the newline when already there.
func (f *fake) killLine() {
	f.boxMu.Lock()
	defer f.boxMu.Unlock()
	text := f.box.String()
	cut := strings.LastIndexByte(text, '\n') + 1
	if cut == len(text) && cut > 0 {
		cut--
	}
	f.box.Reset()
	f.box.WriteString(text[:cut])
}

// inputLoop reads key chunks forever.
func (f *fake) inputLoop(in <-chan string) {
	inPaste, paste := false, ""
	for chunk := range in {
		sawPasteEnd := false
		if f.panel.Load() {
			if chunk == "\x1b" {
				f.panel.Store(false)
			}
			continue
		}
		for i := 0; i < len(chunk); {
			rest := chunk[i:]
			switch {
			case inPaste:
				if j := strings.Index(rest, pasteEnd); j >= 0 {
					f.paste(paste + rest[:j])
					paste = ""
					f.emit("\r\n> " + rest[:j] + "\r\n")
					inPaste, sawPasteEnd = false, true
					i += j + len(pasteEnd)
				} else {
					paste += rest
					i = len(chunk)
				}
			case strings.HasPrefix(rest, pasteStart):
				inPaste = true
				i += len(pasteStart)
			case rest == "\x1b":
				f.key("esc")
				i++
			case strings.HasPrefix(rest, keyCtrlEnt):
				f.submit(true)
				i += len(keyCtrlEnt)
			case strings.HasPrefix(rest, keyCtrlU):
				f.killLine()
				i += len(keyCtrlU)
			case strings.HasPrefix(rest, keyDown):
				i += len(keyDown)
			case rest[0] == '\r':
				if sawPasteEnd {
					f.insert("\n")
				} else {
					f.key("cr")
				}
				i++
			case rest[0] == 0x03:
				f.stateMu.Lock()
				busy := f.busy
				f.stateMu.Unlock()
				if !busy {
					os.Exit(0)
				}
				i++
			case rest[0] == '1':
				f.key("1")
				i++
			default:
				i++
			}
		}
	}
}

func (f *fake) key(k string) {
	f.stateMu.Lock()
	busy, perm := f.busy, f.permWaiting
	f.stateMu.Unlock()
	switch {
	case k == "esc" && busy:
		f.escCh <- struct{}{}
	case perm && (k == "cr" || k == "1"):
		f.keyCh <- k
	case k == "cr":
		f.submit(false)
	}
}

// command reports text claude runs itself, a slash or a shell command.
func command(text string) bool { return strings.HasPrefix(text, "/") || strings.HasPrefix(text, "!") }

// promptHook runs UserPromptSubmit; false when the hook blocked the prompt.
func (f *fake) promptHook(prompt string) bool {
	if f.hook("UserPromptSubmit", map[string]any{"prompt": prompt})["decision"] == "block" {
		f.log(map[string]any{"event": "blocked", "prompt": prompt})
		f.restore(prompt)
		return false
	}
	return true
}

// submit takes the input box: a new turn when idle, a queued message when busy.
func (f *fake) submit(now bool) {
	f.boxMu.Lock()
	text := strings.TrimRight(f.box.String(), " \t\r\n")
	f.box.Reset()
	f.boxMu.Unlock()
	if text == "" {
		return
	}
	f.stateMu.Lock()
	busy, later := f.busy, f.shell && !now
	f.busy = true
	f.stateMu.Unlock()
	if !busy {
		go f.runTurn(text)
		return
	}
	if !later && !command(text) && !f.promptHook(text) {
		return
	}
	f.stateMu.Lock()
	f.queue = append(f.queue, queued{text, now, later})
	f.stateMu.Unlock()
	if now {
		f.wakeCh <- struct{}{}
	}
}

// --- transcript ---

func (f *fake) write(line map[string]any) {
	f.trMu.Lock()
	defer f.trMu.Unlock()
	f.seq++
	line["uuid"] = fmt.Sprintf("u-%d", f.seq)
	line["sessionId"] = f.sessionID
	line["isSidechain"] = false
	if line["timestamp"] == nil {
		line["timestamp"] = now()
	}
	_ = os.MkdirAll(filepath.Dir(f.transcript), 0o755)
	file, err := os.OpenFile(f.transcript, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o600)
	if err != nil {
		return
	}
	defer func() { _ = file.Close() }()
	b, _ := json.Marshal(line)
	_, _ = file.Write(append(b, '\n'))
}

func now() string { return time.Now().UTC().Format(time.RFC3339Nano) }

func (f *fake) userLine(content any) {
	f.write(map[string]any{"type": "user", "message": map[string]any{"role": "user", "content": content}})
}

func (f *fake) assistantLine(block map[string]any) { f.write(f.assistant(block)) }

func (f *fake) assistant(block map[string]any) map[string]any {
	return map[string]any{"type": "assistant", "timestamp": now(), "message": map[string]any{
		"id": fmt.Sprintf("msg_%d", time.Now().UnixNano()), "model": "fake-model", "role": "assistant",
		"content": []any{block},
		"usage":   map[string]any{"input_tokens": max(10, int(f.context.Load())), "output_tokens": 5, "cache_read_input_tokens": 0, "cache_creation_input_tokens": 0},
	}}
}

func (f *fake) interruptLine(suffix string) {
	f.userLine([]any{map[string]any{"type": "text", "text": "[Request interrupted by user" + suffix + "]"}})
}

// --- hooks ---

func (f *fake) hook(event string, payload map[string]any) map[string]any {
	f.log(map[string]any{"event": "hook", "name": event})
	hooks, _ := f.settings["hooks"].(map[string]any)
	groups, _ := hooks[event].([]any)
	payload["hook_event_name"] = event
	payload["session_id"] = f.sessionID
	payload["transcript_path"] = f.transcript
	cwd, _ := os.Getwd()
	payload["cwd"] = cwd
	body, _ := json.Marshal(payload)
	result := map[string]any{}
	for _, g := range groups {
		list, _ := g.(map[string]any)["hooks"].([]any)
		for _, h := range list {
			spec, _ := h.(map[string]any)
			if command, _ := spec["command"].(string); spec["type"] == "command" {
				cmd := exec.Command("sh", "-c", command)
				cmd.Stdin = bytes.NewReader(body)
				if out, err := cmd.CombinedOutput(); err != nil {
					f.log(map[string]any{"event": "hook_error", "name": event, "err": err.Error(), "out": string(out)})
				}
				continue
			}
			if spec["type"] != "http" {
				continue
			}
			timeout, _ := spec["timeout"].(float64)
			req, err := http.NewRequest(http.MethodPost, fmt.Sprint(spec["url"]), bytes.NewReader(body))
			if err != nil {
				continue
			}
			req.Header.Set("Content-Type", "application/json")
			headers, _ := spec["headers"].(map[string]any)
			for k, v := range headers {
				req.Header.Set(k, fmt.Sprint(v))
			}
			client := &http.Client{Timeout: time.Duration(timeout) * time.Second}
			resp, err := client.Do(req)
			if err != nil {
				f.log(map[string]any{"event": "hook_error", "name": event, "err": err.Error()})
				continue
			}
			b, _ := io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				var m map[string]any
				if json.Unmarshal(b, &m) == nil {
					for k, v := range m {
						result[k] = v
					}
				}
			}
		}
	}
	return result
}

// status runs the statusLine command of the settings, as claude does at session start and after
// an answer.
func (f *fake) status(doc map[string]any) {
	line, _ := f.settings["statusLine"].(map[string]any)
	command, _ := line["command"].(string)
	if command == "" {
		return
	}
	body, _ := json.Marshal(doc)
	cmd := exec.Command("sh", "-c", command)
	cmd.Stdin = bytes.NewReader(body)
	out, err := cmd.CombinedOutput()
	entry := map[string]any{"event": "status", "out": string(out)}
	if err != nil {
		entry["err"] = err.Error()
	}
	f.log(entry)
}

// --- turns ---

var markerRE = regexp.MustCompile(`\s*<!--\s*aaso (?:turn|message):\s*\S+?\s*-->`)

func (f *fake) pick(prompt string) turnSpec {
	for _, t := range f.sc.Turns {
		if regexp.MustCompile(t.Match).MatchString(prompt) {
			return t
		}
	}
	echo := "echo: " + strings.TrimSpace(markerRE.ReplaceAllString(prompt, ""))
	return turnSpec{Steps: []step{{Text: &echo}}}
}

// flushQueue delivers queued messages (all when boundary, else only send-now ones).
func (f *fake) flushQueue(boundary bool) {
	f.stateMu.Lock()
	var send, keep []queued
	for _, q := range f.queue {
		if !command(q.text) && (boundary || q.now) { // commands run after the turn
			send = append(send, q)
		} else {
			keep = append(keep, q)
		}
	}
	f.queue = keep
	f.stateMu.Unlock()
	for _, q := range send {
		f.write(map[string]any{"type": "attachment", "attachment": map[string]any{
			"type": "queued_command", "commandMode": "prompt",
			"prompt": "<pasted_content id=\"1\">\n" + q.text + "\n</pasted_content>",
		}})
	}
}

// interrupted reports whether an ESC that is not ignored arrived.
type escState struct{ ignore int }

func (e *escState) hit() bool {
	if e.ignore > 0 {
		e.ignore--
		return false
	}
	return true
}

// nap sleeps d; false when interrupted by a (non-ignored) ESC.
func (f *fake) nap(d time.Duration, esc *escState) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()
	for {
		select {
		case <-timer.C:
			return true
		case <-f.escCh:
			if esc.hit() {
				return false
			}
		case <-f.wakeCh:
			f.flushQueue(false)
		}
	}
}

// runTurn runs prompt, then each text still queued when a turn ends as a turn of its own.
func (f *fake) runTurn(prompt string) {
	for prompt != "" {
		spec := f.pick(prompt)
		next := f.runOne(prompt, spec, !f.queuedRun)
		if next == "" && spec.Self != nil {
			time.Sleep(time.Duration(spec.Self.After * float64(time.Second)))
			f.stateMu.Lock()
			f.busy = true
			f.stateMu.Unlock()
			next = f.runOne(spec.Self.Prompt, turnSpec{Steps: spec.Self.Steps}, !spec.Self.NoHook)
		}
		prompt = next
	}
}

// clear switches to a new conversation, as /clear does.
func (f *fake) clear() {
	f.clears++
	f.sessionID = fmt.Sprintf("00000000-0000-4000-8000-%012d", f.clears)
	f.transcript = filepath.Join(filepath.Dir(f.transcript), f.sessionID+".jsonl")
	f.userLine("<command-name>/clear</command-name>")
	f.hook("SessionStart", map[string]any{"source": "clear"})
}

// compact replaces the conversation by a summary. The records come after the hook, as claude's do.
func (f *fake) compact(prompt string, spec turnSpec) string {
	f.context.Store(0)
	f.hook("SessionStart", map[string]any{"source": "compact"})
	time.Sleep(300 * time.Millisecond)
	f.write(map[string]any{"type": "user", "isCompactSummary": true,
		"message": map[string]any{"role": "user", "content": "summary of the conversation"}})
	name, args, _ := strings.Cut(prompt, " ")
	f.commandLine(name, args)
	f.emit("\r\n" + footerText + "\r\n")
	return f.next(spec)
}

func (f *fake) commandLine(name, args string) {
	f.userLine("<command-name>" + name + "</command-name>\n<command-args>" + args + "</command-args>")
}

// runOne runs one turn and returns the next queued text ("" when none; the fake is idle then).
func (f *fake) runOne(prompt string, spec turnSpec, submitHook bool) string {
	if fields := strings.Fields(prompt); len(fields) > 0 && fields[0] == "/clear" {
		f.clear()
		return f.next(spec)
	}
	if strings.HasPrefix(prompt, "/compact") && spec.Match == "" {
		return f.compact(prompt, spec)
	}
	if spec.Local {
		f.panel.Store(spec.Panel)
		if name, args, _ := strings.Cut(prompt, " "); !spec.Panel {
			f.commandLine(name, args)
			f.write(map[string]any{"type": "system", "subtype": "local_command",
				"content": "<local-command-stdout>done</local-command-stdout>"})
		}
		f.emit("\r\nlocal command output\r\n" + footerText + "\r\n")
		return f.next(spec)
	}
	for drained := false; !drained; { // an ESC left over from the previous turn must not hit this one
		select {
		case <-f.escCh:
		default:
			drained = true
		}
	}
	esc := &escState{ignore: spec.IgnoreEsc}
	shell := strings.HasPrefix(prompt, "!")
	if shell {
		f.setShell(true)
		f.log(map[string]any{"event": "shell", "command": prompt})
		done := f.nap(time.Duration(spec.Seconds*float64(time.Second)), esc)
		f.setShell(false)
		if !done {
			f.restore(prompt)
			f.emit("\r\n" + footerText + "\r\n")
			return f.next(spec)
		}
		if spec.Quiet {
			f.write(map[string]any{"type": "user", "isMeta": true, "message": map[string]any{"role": "user",
				"content": "<local-command-caveat>The command below was run directly in Claude Code.</local-command-caveat>"}})
		}
		f.userLine("<bash-input>" + prompt[1:] + "</bash-input>")
		f.userLine("<bash-stdout>(Bash completed with no output)</bash-stdout><bash-stderr></bash-stderr>")
		if spec.Quiet {
			f.emit("\r\n" + footerText + "\r\n")
			return f.next(spec)
		}
	} else {
		if submitHook && !f.promptHook(prompt) {
			return f.next(spec)
		}
		f.log(map[string]any{"event": "turn", "prompt": prompt})
		f.userLine(prompt)
	}
	replied := shell // an interrupted answer to a command leaves its line
	// interrupt ends the turn as claude does: with no reply yet the prompt goes back into the
	// box and the transcript says nothing.
	interrupt := func(suffix string) {
		if replied {
			f.interruptLine(suffix)
		} else {
			f.restore(prompt)
		}
		f.hook("Interrupt", map[string]any{"source": "user", "reason": "stop"})
	}
	last := ""
	interrupted := false
	var held []func() // records written once the Stop hook has returned
steps:
	for i, s := range spec.Steps {
		select {
		case <-f.escCh:
			if esc.hit() {
				interrupted = true
				interrupt("")
				break steps
			}
		default:
		}
		if s.Call != "" {
			s.Tool = "mcp__session__" + s.Call
		}
		switch {
		case s.Context != 0:
			f.context.Store(int64(s.Context))
		case s.Status != nil:
			if after := time.Duration(s.AfterStop * float64(time.Second)); after > 0 {
				held = append(held, func() { time.AfterFunc(after, func() { f.status(s.Status) }) })
			} else {
				f.status(s.Status)
			}
		case s.Write != nil:
			f.writeFile(s.Write)
		case s.Spawn:
			f.spawn()
		case s.OnTerm != "":
			f.onTerm()
			f.stateMu.Lock()
			f.lastWords = s.OnTerm
			f.stateMu.Unlock()
		case s.IgnoreTerm:
			f.ignoreTerm.Store(true)
			f.onTerm()
		case s.Deaf:
			f.deaf.Store(true)
		case s.Exit != nil:
			os.Exit(*s.Exit)
		case s.Print != nil:
			f.emit(*s.Print)
		case s.APIError != nil:
			f.assistantLine(map[string]any{"type": "text", "text": *s.APIError})
			f.hook("StopFailure", map[string]any{"error": "unknown", "last_assistant_message": *s.APIError})
			return f.next(spec)
		case s.Text != nil:
			replied = true
			last = *s.Text
			line := f.assistant(map[string]any{"type": "text", "text": last})
			if after := time.Duration(s.AfterStop * float64(time.Second)); after > 0 {
				held = append(held, func() { time.AfterFunc(after, func() { f.write(line) }) })
			} else if spec.LateFlush > 0 {
				time.AfterFunc(time.Duration(spec.LateFlush*float64(time.Second)), func() { f.write(line) })
			} else {
				f.write(line)
			}
			f.emit("\r\n\u25cf " + last + "\r\n")
		case s.Thinking != nil:
			f.assistantLine(map[string]any{"type": "thinking", "thinking": *s.Thinking})
		case s.Tool != "":
			replied = true
			if f.tool(s, i, esc) {
				interrupted = true
				f.hook("Interrupt", map[string]any{"source": "user", "reason": "stop"})
				break steps
			}
		case s.AwaitInput:
			for !f.hasQueued() {
				if !f.nap(20*time.Millisecond, esc) {
					interrupted = true
					interrupt("")
					break steps
				}
			}
		case s.Sleep != nil:
			if !f.nap(time.Duration(*s.Sleep*float64(time.Second)), esc) {
				interrupted = true
				interrupt("")
				break steps
			}
		}
	}
	if !interrupted && !spec.NoStop {
		f.hook("Stop", map[string]any{"last_assistant_message": last, "stop_hook_active": false,
			"background_tasks": f.running(), "session_crons": []any{}})
		f.write(map[string]any{"type": "system", "subtype": "stop_hook_summary", "hookCount": 1})
		for _, write := range held {
			write()
		}
	}
	f.emit("\r\n" + footerText + "\r\n")
	return f.next(spec)
}

func (f *fake) setShell(running bool) {
	f.stateMu.Lock()
	defer f.stateMu.Unlock()
	f.shell = running
}

func (f *fake) hasQueued() bool {
	f.stateMu.Lock()
	defer f.stateMu.Unlock()
	return len(f.queue) > 0
}

// next takes the next queued text; with none the fake is idle.
func (f *fake) next(spec turnSpec) string {
	f.stateMu.Lock()
	defer f.stateMu.Unlock()
	if spec.DropQueue {
		f.queue = nil
	}
	if len(f.queue) == 0 {
		f.busy, f.queuedRun = false, false
		return ""
	}
	next := f.queue[0]
	f.queue, f.queuedRun = f.queue[1:], !next.hook
	return next.text
}

// tool runs one tool step; true when an ESC interrupted the turn.
func (f *fake) tool(s step, n int, esc *escState) bool {
	id := fmt.Sprintf("toolu_%d", n+1)
	input := s.Input
	if input == nil {
		input = map[string]any{}
	}
	f.assistantLine(map[string]any{"type": "tool_use", "id": id, "name": s.Tool, "input": input})
	result, failed := s.Result, s.Fail
	if s.Call != "" {
		result, failed = f.call(s.Call, input)
	}
	if s.Background > 0 {
		f.background(n, s.Background)
		return false
	}
	if s.Permission && f.permission() == "esc" {
		f.interruptLine(" for tool use")
		return true
	}
	if s.Sleep != nil && !f.nap(time.Duration(*s.Sleep*float64(time.Second)), esc) {
		f.interruptLine("")
		return true
	}
	line := map[string]any{"type": "user", "message": map[string]any{"role": "user", "content": []any{
		map[string]any{"type": "tool_result", "tool_use_id": id, "content": result, "is_error": failed}}}}
	if s.Persisted != "" {
		path := filepath.Join(f.sessionDir(), "tool-results", id+".txt")
		_ = os.MkdirAll(filepath.Dir(path), 0o755)
		_ = os.WriteFile(path, []byte(s.Persisted), 0o600)
		line["toolUseResult"] = map[string]any{"persistedOutputPath": path}
		if strings.HasPrefix(s.Tool, "mcp__") { // only the text of the result names the file
			line["message"] = map[string]any{"role": "user", "content": []any{map[string]any{"type": "tool_result", "tool_use_id": id,
				"content": "<persisted-output>\nOutput too large (60KB). Full output saved to: " + path + "\n\nPreview (first 2KB):\n" + result + "\n...\n</persisted-output>"}}}
			line["toolUseResult"] = []any{map[string]any{"type": "text", "text": result}}
			if strings.Contains(result, "$FILE") { // the result is the whole text, $FILE the file's path
				text := strings.Replace(result, "$FILE", path, 1)
				line["message"] = map[string]any{"role": "user", "content": []any{map[string]any{"type": "tool_result", "tool_use_id": id, "content": text}}}
				line["toolUseResult"] = text
			}
		}
	}
	f.write(line)
	event, key := "PostToolUse", "tool_response"
	if failed {
		event, key = "PostToolUseFailure", "error"
	}
	f.hook(event, map[string]any{"tool_name": s.Tool, "tool_input": input, "tool_use_id": id, key: result})
	f.flushQueue(true)
	return false
}

// call is tools/call to the MCP server "session".
func (f *fake) call(name string, input map[string]any) (string, bool) {
	var config struct {
		Servers map[string]struct {
			URL string `json:"url"`
		} `json:"mcpServers"`
	}
	b, err := os.ReadFile(f.mcpPath)
	if err == nil {
		err = json.Unmarshal(b, &config)
	}
	if err != nil {
		return err.Error(), true
	}
	body, _ := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": 1, "method": "tools/call",
		"params": map[string]any{"name": name, "arguments": input}})
	req, err := http.NewRequest(http.MethodPost, config.Servers["session"].URL, bytes.NewReader(body))
	if err != nil {
		return err.Error(), true
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json, text/event-stream")
	resp, err := (&http.Client{Timeout: time.Minute}).Do(req)
	if err != nil {
		return err.Error(), true
	}
	defer func() { _ = resp.Body.Close() }()
	var answer struct {
		Result struct {
			Content []struct {
				Text string `json:"text"`
			} `json:"content"`
			IsError bool `json:"isError"`
		} `json:"result"`
		Error *struct {
			Message string `json:"message"`
		} `json:"error"`
	}
	switch err := json.NewDecoder(resp.Body).Decode(&answer); {
	case err != nil:
		return resp.Status + ": " + err.Error(), true
	case answer.Error != nil:
		return answer.Error.Message, true
	case len(answer.Result.Content) == 0:
		return "", answer.Result.IsError
	}
	return answer.Result.Content[0].Text, answer.Result.IsError
}

func (f *fake) sessionDir() string { return strings.TrimSuffix(f.transcript, ".jsonl") }

func (f *fake) writeFile(w *writeSpec) {
	path := filepath.Join(f.sessionDir(), w.File)
	_ = os.MkdirAll(filepath.Dir(path), 0o755)
	flags := os.O_APPEND
	if strings.HasSuffix(path, ".json") {
		flags = os.O_TRUNC
	}
	file, err := os.OpenFile(path, flags|os.O_CREATE|os.O_WRONLY, 0o600)
	if err != nil {
		return
	}
	defer func() { _ = file.Close() }()
	for _, l := range w.Lines {
		_, _ = file.WriteString(l + "\n")
	}
}

// background starts a task that outlives the turn.
func (f *fake) background(n int, seconds float64) {
	id := fmt.Sprintf("bg%d", n+1)
	f.stateMu.Lock()
	f.tasks[id] = true
	f.stateMu.Unlock()
	f.userLine([]any{map[string]any{"type": "tool_result", "tool_use_id": fmt.Sprintf("toolu_%d", n+1), "content": "running in background"}})
	f.hook("PostToolUse", map[string]any{"tool_name": "Bash", "tool_response": map[string]any{"backgroundTaskId": id}})
	time.AfterFunc(time.Duration(seconds*float64(time.Second)), func() {
		f.stateMu.Lock()
		delete(f.tasks, id)
		busy := f.busy
		f.busy = true
		text := "<task-notification>\n<task-id>" + id + "</task-id>\n<status>completed</status>\n</task-notification>"
		if busy {
			f.queue = append(f.queue, queued{text: text})
		}
		f.stateMu.Unlock()
		if !busy {
			f.runTurn(text)
		}
	})
}

// running is the Stop hook's list of unfinished background tasks.
func (f *fake) running() []any {
	f.stateMu.Lock()
	defer f.stateMu.Unlock()
	list := []any{}
	for id := range f.tasks {
		list = append(list, map[string]any{"id": id, "type": "shell", "status": "running"})
	}
	return list
}

// permission draws the permission prompt and waits for a key: "cr" or "esc".
func (f *fake) permission() string {
	f.stateMu.Lock()
	f.permWaiting = true
	f.stateMu.Unlock()
	f.emit("\r\nDo you want to proceed?\r\n \u276f 1. Yes\r\n   2. No\r\nEsc to cancel \u00b7 Tab to amend\r\n")
	defer func() {
		f.stateMu.Lock()
		f.permWaiting = false
		f.stateMu.Unlock()
	}()
	select {
	case <-f.keyCh:
		return "cr"
	case <-f.escCh:
		return "esc"
	}
}
