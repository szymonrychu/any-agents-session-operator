package wrapper

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"time"

	"github.com/szymonrychu/any-agents-session-operator/internal/events"
)

const (
	phaseStart  = "start"
	phaseResume = "resume"
	phaseStop   = "stop"

	hookText = 16 << 10 // of the event
	hookLog  = 64 << 10
	// hookKept is more than is logged, so that redaction sees whole secrets.
	hookKept = hookLog + hookText
	// pipeWait bounds the wait for output from processes a finished hook left behind.
	pipeWait = time.Second
)

// tail keeps the last hookKept bytes written to it.
type tail struct {
	b       []byte
	dropped bool
}

func (t *tail) Write(p []byte) (int, error) {
	t.b = append(t.b, p...)
	if n := len(t.b) - hookKept; n > 0 {
		t.b = append(t.b[:0], t.b[n:]...)
		t.dropped = true
	}
	return len(p), nil
}

func last(text string, n int) string {
	if len(text) <= n {
		return text
	}
	return strings.ToValidUTF8(text[len(text)-n:], "")
}

func withTimeout(ctx context.Context, timeout time.Duration) (context.Context, context.CancelFunc) {
	if timeout <= 0 {
		return ctx, func() {}
	}
	return context.WithTimeout(ctx, timeout)
}

// runHooks runs the files of the phase in HookDir in the order of their names, with env added to
// claude's. Stop hooks all run and share out the time ctx has left, so that a hanging one does
// not starve the next; of the other phases the first failure ends the list.
func (r *Runtime) runHooks(ctx context.Context, phase string, env []string) error {
	var files []string
	if r.cfg.HookDir != "" {
		entries, err := os.ReadDir(r.cfg.HookDir) // sorted by name
		if err != nil && !errors.Is(err, fs.ErrNotExist) {
			return fmt.Errorf("%s hooks: %w", phase, err)
		}
		for _, e := range entries {
			if strings.HasPrefix(e.Name(), phase+"-") {
				files = append(files, e.Name())
			}
		}
	}
	env = append(slices.Clone(r.cfg.Env), env...)
	var failed []error
	for i, file := range files {
		hookCtx, cancel := ctx, context.CancelFunc(func() {})
		if deadline, ok := ctx.Deadline(); ok && phase == phaseStop {
			hookCtx, cancel = context.WithTimeout(ctx, time.Until(deadline)/time.Duration(len(files)-i))
		}
		err := r.runHook(hookCtx, phase, file, env)
		cancel()
		if err != nil {
			failed = append(failed, err)
			if phase != phaseStop {
				break
			}
		}
	}
	return errors.Join(failed...)
}

// runHook runs one hook file in the workdir, logs its output and publishes its outcome.
func (r *Runtime) runHook(ctx context.Context, phase, file string, env []string) error {
	name := file
	if parts := strings.SplitN(file, "-", 3); len(parts) == 3 {
		name = parts[2]
	}
	path := filepath.Join(r.cfg.HookDir, file)
	argv := []string{path}
	if !shebang(path) {
		argv = []string{"/bin/sh", path}
	}
	var out tail
	cmd := exec.CommandContext(ctx, argv[0], argv[1:]...)
	cmd.Dir, cmd.Env = r.cfg.Workdir, env
	cmd.Stdout, cmd.Stderr = &out, &out
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Cancel = func() error { return syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL) }
	cmd.WaitDelay = pipeWait
	// A stop hook's leftover processes may not eat the time of the hooks after it.
	if deadline, ok := ctx.Deadline(); ok && phase == phaseStop {
		cmd.WaitDelay = max(min(pipeWait, time.Until(deadline)/4), 10*time.Millisecond)
	}
	at := time.Now()
	err := cmd.Run()
	took := time.Since(at)
	switch {
	case errors.Is(ctx.Err(), context.DeadlineExceeded):
		err = fmt.Errorf("timed out after %s", took.Round(time.Millisecond))
	case errors.Is(err, exec.ErrWaitDelay):
		err = nil // the hook succeeded and left a process running
	}
	// Redacted as a whole: a secret may span lines.
	text := r.redactor.Redact(string(out.b))
	if out.dropped {
		// A secret cut at the head is not recognised: drop a margin it cannot reach beyond.
		text = last(text, max(len(text)-hookText, 0))
	}
	if lines := strings.TrimSuffix(last(text, hookLog), "\n"); lines != "" {
		for line := range strings.SplitSeq(lines, "\n") {
			slog.Info("hook output", "phase", phase, "hook", name, "line", line)
		}
	}
	e := events.Event{Type: events.HookFinished, Phase: phase, Hook: name, Text: last(text, hookText)}
	ms := took.Milliseconds()
	e.DurationMS = &ms // 0 is a duration too
	if err != nil {
		e.IsError, e.Reason = true, r.redactor.Redact(err.Error())
		slog.Warn("hook failed", "phase", phase, "hook", name, "err", e.Reason)
		err = fmt.Errorf("%s hook %s: %w", phase, name, err)
	}
	r.broker.publish(e)
	return err
}

// shebang says whether the file at path names its interpreter.
func shebang(path string) bool {
	f, err := os.Open(path)
	if err != nil {
		return true // running it reports why
	}
	defer func() { _ = f.Close() }()
	head := make([]byte, 2)
	_, err = io.ReadFull(f, head)
	return err == nil && string(head) == "#!"
}

// prepare runs what has to be in place before claude launches.
func (r *Runtime) prepare(ctx context.Context, phase string) error {
	hookCtx, cancel := withTimeout(ctx, r.cfg.HookTimeout) // shared by the hooks of the phase
	defer cancel()
	if err := r.runHooks(hookCtx, phase, nil); err != nil {
		return err
	}
	if r.cfg.MCPConfig == "" {
		return nil
	}
	var file struct {
		Servers map[string]any `json:"mcpServers"`
	}
	b, err := os.ReadFile(r.cfg.MCPConfig)
	if err == nil {
		err = json.Unmarshal(b, &file)
	}
	if err == nil && file.Servers == nil {
		err = errors.New(`no "mcpServers" object`)
	}
	if err != nil {
		return fmt.Errorf("MCP config %s: %w", r.cfg.MCPConfig, err)
	}
	return nil
}
