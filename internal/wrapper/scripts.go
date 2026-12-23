package wrapper

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/exec"
	"strings"
	"syscall"
	"time"
)

const (
	scriptOutput = 16 << 10
	// scriptKept is more than is reported, so that redaction sees whole secrets.
	scriptKept = 4 * scriptOutput
	// pipeWait bounds the wait for output from processes a finished script left behind.
	pipeWait = time.Second
)

// tail keeps the last scriptKept bytes written to it.
type tail struct{ b []byte }

func (t *tail) Write(p []byte) (int, error) {
	t.b = append(t.b, p...)
	if n := len(t.b) - scriptKept; n > 0 {
		t.b = append(t.b[:0], t.b[n:]...)
	}
	return len(p), nil
}

// runScript runs the lifecycle script at path, if any, in the workdir and publishes its outcome.
func (r *Runtime) runScript(ctx context.Context, name, path string, timeout time.Duration) error {
	if path == "" {
		return nil
	}
	if timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, timeout)
		defer cancel()
	}
	var out tail
	cmd := exec.CommandContext(ctx, path)
	cmd.Dir, cmd.Env = r.cfg.Workdir, r.cfg.Env
	cmd.Stdout, cmd.Stderr = &out, &out
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Cancel = func() error { return syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL) }
	cmd.WaitDelay = pipeWait
	err := cmd.Run()
	switch {
	case errors.Is(ctx.Err(), context.DeadlineExceeded):
		err = fmt.Errorf("timed out after %s", timeout)
	case errors.Is(err, exec.ErrWaitDelay):
		err = nil // the script succeeded and left a process running
	}
	text := r.redactor.Redact(string(out.b))
	if len(text) > scriptOutput {
		text = strings.ToValidUTF8(text[len(text)-scriptOutput:], "")
	}
	e := Event{Type: eventScript, Script: name, Text: text}
	if err != nil {
		e.IsError, e.Reason = true, r.redactor.Redact(err.Error())
		slog.Warn("script failed", "script", name, "err", e.Reason)
		err = fmt.Errorf("%s script: %w", name, err)
	}
	r.broker.publish(e)
	return err
}

// prepare runs what has to be in place before claude launches.
func (r *Runtime) prepare(ctx context.Context, script, path string) error {
	if err := r.runScript(ctx, script, path, r.cfg.ScriptTimeout); err != nil {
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
