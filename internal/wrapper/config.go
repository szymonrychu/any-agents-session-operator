// Package wrapper runs one Claude Code session per process and serves it over HTTP and SSE.
package wrapper

import (
	"cmp"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/szymonrychu/any-agents-session-operator/internal/metrics"
	"github.com/szymonrychu/any-agents-session-operator/internal/session"
	"github.com/szymonrychu/any-agents-session-operator/internal/wrapperclient"
)

const (
	envPrefix     = "WRAPPER_"
	defaultListen = ":8080"

	defaultStartTimeout   = 15 * time.Minute
	defaultConfirmTimeout = 30 * time.Second

	defaultBackgroundMax = 4 * time.Hour
	defaultHookTimeout   = 10 * time.Minute
	defaultStopGrace     = 180 * time.Second
	defaultWorkdir       = "/workspace"
	// projectDir pins where claude keeps the transcripts of the workdir.
	projectDir = "workdir"
)

// Config of the wrapper.
type Config struct {
	Listen    string
	Workdir   string
	ConfigDir string // CLAUDE_CONFIG_DIR
	ClaudeBin string
	// StartTimeout ends the process when no start came; 0 never does.
	StartTimeout time.Duration
	// ConfirmTimeout is how long a message waits for claude to record it.
	ConfirmTimeout time.Duration
	// BackgroundMax is how long one unfinished background task keeps the process busy; 0 no limit.
	BackgroundMax time.Duration
	// RunID names the run the pod is for; requests naming another are refused.
	RunID string
	// MCPConfig is a {"mcpServers":{...}} file passed to claude.
	MCPConfig string
	// SelfCommand lists the commands the agent may run in its session; nil offers no tools.
	SelfCommand []string
	// SelfCompaction nudges claude to compact and lets it send itself /compact; nil does not.
	SelfCompaction *wrapperclient.SelfCompaction
	// NudgeEvery is how often the nudges are checked; 0 is every minute.
	NudgeEvery time.Duration
	// ChatURL is where the chat tools send their calls, with a trailing slash; empty offers none.
	ChatURL string
	// Usage is what of the status line is reported, metrics.KindPercent or KindCost; empty nothing.
	Usage string
	// HookDir holds the hook files, <phase>-<NN>-<name>. HookTimeout bounds all start or resume
	// hooks together; 0 no limit.
	HookDir     string
	HookTimeout time.Duration
	// StopMessage is typed to claude when the process is told to stop; empty types nothing.
	StopMessage string
	// StopGrace is the time the process has from then on; 0 is the default.
	StopGrace time.Duration
	// Env is claude's environment.
	Env     []string
	Timings session.Timings
}

// FromEnv reads the Config from KEY=VALUE entries; the WRAPPER_ ones are not passed to claude.
func FromEnv(environ []string) (Config, error) {
	vars := map[string]string{}
	var env []string
	for _, kv := range environ {
		name, value, _ := strings.Cut(kv, "=")
		vars[name] = value
		if !strings.HasPrefix(name, envPrefix) {
			env = append(env, kv)
		}
	}
	// An image of another release than the operator would ignore settings without a word.
	if got := vars["WRAPPER_PROTOCOL"]; got != wrapperclient.Protocol {
		return Config{}, fmt.Errorf("WRAPPER_PROTOCOL is %q, this wrapper speaks %q: set Agent spec.harness.image to the image of the operator's release",
			got, wrapperclient.Protocol)
	}
	cfg := Config{
		Listen:    cmp.Or(vars["WRAPPER_LISTEN"], defaultListen),
		Workdir:   cmp.Or(vars["WRAPPER_WORKDIR"], defaultWorkdir),
		ClaudeBin: cmp.Or(vars["WRAPPER_CLAUDE_BIN"], "claude"),
		ConfigDir: vars["CLAUDE_CONFIG_DIR"],
		Env:       env,

		RunID:     vars["WRAPPER_RUN_ID"],
		MCPConfig: vars["WRAPPER_MCP_CONFIG"],
		HookDir:   vars["WRAPPER_HOOK_DIR"],

		StopMessage: vars["WRAPPER_STOP_MESSAGE"],
		ChatURL:     vars["WRAPPER_CHAT_URL"],
		Usage:       vars["WRAPPER_USAGE"],
	}
	switch cfg.Usage {
	case "", metrics.KindPercent, metrics.KindCost:
	default:
		return Config{}, fmt.Errorf("WRAPPER_USAGE: %q, want %s or %s", cfg.Usage, metrics.KindPercent, metrics.KindCost)
	}
	if list := vars["WRAPPER_SELF_COMMAND"]; list != "" {
		if err := json.Unmarshal([]byte(list), &cfg.SelfCommand); err != nil {
			return Config{}, fmt.Errorf("WRAPPER_SELF_COMMAND: %w", err)
		}
	}
	if v := vars["WRAPPER_SELF_COMPACTION"]; v != "" {
		if err := json.Unmarshal([]byte(v), &cfg.SelfCompaction); err != nil {
			return Config{}, fmt.Errorf("WRAPPER_SELF_COMPACTION: %w", err)
		}
	}
	if cfg.ConfigDir == "" {
		home, err := os.UserHomeDir()
		if err != nil {
			return Config{}, err
		}
		cfg.ConfigDir = filepath.Join(home, ".claude")
	}
	for name, d := range map[string]struct {
		into     *time.Duration
		fallback time.Duration
	}{
		"WRAPPER_STOP_GRACE":      {&cfg.StopGrace, defaultStopGrace},
		"WRAPPER_START_TIMEOUT":   {&cfg.StartTimeout, defaultStartTimeout},
		"WRAPPER_CONFIRM_TIMEOUT": {&cfg.ConfirmTimeout, defaultConfirmTimeout},
		"WRAPPER_TURN_MAX":        {&cfg.Timings.TurnMax, 0},

		"WRAPPER_BACKGROUND_MAX": {&cfg.BackgroundMax, defaultBackgroundMax},
		"WRAPPER_HOOK_TIMEOUT":   {&cfg.HookTimeout, defaultHookTimeout},
	} {
		*d.into = d.fallback
		if v := vars[name]; v != "" {
			parsed, err := time.ParseDuration(v)
			if err != nil || parsed < 0 {
				return Config{}, fmt.Errorf("%s: bad duration %q", name, v)
			}
			*d.into = parsed
		}
	}
	return cfg, nil
}
