// Package wrapper runs one Claude Code session per process and serves it over HTTP and SSE.
package wrapper

import (
	"cmp"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/szymonrychu/any-agents-session-operator/internal/session"
	"github.com/szymonrychu/any-agents-session-operator/internal/wrapperclient"
)

const (
	envPrefix          = "WRAPPER_"
	defaultListen      = ":8080"
	defaultIdleTimeout = time.Hour
	defaultExitGrace   = 5 * time.Second

	defaultStartTimeout   = 15 * time.Minute
	defaultConfirmTimeout = 30 * time.Second

	defaultBackgroundMax = 4 * time.Hour
	defaultScriptTimeout = 10 * time.Minute
	defaultStopTimeout   = 30 * time.Second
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
	// IdleTimeout ends the process when no turn runs and nothing arrived for it; 0 never does.
	IdleTimeout time.Duration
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
	// ScriptStart or ScriptResume runs before claude launches, ScriptStop after it stopped.
	ScriptStart, ScriptResume, ScriptStop string
	ScriptTimeout, StopTimeout            time.Duration
	// ExitGrace keeps the events and the transcript readable after claude stopped.
	ExitGrace time.Duration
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

		RunID:        vars["WRAPPER_RUN_ID"],
		MCPConfig:    vars["WRAPPER_MCP_CONFIG"],
		ScriptStart:  vars["WRAPPER_SCRIPT_START"],
		ScriptResume: vars["WRAPPER_SCRIPT_RESUME"],
		ScriptStop:   vars["WRAPPER_SCRIPT_STOP"],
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
		"WRAPPER_IDLE_TIMEOUT":    {&cfg.IdleTimeout, defaultIdleTimeout},
		"WRAPPER_EXIT_GRACE":      {&cfg.ExitGrace, defaultExitGrace},
		"WRAPPER_START_TIMEOUT":   {&cfg.StartTimeout, defaultStartTimeout},
		"WRAPPER_CONFIRM_TIMEOUT": {&cfg.ConfirmTimeout, defaultConfirmTimeout},
		"WRAPPER_TURN_MAX":        {&cfg.Timings.TurnMax, 0},

		"WRAPPER_BACKGROUND_MAX": {&cfg.BackgroundMax, defaultBackgroundMax},
		"WRAPPER_SCRIPT_TIMEOUT": {&cfg.ScriptTimeout, defaultScriptTimeout},
		"WRAPPER_STOP_TIMEOUT":   {&cfg.StopTimeout, defaultStopTimeout},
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
