package wrapper

// The MCP server "session", which gives claude self_command and self_close for its own session,
// and the chat tools of chat.go.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/szymonrychu/any-agents-session-operator/internal/events"
	"github.com/szymonrychu/any-agents-session-operator/internal/session"
)

const (
	toolsServer = "session"
	// selfCloseEntry of the list allows the tool self_close, never a command of that name.
	selfCloseEntry = "self-close"
	// maxExplanation keeps /v1/state far below what the operator reads of an answer.
	maxExplanation = 4096

	selfCommandAnswer = "Runs when this reply is over. Finish it now."
	selfCloseAnswer   = "The session ends when this reply is over. Finish it now."
)

var errEnding = errors.New("the session is ending")

type selfCommandInput struct {
	Command string `json:"command" jsonschema:"the slash command, with its leading /"`
	Next    string `json:"next,omitempty" jsonschema:"the message you get after the command ran, so that you go on; not a command"`
}

type selfCloseInput struct {
	Explanation string `json:"explanation" jsonschema:"why the session is over, for its history"`
}

// serveTools serves the tools on a free port of the loopback, without a login.
func (r *Runtime) serveTools() error {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return err
	}
	server := mcp.NewServer(&mcp.Implementation{Name: toolsServer, Version: "1"},
		&mcp.ServerOptions{Capabilities: &mcp.ServerCapabilities{Tools: &mcp.ToolCapabilities{}}})
	// Without it claude looks a tool up before it can call it.
	meta := mcp.Meta{"anthropic/alwaysLoad": true}
	compaction := r.cfg.SelfCompaction != nil
	if r.cfg.SelfCommand != nil || compaction {
		mcp.AddTool(server, &mcp.Tool{Name: "self_command", Meta: meta,
			Description: "Run a slash command in your own session. It runs after your current reply is over, " +
				"as a turn of its own, so finish the reply after the call. Then next, or a default text, " +
				"is sent to you as a message. Allowed commands: " + allowedNames(r.cfg.SelfCommand, compaction) + "."}, r.selfCommand)
	}
	if r.cfg.SelfCommand != nil {
		mcp.AddTool(server, &mcp.Tool{Name: "self_close", Meta: meta,
			Description: "End your own session, when nothing is left to do. Finish your reply after the call. " +
				"Waiting messages are handled first. Then background work is ended and the conversation " +
				"cannot be continued."}, r.selfClose)
	}
	if r.cfg.ChatURL != "" {
		r.addChatTools(server, meta)
	}
	handler := mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return server },
		&mcp.StreamableHTTPOptions{Stateless: true, JSONResponse: true})
	r.tools = &http.Server{Handler: handler, ReadHeaderTimeout: 10 * time.Second}
	r.toolsURL = "http://" + listener.Addr().String()
	go func() { _ = r.tools.Serve(listener) }() // until Close
	return nil
}

func answer(text string) (*mcp.CallToolResult, any, error) {
	return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: text}}}, nil, nil
}

func (r *Runtime) selfCommand(_ context.Context, _ *mcp.CallToolRequest, in selfCommandInput) (*mcp.CallToolResult, any, error) {
	if err := checkCommand(r.cfg.SelfCommand, r.cfg.SelfCompaction != nil, in.Command, in.Next); err != nil {
		return nil, nil, err
	}
	// Under the lock: the closing drops what is held, so nothing may be added after it began.
	r.mu.Lock()
	defer r.mu.Unlock()
	switch {
	case r.exiting:
		return nil, nil, errEnding
	case r.sess == nil:
		return nil, nil, errNotStarted
	}
	if err := r.sess.SelfCommand(in.Command, in.Next); err != nil {
		return nil, nil, err
	}
	if name, _, _ := session.SlashCommand(in.Command); name != "compact" || in.Next != "" {
		r.quiet = nil
	}
	return answer(selfCommandAnswer)
}

func (r *Runtime) selfClose(_ context.Context, _ *mcp.CallToolRequest, in selfCloseInput) (*mcp.CallToolResult, any, error) {
	if !slices.Contains(r.cfg.SelfCommand, selfCloseEntry) {
		return nil, nil, errors.New("self_close is not allowed here")
	}
	// Redacted before the cut: a cut secret is not recognised. The event keeps the whole text.
	whole := r.redactor.Redact(in.Explanation)
	explanation := cutRunes(whole, maxExplanation)
	r.mu.Lock()
	defer r.mu.Unlock()
	switch {
	case r.exiting:
		return nil, nil, errEnding
	case r.sess == nil:
		return nil, nil, errNotStarted
	}
	r.wish, r.activity = &explanation, time.Now()
	r.broker.publish(events.Event{Type: events.SessionCloseRequested, TurnID: r.sess.TurnID(), Text: whole})
	return answer(selfCloseAnswer)
}

func cutRunes(text string, n int) string {
	for i := range text {
		if n == 0 {
			return text[:i]
		}
		n--
	}
	return text
}

// checkCommand says why command, followed by next, may not be run. With compaction, /compact
// with a text may be, whatever the list says.
func checkCommand(list []string, compaction bool, command, next string) error {
	if reason := session.CheckText(command); reason != "" && reason != "blocked_command" {
		return fmt.Errorf("command: %s", reason)
	}
	name, args, ok := session.SlashCommand(command)
	switch {
	case !ok:
		return errors.New("a command starts with /")
	case session.Blocked(command):
		return fmt.Errorf("/%s is never typed", name)
	}
	if (!compaction || name != "compact" || args == "") && !slices.ContainsFunc(list, func(entry string) bool {
		allowed, withText := strings.CutSuffix(entry, " *")
		return allowed == name && allowed != selfCloseEntry && (withText || args == "")
	}) {
		return fmt.Errorf("/%s is not allowed here; allowed: %s", name, allowedNames(list, compaction))
	}
	if next == "" {
		return nil
	}
	if session.Command(next) {
		return errors.New("next is a message, not a command")
	}
	if reason := session.CheckText(next); reason != "" {
		return fmt.Errorf("next: %s", reason)
	}
	return nil
}

// allowedNames are the commands of the list as claude would write them.
func allowedNames(list []string, compaction bool) string {
	var names []string
	if compaction && !slices.Contains(list, "compact *") {
		names = append(names, "/compact <text>")
	}
	for _, entry := range list {
		name, withText := strings.CutSuffix(entry, " *")
		if name == selfCloseEntry {
			continue
		}
		if withText {
			name += " [text]"
		}
		names = append(names, "/"+name)
	}
	if len(names) == 0 {
		return "none"
	}
	return strings.Join(names, ", ")
}

// mcpConfig is the file claude gets as --mcp-config, "" for none.
func (r *Runtime) mcpConfig() string {
	if r.tools == nil {
		return r.cfg.MCPConfig
	}
	return filepath.Join(r.dir, "mcp.json")
}

// prepareMCP checks the given file, and with the tools on writes the file holding its servers
// and the wrapper's own: the given one is mounted read-only.
func (r *Runtime) prepareMCP() error {
	var file struct {
		Servers map[string]json.RawMessage `json:"mcpServers"`
	}
	if r.cfg.MCPConfig != "" {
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
	}
	if r.tools == nil {
		return nil
	}
	if file.Servers == nil {
		file.Servers = map[string]json.RawMessage{}
	}
	own, err := json.Marshal(map[string]string{"type": "http", "url": r.toolsURL})
	if err != nil {
		return err
	}
	file.Servers[toolsServer] = own
	b, err := json.Marshal(file)
	if err != nil {
		return err
	}
	return os.WriteFile(r.mcpConfig(), b, 0o600)
}
