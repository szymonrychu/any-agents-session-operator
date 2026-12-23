package wrapper

import (
	"archive/tar"
	"compress/gzip"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/szymonrychu/any-agents-session-operator/internal/transcript"
)

type object = map[string]any

func write(file string, lines ...any) object {
	out := make([]string, len(lines))
	for i, l := range lines {
		b, _ := json.Marshal(l)
		out[i] = string(b)
	}
	return object{"write": object{"file": file, "lines": out}}
}

func record(kind, id string, content any) object {
	message := object{"role": kind, "content": content}
	if kind == "assistant" {
		message["id"], message["usage"] = id, object{"input_tokens": 1, "output_tokens": 2}
	}
	return object{"type": kind, "isSidechain": true, "message": message}
}

func says(id, text string) object {
	return record("assistant", id, []any{object{"type": "text", "text": text}})
}

func meta(tool, parent string, depth int, finished bool) object {
	m := object{"agentType": "general-purpose", "description": "do " + tool, "toolUseId": tool, "spawnDepth": depth}
	if parent != "" {
		m["parentAgentId"] = parent
	}
	if finished {
		m["finished"] = true
	}
	return m
}

func TestLogHoldsEveryRecord(t *testing.T) {
	full := strings.Repeat("full output\n", 5000)
	answer := strings.Repeat("whole answer\n", 500) // small: the scenario goes in one env value
	blocks := "[\n  {\n    \"type\": \"text\",\n    \"text\": \"all blocks\"\n  }\n]"
	pause := object{"sleep": 1.2}
	scenario, _ := json.Marshal(object{"boot": object{"min_seconds": 0.1}, "turns": []any{object{
		"match": "work", "late_flush": 2.5, "steps": []any{
			object{"thinking": "pondering"},
			object{"tool": "Bash", "result": "<persisted-output>preview", "persisted": full},
			object{"tool": "mcp__srv__do", "input": object{"q": "x"}, "result": "did"},
			object{"tool": "mcp__srv__big", "result": "big preview", "persisted": answer},
			object{"tool": "mcp__srv__blocks", "persisted": blocks, "result": "Error: result (120,090 characters) exceeds maximum allowed tokens. " +
				"Output has been saved to $FILE.\nFormat: JSON array with schema: [{type: string, text: string}]"},
			object{"tool": "mcp__srv__far", "result": "<persisted-output>\nOutput too large (60KB). Full output saved to: /etc/hostname\n\nfar preview"},
			write("subagents/agent-inner.meta.json", meta("toolu_inner", "outer", 2, false)),
			write("subagents/agent-inner.jsonl", record("user", "", "inner task"), says("i1", "sleeping")),
			write("subagents/agent-outer.meta.json", meta("toolu_outer", "", 1, false)),
			write("subagents/agent-outer.jsonl", record("user", "", "outer task"), record("assistant", "o1",
				[]any{object{"type": "tool_use", "id": "toolu_inner", "name": "Agent", "input": object{}}})),
			pause,
			write("subagents/agent-inner.meta.json", meta("toolu_inner", "outer", 2, true)),
			pause,
			write("subagents/agent-inner.meta.json", meta("toolu_inner", "outer", 2, false)),
			write("subagents/agent-inner.jsonl", says("i2", "awake")),
			pause,
			write("subagents/agent-inner.meta.json", meta("toolu_inner", "outer", 2, true)),
			pause,
			object{"text": "late reply"},
		}}}})
	g := newRig(t, string(scenario))
	ev := g.events("")
	g.start("")
	if code, out := g.do("GET", "/v1/subagents", ""); code != 404 || out["error"] != "no_subagents" {
		t.Fatalf("before any subagent = %d %v", code, out)
	}
	g.message("m1", "work")
	ev.wait(t, "the late reply", textIs("late reply"))
	sid := g.sessionID()
	archived := subagentTar(t, g)
	if want := []string{sid + "/agent-inner.jsonl", sid + "/agent-inner.meta.json", sid + "/agent-outer.jsonl", sid + "/agent-outer.meta.json"}; !slices.Equal(archived, want) {
		t.Errorf("subagent files = %v, want %v", archived, want)
	}
	g.cancel()
	ended(t, g, ev, "signal", 0)

	all := ev.all()
	count := func(typ, agent, field string, value any) (n int) {
		for _, e := range all {
			if id, _ := e.Data["agent_id"].(string); e.Type == typ && id == agent && (field == "" || e.Data[field] == value) {
				n++
			}
		}
		return n
	}
	dir := filepath.Join(g.config, "projects", projectDir)
	files := map[string]string{"": filepath.Join(dir, sid+".jsonl"),
		"inner": filepath.Join(dir, sid, "subagents", "agent-inner.jsonl"),
		"outer": filepath.Join(dir, sid, "subagents", "agent-outer.jsonl")}
	records := 0
	for agent, path := range files {
		data, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		for _, line := range strings.Split(string(data), "\n") {
			for _, r := range transcript.ParseLine([]byte(line), nil) {
				typ, field, value := "", "", ""
				switch r.Kind {
				case transcript.UserPrompt:
					typ, field, value = "user.message", "text", strings.TrimSpace(strings.Split(r.Text, "<!--")[0])
				case transcript.AssistantText:
					typ, field, value = "agent.message", "text", r.Text
				case transcript.Thinking:
					typ, field, value = "agent.thinking", "text", r.Text
				case transcript.ToolUse:
					typ, field, value = "agent.tool_use", "tool_use_id", r.ToolID
				case transcript.ToolResult:
					typ, field, value = "agent.tool_result", "tool_use_id", r.ToolID
				default:
					continue
				}
				records++
				if n := count(typ, agent, field, value); n != 1 {
					t.Errorf("%s of %q with %s %q: %d events", typ, agent, field, value, n)
				}
			}
		}
	}
	if records != 18 {
		t.Errorf("%d records in the files", records)
	}
	for what, n := range map[string][2]int{
		"full output":     {count("agent.tool_result", "", "text", full), 1},
		"full MCP answer": {count("agent.tool_result", "", "text", answer), 1},
		"full MCP blocks": {count("agent.tool_result", "", "text", blocks), 1},
		"outside file":    {count("agent.tool_result", "", "truncated", true), 1},
		"tool name":       {count("agent.tool_result", "", "name", "mcp__srv__do"), 1},
		"inner parent":    {count("agent.message", "inner", "parent_tool_use_id", "toolu_inner"), 2},
		"outer parent":    {count("agent.tool_use", "outer", "parent_tool_use_id", "toolu_outer"), 1},
		"nested":          {count("subagent.started", "inner", "parent_agent_id", "outer"), 2},
		"described":       {count("subagent.started", "outer", "description", "do toolu_outer"), 1},
		"inner finished":  {count("subagent.finished", "inner", "", nil), 2},
		"subagent source": {count("user.message", "inner", "source", "agent"), 1},
		"caller source":   {count("user.message", "", "source", "user"), 1},
		"usage at end":    {count("agent.usage", "outer", "message_id", "o1"), 1},
		"late, no turn":   {count("agent.message", "", "turn_id", nil), 1},
	} {
		if n[0] != n[1] {
			t.Errorf("%s: %d events, want %d", what, n[0], n[1])
		}
	}
}

func subagentTar(t *testing.T, g *rig) []string {
	t.Helper()
	resp, err := http.Get(g.url + "/v1/subagents")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	zip, err := gzip.NewReader(resp.Body)
	if err != nil {
		t.Fatal(resp.Status, err)
	}
	var names []string
	for files := tar.NewReader(zip); ; {
		h, err := files.Next()
		if errors.Is(err, io.EOF) {
			return names
		}
		if err != nil {
			t.Fatal(err)
		}
		names = append(names, h.Name)
	}
}
