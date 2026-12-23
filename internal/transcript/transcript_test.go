package transcript

import (
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/szymonrychu/any-agents-session-operator/internal/redact"
)

func fixture(t *testing.T, name string) []string {
	t.Helper()
	b, err := os.ReadFile(filepath.Join("testdata", name))
	if err != nil {
		t.Fatal(err)
	}
	return strings.Split(strings.TrimSpace(string(b)), "\n")
}

func parseAll(t *testing.T, name string, r *redact.Redactor) []Event {
	t.Helper()
	var all []Event
	for _, line := range fixture(t, name) {
		all = append(all, ParseLine([]byte(line), r)...)
	}
	return all
}

func kinds(events []Event) []Kind {
	var k []Kind
	for _, e := range events {
		k = append(k, e.Kind)
	}
	return k
}

func TestParseBasicTranscript(t *testing.T) {
	events := parseAll(t, "basic.jsonl", nil)
	want := []Kind{UserPrompt, AssistantText, UsageEvent, TurnEnded, UserPrompt, AssistantText, UsageEvent, TurnEnded}
	if got := kinds(events); len(got) != len(want) {
		t.Fatalf("kinds = %v, want %v", got, want)
	}
	for i, k := range want {
		if events[i].Kind != k {
			t.Fatalf("event %d is %v, want %v", i, events[i].Kind, k)
		}
	}
	first := events[0]
	if first.TurnMarker != "turn-0001" || !strings.HasPrefix(first.Text, "Reply with exactly") {
		t.Fatalf("first prompt = %+v", first)
	}
	if events[1].Text != "PONG" || events[1].Model != "claude-opus-4-8" || events[1].MessageID != "msg_012iqizGm7Yv6gKqmhN7AysR" {
		t.Fatalf("assistant = %+v", events[1])
	}
	u := events[2].Usage
	if u.InputTokens != 1658 || u.OutputTokens != 5 || u.CacheReadTokens != 16218 || u.CacheCreationTokens != 1730 {
		t.Fatalf("usage = %+v", u)
	}
	if events[4].TurnMarker != "turn-0002" {
		t.Fatalf("second marker = %q", events[4].TurnMarker)
	}
}

func TestParseToolUseResultAndInterrupt(t *testing.T) {
	events := parseAll(t, "tools.jsonl", nil)
	want := []Kind{UserPrompt, AssistantText, UsageEvent, ToolUse, UsageEvent, ToolResult, Interrupted}
	if got := kinds(events); len(got) != len(want) {
		t.Fatalf("kinds = %v, want %v", got, want)
	}
	for i, k := range want {
		if events[i].Kind != k {
			t.Fatalf("event %d is %v, want %v", i, events[i].Kind, k)
		}
	}
	tool := events[3]
	if tool.ToolID != "toolu_01TFvDA3u1zQndCZKYoS2CwL" || tool.ToolName != "Bash" {
		t.Fatalf("tool = %+v", tool)
	}
	if in, _ := tool.Input.(map[string]any); in["command"] != "sleep 10" {
		t.Fatalf("input = %v", tool.Input)
	}
	res := events[5]
	if res.ToolID != tool.ToolID || !res.IsError || !strings.Contains(res.Text, "doesn't want to proceed") {
		t.Fatalf("result = %+v", res)
	}
}

func TestParseQueuedCommandAttachmentCarriesMessageMarker(t *testing.T) {
	events := parseAll(t, "queued_message.jsonl", nil)
	var turn, msg *Event
	for i := range events {
		if events[i].Kind == UserPrompt && events[i].TurnMarker != "" {
			turn = &events[i]
		}
		if events[i].Kind == UserPrompt && events[i].MessageMarker != "" {
			msg = &events[i]
		}
	}
	if turn == nil || turn.TurnMarker != "turn-1kq0lanes001" {
		t.Fatalf("turn prompt = %+v", turn)
	}
	if msg == nil || msg.MessageMarker != "msg-1kq0lanes002" || !strings.Contains(msg.Text, "also count them") {
		t.Fatalf("queued prompt = %+v", msg)
	}
}

func TestParseSkipsMalformedAndUnknown(t *testing.T) {
	lines := []string{
		`not json`,
		`[1,2]`,
		`{"type":"queue-operation","operation":"enqueue"}`,
		`{"type":"attachment","attachment":{"type":"deferred_tools_delta"}}`,
		``,
	}
	for _, l := range lines {
		if ev := ParseLine([]byte(l), nil); len(ev) != 0 {
			t.Errorf("%q yielded %v", l, ev)
		}
	}
}

func TestParseThinkingSidechainAndTruncation(t *testing.T) {
	line := `{"type":"assistant","isSidechain":true,"agentId":"a1","message":{"id":"m1","model":"x","content":[{"type":"thinking","thinking":"hmm"},{"type":"text","text":"ok"}],"usage":{"input_tokens":1}}}`
	ev := ParseLine([]byte(line), nil)
	if len(ev) != 3 || ev[0].Kind != Thinking || ev[0].Text != "hmm" || ev[1].Kind != AssistantText || ev[2].Kind != UsageEvent {
		t.Fatalf("events = %+v", ev)
	}
	for _, e := range ev {
		if !e.Sidechain || e.AgentID != "a1" {
			t.Fatalf("sidechain flags lost: %+v", e)
		}
	}
	long := strings.Repeat("x", redact.MaxText+50)
	res := ParseLine([]byte(`{"type":"user","message":{"content":[{"type":"tool_result","tool_use_id":"t","content":"`+long+`"}]}}`), nil)
	if len(res) != 1 || len(res[0].Text) != redact.MaxText || !res[0].Truncated || res[0].Bytes != int64(len(long)) {
		t.Fatalf("result = %d chars", len(res[0].Text))
	}
}

func TestParseMetaCompactOutputPathAndOtherBlocks(t *testing.T) {
	one := func(line string) Event {
		t.Helper()
		ev := ParseLine([]byte(line), nil)
		if len(ev) != 1 {
			t.Fatalf("%s -> %+v", line, ev)
		}
		return ev[0]
	}
	if e := one(`{"type":"user","isMeta":true,"message":{"content":"note"}}`); e.Kind != UserPrompt || !e.Meta || e.Text != "note" {
		t.Fatalf("meta = %+v", e)
	}
	if e := one(`{"type":"user","isCompactSummary":true,"message":{"content":"summary"}}`); e.Kind != Compacted || e.Text != "summary" {
		t.Fatalf("compact = %+v", e)
	}
	e := one(`{"type":"user","toolUseResult":{"persistedOutputPath":"/p/tool-results/b1.txt","persistedOutputSize":200000},"message":{"content":[{"type":"tool_result","tool_use_id":"t","content":[{"type":"text","text":"a"},{"type":"image","source":{}}]}]}}`)
	if e.Kind != ToolResult || e.OutputPath != "/p/tool-results/b1.txt" || e.Text != "a\n[image]" {
		t.Fatalf("result = %+v", e)
	}
	if e := one(`{"type":"user","message":{"content":[{"type":"document"}]}}`); e.Kind != UserPrompt || e.Text != "[document]" {
		t.Fatalf("document = %+v", e)
	}
}

// For an MCP tool only the text of the result names the file.
func TestParseOutputPathFromPersistedOutputText(t *testing.T) {
	marker := `<persisted-output>\nOutput too large (97.7KB). Full output saved to: /p/tool-results/toolu_1.txt\n\nPreview (first 2KB):\nx\n...\n</persisted-output>`
	path := func(text string) string {
		ev := ParseLine([]byte(`{"type":"user","toolUseResult":[{"type":"text","text":"x"}],"message":{"content":[{"type":"tool_result","tool_use_id":"t","content":"`+text+`"}]}}`), nil)
		return ev[0].OutputPath
	}
	if got := path(marker); got != "/p/tool-results/toolu_1.txt" {
		t.Errorf("path = %q", got)
	}
	if got := path("the log says: " + marker); got != "" {
		t.Errorf("path of a quoted marker = %q", got)
	}
	tooLong := `Error: result (120,090 characters) exceeds maximum allowed tokens. Output has been saved to /p/tool-results/mcp-srv-blocks-wwqv.txt.\nFormat: JSON array with schema: [{type: string, text: string}]\nUse jq to make structured queries (find a value, filter by field).`
	if got := path(tooLong); got != "/p/tool-results/mcp-srv-blocks-wwqv.txt" {
		t.Errorf("path of a too long result = %q", got)
	}
	if got := path("the log says: " + tooLong); got != "" {
		t.Errorf("path of a quoted error = %q", got)
	}
}

// An unknown block is named, as thinking: it is never the answer text of a turn.
func TestParseNamesUnknownAssistantBlocks(t *testing.T) {
	line := `{"type":"assistant","message":{"id":"m","content":[{"type":"redacted_thinking","data":"x"},{}],"usage":{"output_tokens":3}}}`
	ev := ParseLine([]byte(line), nil)
	if len(ev) != 2 || ev[0].Kind != Thinking || ev[0].Text != "[redacted_thinking]" || ev[1].Usage.OutputTokens != 3 {
		t.Fatalf("events = %+v", ev)
	}
}

func TestParseRedactsTextAndPayloads(t *testing.T) {
	r := redact.New("hunter2-hunter2")
	assistant := `{"type":"assistant","message":{"id":"m","content":[{"type":"text","text":"key hunter2-hunter2"},{"type":"tool_use","id":"t","name":"Bash","input":{"command":"echo hunter2-hunter2"}}]}}`
	ev := ParseLine([]byte(assistant), r)
	if ev[0].Text != "key ***" || ev[1].Input.(map[string]any)["command"] != "echo ***" {
		t.Fatalf("events = %+v", ev)
	}
	user := `{"type":"user","message":{"content":"my sk-ant-abc123 token"}}`
	if got := ParseLine([]byte(user), r)[0].Text; got != "my *** token" {
		t.Fatalf("prompt = %q", got)
	}
}

func TestParseInterruptVariants(t *testing.T) {
	for _, line := range []string{
		`{"type":"user","message":{"content":"[Request interrupted by user]"}}`,
		`{"type":"user","message":{"content":[{"type":"text","text":"[Request interrupted by user for tool use]"}]}}`,
	} {
		ev := ParseLine([]byte(line), nil)
		if len(ev) != 1 || ev[0].Kind != Interrupted {
			t.Errorf("%s -> %+v", line, ev)
		}
	}
}

func TestLocateFindsSessionFileByGlob(t *testing.T) {
	cfg := t.TempDir()
	if got := Locate(cfg, "abc", "workdir"); got != "" {
		t.Fatalf("missing file located at %q", got)
	}
	other := filepath.Join(cfg, "projects", "-other", "abc.jsonl")
	pinned := filepath.Join(cfg, "projects", "workdir", "abc.jsonl")
	for _, p := range []string{other, pinned} {
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, nil, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	if got := Locate(cfg, "abc", "workdir"); got != pinned {
		t.Fatalf("got %q, want the pinned dir", got)
	}
	if err := os.Remove(pinned); err != nil {
		t.Fatal(err)
	}
	if got := Locate(cfg, "abc", "workdir"); got != other {
		t.Fatalf("got %q, want the glob match", got)
	}
}

// Whoever opens what Locate returns must not hang: a pipe is no transcript.
func TestLocateSkipsWhatIsNotARegularFile(t *testing.T) {
	cfg := t.TempDir()
	piped := filepath.Join(cfg, "projects", "-a")
	mkdir(t, piped)
	fifo(t, filepath.Join(piped, "abc.jsonl"))
	if got := Locate(cfg, "abc", "workdir"); got != "" {
		t.Fatalf("located %q", got)
	}
	file := filepath.Join(cfg, "projects", "-b", "abc.jsonl")
	mkdir(t, filepath.Dir(file))
	write(t, file, "")
	if got := Locate(cfg, "abc", "workdir"); got != file {
		t.Fatalf("got %q, want the file behind the pipe", got)
	}
}

type collector struct {
	mu     sync.Mutex
	events []Event
}

func (c *collector) add(ev []Event) {
	c.mu.Lock()
	c.events = append(c.events, ev...)
	c.mu.Unlock()
}

func (c *collector) texts() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	var out []string
	for _, e := range c.events {
		out = append(out, e.Text)
	}
	return out
}

func assistantLine(text string) string {
	return `{"type":"assistant","message":{"id":"m","content":[{"type":"text","text":"` + text + `"}]}}` + "\n"
}

func appendFile(t *testing.T, path, data string) {
	t.Helper()
	f, err := os.OpenFile(path, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close() }()
	if _, err := f.WriteString(data); err != nil {
		t.Fatal(err)
	}
}

func TestTailerReadsAppendedCompleteLinesOnly(t *testing.T) {
	path := filepath.Join(t.TempDir(), "s.jsonl")
	c := &collector{}
	tl := NewTailer(TailerOptions{Path: func() string { return path }, OnEvents: c.add})
	tl.Flush() // file missing: nothing, no panic
	line := assistantLine("one")
	appendFile(t, path, line[:20])
	tl.Flush()
	if len(c.texts()) != 0 {
		t.Fatal("partial line must wait")
	}
	appendFile(t, path, line[20:]+assistantLine("two"))
	tl.Flush()
	if got := strings.Join(c.texts(), ","); got != "one,two" {
		t.Fatalf("texts = %s", got)
	}
	tl.Flush()
	if len(c.texts()) != 2 {
		t.Fatal("lines must be delivered once")
	}
}

func TestTailerFromEndSkipsExistingContent(t *testing.T) {
	path := filepath.Join(t.TempDir(), "s.jsonl")
	appendFile(t, path, assistantLine("old"))
	c := &collector{}
	tl := NewTailer(TailerOptions{Path: func() string { return path }, OnEvents: c.add, FromEnd: true})
	tl.Flush()
	appendFile(t, path, assistantLine("new"))
	tl.Flush()
	if got := strings.Join(c.texts(), ","); got != "new" {
		t.Fatalf("texts = %s", got)
	}
}

func TestTailerRereadsAfterTruncationOrReplacement(t *testing.T) {
	path := filepath.Join(t.TempDir(), "s.jsonl")
	c := &collector{}
	tl := NewTailer(TailerOptions{Path: func() string { return path }, OnEvents: c.add})
	appendFile(t, path, assistantLine("first")+assistantLine("second"))
	tl.Flush()
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	appendFile(t, path, assistantLine("again"))
	tl.Flush()
	if got := strings.Join(c.texts(), ","); got != "first,second,again" {
		t.Fatalf("texts = %s", got)
	}
}

func TestTailerFollowsPathWhenFileAppears(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "late.jsonl")
	c := &collector{}
	found := ""
	tl := NewTailer(TailerOptions{Path: func() string { return found }, OnEvents: c.add})
	tl.Flush()
	appendFile(t, path, assistantLine("hello"))
	tl.Flush() // the path is not known yet
	found = path
	tl.Flush()
	if got := strings.Join(c.texts(), ","); got != "hello" {
		t.Fatalf("texts = %q", got)
	}
}

func TestTailerDiscardsOversizedLine(t *testing.T) {
	path := filepath.Join(t.TempDir(), "s.jsonl")
	c := &collector{}
	tl := NewTailer(TailerOptions{Path: func() string { return path }, OnEvents: c.add, MaxLineBytes: 200})
	appendFile(t, path, strings.Repeat("x", 300))
	tl.Flush()
	appendFile(t, path, strings.Repeat("y", 300)+"\n"+assistantLine("fits"))
	tl.Flush()
	if got := strings.Join(c.texts(), ","); got != "fits" {
		t.Fatalf("texts = %q", got)
	}
}

func TestParseSkipsTheReplyClaudeMakesUpOnResume(t *testing.T) {
	line := `{"type":"assistant","message":{"id":"m","model":"<synthetic>","content":[{"type":"text","text":"No response requested."}]}}`
	if ev := ParseLine([]byte(line), nil); len(ev) != 0 {
		t.Fatalf("events = %v", ev)
	}
}
