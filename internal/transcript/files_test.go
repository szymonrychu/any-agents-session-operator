package transcript

import (
	"bytes"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/szymonrychu/any-agents-session-operator/internal/redact"
)

// sessionDir is <configDir>/projects/<project>/<session id>.
func sessionDir(t *testing.T, id string) string {
	t.Helper()
	dir := filepath.Join(t.TempDir(), "projects", "workdir", id)
	mkdir(t, filepath.Join(dir, "tool-results"))
	return dir
}

func mkdir(t *testing.T, dir string) {
	t.Helper()
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
}

func write(t *testing.T, path, data string) {
	t.Helper()
	if err := os.WriteFile(path, []byte(data), 0o600); err != nil {
		t.Fatal(err)
	}
}

func symlink(t *testing.T, target, path string) {
	t.Helper()
	if err := os.Symlink(target, path); err != nil {
		t.Fatal(err)
	}
}

func fifo(t *testing.T, path string) {
	t.Helper()
	if err := syscall.Mkfifo(path, 0o600); err != nil {
		t.Fatal(err)
	}
}

// within fails the test when f blocks.
func within(t *testing.T, d time.Duration, f func()) {
	t.Helper()
	done := make(chan struct{})
	go func() { defer close(done); f() }()
	select {
	case <-done:
	case <-time.After(d):
		t.Fatal("blocked")
	}
}

func TestReadOutputReturnsTheNamedFile(t *testing.T) {
	dir := sessionDir(t, "s1")
	path := filepath.Join(dir, "tool-results", "b1x.txt")
	write(t, path, "out hunter2-hunter2")
	text, size, err := ReadOutput(dir, path, redact.New("hunter2-hunter2"))
	if err != nil || text != "out ***" || size != 19 {
		t.Fatalf("text = %q, size = %d, err = %v", text, size, err)
	}
}

func TestReadOutputRefusesWhatIsNoToolResult(t *testing.T) {
	dir := sessionDir(t, "s1")
	other := sessionDir(t, "s2")
	secret := filepath.Join(other, "tool-results", "x.txt")
	write(t, secret, "not yours")
	write(t, filepath.Join(dir, "x.txt"), "not a tool result")
	results := filepath.Join(dir, "tool-results")
	symlink(t, secret, filepath.Join(results, "link.txt"))
	fifo(t, filepath.Join(results, "pipe.txt"))
	mkdir(t, filepath.Join(results, "dir"))
	linked := sessionDir(t, "s3")
	if err := os.Remove(filepath.Join(linked, "tool-results")); err != nil {
		t.Fatal(err)
	}
	symlink(t, filepath.Join(other, "tool-results"), filepath.Join(linked, "tool-results"))
	linkedSession := filepath.Join(filepath.Dir(dir), "s4")
	symlink(t, other, linkedSession)
	piped := filepath.Join(filepath.Dir(dir), "s5")
	fifo(t, piped)

	for name, c := range map[string][2]string{
		"symlinked file":      {dir, filepath.Join(results, "link.txt")},
		"symlinked directory": {linked, filepath.Join(linked, "tool-results", "x.txt")},
		"symlinked session":   {linkedSession, filepath.Join(linkedSession, "tool-results", "x.txt")},
		"pipe as session":     {piped, filepath.Join(piped, "tool-results", "x.txt")},
		"pipe":                {dir, filepath.Join(results, "pipe.txt")},
		"directory":           {dir, filepath.Join(results, "dir")},
		"dot dot":             {dir, results + "/../x.txt"},
		"name dot dot":        {dir, results + "/.."},
		"other session":       {dir, secret},
	} {
		within(t, time.Second, func() {
			if text, _, err := ReadOutput(c[0], c[1], nil); err == nil || text != "" {
				t.Errorf("%s: read %q, err %v", name, text, err)
			}
		})
	}
}

func TestASecretAcrossTheCutIsMasked(t *testing.T) {
	secret := "made-up-" + strings.Repeat("abcdefgh", 500)
	r := redact.New(secret)
	for name, content := range map[string]string{
		"across the cut":           strings.Repeat("x", redact.MaxText-20) + secret + strings.Repeat("y", 100),
		"across the window":        strings.Repeat("x", outputWindow-20) + secret + "y",
		"after many masked before": strings.Repeat(secret+" ", 200) + strings.Repeat("x", outputWindow-200*(len(secret)+1)-20) + secret,
	} {
		dir := sessionDir(t, "s1")
		path := filepath.Join(dir, "tool-results", "o.txt")
		write(t, path, content)
		text, size, err := ReadOutput(dir, path, r)
		if err != nil || int(size) != len(content) || len(text) > redact.MaxText || text == "" {
			t.Fatalf("%s: len %d, size %d, err %v", name, len(text), size, err)
		}
		if strings.Contains(text, "made-up") {
			t.Errorf("%s: part of the secret is left", name)
		}
		line := fmt.Sprintf(`{"type":"user","message":{"content":[{"type":"tool_result","tool_use_id":"t","content":%q}]}}`, content)
		ev := ParseLine([]byte(line), r)
		if len(ev) != 1 || len(ev[0].Text) > redact.MaxText || strings.Contains(ev[0].Text, "made-up") {
			t.Errorf("%s: the record leaks or is too long", name)
		}
	}
}

func agentLine(text string) string {
	return `{"type":"assistant","isSidechain":true,"agentId":"forged","message":{"id":"m-` + text + `","content":[{"type":"text","text":"` + text + `"}]}}` + "\n"
}

func (c *collector) take() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	var out []string
	for _, e := range c.events {
		s := fmt.Sprintf("%s %s %s", e.Kind, e.AgentID, e.ParentToolUseID)
		if e.Text != "" {
			s += " " + e.Text
		}
		if !e.Sidechain {
			s += " NOT SIDECHAIN"
		}
		out = append(out, s)
	}
	c.events = nil
	return out
}

func TestSubagentTree(t *testing.T) {
	dir := filepath.Join(sessionDir(t, "s1"), "subagents")
	c := &collector{}
	now := time.Now()
	s := NewSubagents(SubagentOptions{Dirs: func() []string { return []string{dir} }, OnEvents: c.add})
	s.now = func() time.Time { return now }
	step := func(name string, want ...string) {
		t.Helper()
		s.Flush()
		if got := c.take(); strings.Join(got, "\n") != strings.Join(want, "\n") {
			t.Fatalf("%s:\n got %q\nwant %q", name, got, want)
		}
	}
	file := func(id, ext string) string { return filepath.Join(dir, "agent-"+id+ext) }
	meta := func(finished bool) string {
		extra := ""
		if finished {
			extra = `,"finished":true`
		}
		return `{"agentType":"general-purpose","description":"outer","toolUseId":"toolu_1","spawnDepth":1,"requestShape":"background","model":"claude-haiku-5-5"` + extra + `}`
	}
	step("no directory yet")
	mkdir(t, dir)
	appendFile(t, file("a1", ".jsonl"), agentLine("one"))
	step("meta late")
	write(t, file("a1", ".meta.json"), meta(false))
	step("meta", "subagent_started a1 toolu_1", "assistant_text a1 toolu_1 one")
	write(t, file("a1", ".meta.json"), meta(true))
	step("finish", "subagent_finished a1 toolu_1")
	step("nothing new")
	write(t, file("a1", ".meta.json"), meta(false))
	step("woken", "subagent_started a1 toolu_1")
	appendFile(t, file("a1", ".jsonl"), agentLine("two"))
	write(t, file("a1", ".meta.json"), meta(true))
	step("finish again", "assistant_text a1 toolu_1 two", "subagent_finished a1 toolu_1")
	appendFile(t, file("a1", ".jsonl"), agentLine("three"))
	step("lines after a finish", "subagent_started a1 toolu_1", "assistant_text a1 toolu_1 three", "subagent_finished a1 toolu_1")

	write(t, file("b2", ".meta.json"), `{"agentType":"general-purpose","description":"inner","toolUseId":"toolu_2","parentAgentId":"a1","spawnDepth":2}`)
	appendFile(t, file("b2", ".jsonl"), agentLine("deep"))
	write(t, file("orphan", ".meta.json"), meta(true))
	s.Flush()
	c.mu.Lock()
	m := c.events[0].Agent
	c.mu.Unlock()
	if m == nil || m.ParentAgentID != "a1" || m.SpawnDepth != 2 || m.Description != "inner" || m.AgentType != "general-purpose" {
		t.Fatalf("meta = %+v", m)
	}
	step("depth 2 and an orphan meta", "subagent_started b2 toolu_2", "assistant_text b2 toolu_2 deep")

	appendFile(t, file("c3", ".jsonl"), agentLine("bare"))
	step("no meta yet")
	now = now.Add(5 * time.Second)
	step("no meta at all", "subagent_started c3 ", "assistant_text c3  bare")
}

func TestSubagentsFromEndSkipHistory(t *testing.T) {
	dir := filepath.Join(sessionDir(t, "s1"), "subagents")
	mkdir(t, dir)
	write(t, filepath.Join(dir, "agent-a1.meta.json"), `{"toolUseId":"toolu_1","finished":true}`)
	write(t, filepath.Join(dir, "agent-a1.jsonl"), agentLine("old"))
	c := &collector{}
	s := NewSubagents(SubagentOptions{Dirs: func() []string { return []string{dir} }, OnEvents: c.add, FromEnd: true})
	s.Flush()
	if got := c.take(); len(got) != 0 {
		t.Fatalf("history = %q", got)
	}
	appendFile(t, filepath.Join(dir, "agent-a1.jsonl"), agentLine("new"))
	s.Flush()
	want := "subagent_started a1 toolu_1,assistant_text a1 toolu_1 new,subagent_finished a1 toolu_1"
	if got := strings.Join(c.take(), ","); got != want {
		t.Fatalf("events = %q", got)
	}
}

func TestFollowersTakeNoLinkAndNoPipe(t *testing.T) {
	session := sessionDir(t, "s1")
	dir := filepath.Join(session, "subagents")
	mkdir(t, dir)
	other := t.TempDir()
	write(t, filepath.Join(other, "agent-x.jsonl"), agentLine("stolen"))
	write(t, filepath.Join(other, "agent-x.meta.json"), `{}`)
	symlink(t, filepath.Join(other, "agent-x.jsonl"), filepath.Join(dir, "agent-link.jsonl"))
	write(t, filepath.Join(dir, "agent-link.meta.json"), `{}`)
	fifo(t, filepath.Join(dir, "agent-pipe.jsonl"))
	write(t, filepath.Join(dir, "agent-pipe.meta.json"), `{}`)
	write(t, filepath.Join(dir, "agent-m.jsonl"), "")
	fifo(t, filepath.Join(dir, "agent-m.meta.json"))
	linked := filepath.Join(sessionDir(t, "s2"), "subagents")
	symlink(t, other, linked)
	piped := filepath.Join(sessionDir(t, "s3"), "subagents")
	fifo(t, piped)

	c := &collector{}
	s := NewSubagents(SubagentOptions{Dirs: func() []string { return []string{dir, linked, piped} }, OnEvents: c.add})
	within(t, time.Second, s.Flush)
	if got := c.take(); len(got) != 0 {
		t.Fatalf("subagents read %q", got)
	}
	for _, path := range []string{filepath.Join(dir, "agent-link.jsonl"), filepath.Join(dir, "agent-pipe.jsonl"), filepath.Join(linked, "agent-x.jsonl")} {
		tl := NewTailer(TailerOptions{Path: func() string { return path }, OnEvents: c.add})
		within(t, time.Second, tl.Flush)
		if got := c.take(); len(got) != 0 {
			t.Fatalf("tailer read %q from %s", got, path)
		}
	}
}

func TestTooManySubagentsAreLoggedOnce(t *testing.T) {
	dir := filepath.Join(sessionDir(t, "s1"), "subagents")
	mkdir(t, dir)
	for i := range maxAgents + 1 {
		write(t, filepath.Join(dir, fmt.Sprintf("agent-%d.jsonl", i)), "")
	}
	var log bytes.Buffer
	old := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&log, nil)))
	t.Cleanup(func() { slog.SetDefault(old) })
	s := NewSubagents(SubagentOptions{Dirs: func() []string { return []string{dir} }})
	s.Flush()
	s.Flush()
	if n := strings.Count(log.String(), "too many subagents"); n != 1 {
		t.Fatalf("logged %d times", n)
	}
}

func TestHugeSubagentFileStaysFlat(t *testing.T) {
	dir := filepath.Join(sessionDir(t, "s1"), "subagents")
	mkdir(t, dir)
	write(t, filepath.Join(dir, "agent-a1.meta.json"), `{}`)
	path := filepath.Join(dir, "agent-a1.jsonl")
	write(t, path, "")
	if err := os.Truncate(path, 1<<30); err != nil {
		t.Fatal(err)
	}
	appendFile(t, path, "\n"+agentLine("after"))
	for name, follower := range map[string]func(func([]Event)) func(){
		"subagents": func(on func([]Event)) func() {
			return NewSubagents(SubagentOptions{Dirs: func() []string { return []string{dir} }, OnEvents: on}).Flush
		},
		"tailer": func(on func([]Event)) func() {
			return NewTailer(TailerOptions{Path: func() string { return path }, OnEvents: on}).Flush
		},
	} {
		c := &collector{}
		flush := follower(c.add)
		var before, after runtime.MemStats
		runtime.GC()
		runtime.ReadMemStats(&before)
		flush()
		if strings.Contains(strings.Join(c.texts(), ""), "after") {
			t.Fatalf("%s: one pass read the whole file", name)
		}
		for range 40 {
			flush()
		}
		runtime.ReadMemStats(&after)
		if got := strings.Join(c.texts(), ""); got != "after" {
			t.Fatalf("%s: texts = %q", name, got)
		}
		// HeapSys counts the blocks and line buffers not collected yet: 56 to 76 MiB for 1 GiB
		// as for 4 GiB. A follower that held the file would take all of its 1 GiB.
		if grown := int64(after.HeapSys) - int64(before.HeapSys); grown > 256<<20 {
			t.Fatalf("%s: memory grew by %d MiB", name, grown>>20)
		}
	}
}
