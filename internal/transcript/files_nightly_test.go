//go:build nightly

package transcript

import (
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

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
