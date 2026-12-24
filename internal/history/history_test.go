package history_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"iter"
	"reflect"
	"strings"
	"testing"

	"github.com/szymonrychu/any-agents-session-operator/internal/archive"
	"github.com/szymonrychu/any-agents-session-operator/internal/history"
)

var key = archive.SessionKey{Namespace: "ns", Name: "s", UID: "u"}

const run = 2

type sliceLog []archive.Event

func (l sliceLog) RunEvents(_ context.Context, _ archive.SessionKey, _ int, after int64) iter.Seq2[archive.Event, error] {
	return func(yield func(archive.Event, error) bool) {
		for _, e := range l {
			if e.Seq > after && !yield(e, nil) {
				return
			}
		}
	}
}

func event(seq int64, data string) archive.Event {
	return archive.Event{Run: run, Seq: seq, Data: json.RawMessage(data)}
}

func object(t *testing.T, data []byte) map[string]any {
	t.Helper()
	var out map[string]any
	if err := json.Unmarshal(data, &out); err != nil {
		t.Fatalf("not a JSON object: %v: %s", err, data)
	}
	return out
}

func read(t *testing.T, l history.Log, q history.Query) history.Page {
	t.Helper()
	p, err := history.Read(context.Background(), l, key, run, q)
	if err != nil {
		t.Fatal(err)
	}
	return p
}

// pages reads until there is no Next.
func pages(t *testing.T, l history.Log, q history.Query) []history.Page {
	t.Helper()
	var out []history.Page
	for {
		p := read(t, l, q)
		out = append(out, p)
		if p.Next == nil {
			return out
		}
		if *p.Next <= q.After {
			t.Fatalf("next %d does not move past %d", *p.Next, q.After)
		}
		q.After = *p.Next
	}
}

func ids(t *testing.T, ps ...history.Page) []string {
	t.Helper()
	var out []string
	for _, p := range ps {
		for _, e := range p.Events {
			out = append(out, object(t, e)["id"].(string))
		}
	}
	return out
}

func query(view history.View) history.Query {
	return history.Query{View: view, After: -1, PageBytes: 1 << 30, ReadBytes: 1 << 30}
}

func TestPagesReturnEveryEventOnce(t *testing.T) {
	types := []string{"user.message", "agent.tool_use", "agent.tool_result", "agent.thinking", "agent.usage", "turn.completed"}
	var l sliceLog
	for i := range 500 {
		seq := int64(i)
		if i >= 200 {
			seq += 50 // a gap
		}
		size := i * 7 % 600
		if i == 300 {
			size = 1 << 20
		}
		l = append(l, event(seq, fmt.Sprintf(`{"type":%q,"text":%q,"input":{"a":1}}`, types[i%len(types)], strings.Repeat("x", size))))
	}
	l = append(l, archive.RunComplete())
	for _, view := range []history.View{history.Short, history.Full} {
		t.Run(string(view), func(t *testing.T) {
			all := read(t, l, query(view))
			if all.Next != nil {
				t.Fatal("one large page has a next")
			}
			q := query(view)
			q.PageBytes, q.ReadBytes = 2000, 5000
			ps := pages(t, l, q)
			if got, want := ids(t, ps...), ids(t, all); !reflect.DeepEqual(got, want) {
				t.Fatalf("ids differ: %d and %d", len(got), len(want))
			}
			for _, p := range ps {
				size := len(p.Events) - 1 // the commas
				for _, e := range p.Events {
					size += len(e)
				}
				if size > q.PageBytes && len(p.Events) > 1 {
					t.Fatalf("page of %d bytes with %d events", size, len(p.Events))
				}
			}
		})
	}
}

func TestReadBytesEndAPage(t *testing.T) {
	var l sliceLog
	for seq := range int64(100) {
		l = append(l, event(seq, `{"type":"agent.thinking","text":"hm"}`))
	}
	q := query(history.Short)
	q.ReadBytes = 200
	ps := pages(t, l, q)
	if len(ps) < 3 {
		t.Fatalf("%d pages", len(ps))
	}
	for _, p := range ps {
		if len(p.Events) != 0 || p.Events == nil {
			t.Fatalf("events: %#v", p.Events)
		}
	}
}

func TestShortForm(t *testing.T) {
	// é is two bytes: it stands across byte 4096 and is character 200 or 201.
	below, above := strings.Repeat("a", 4094)+"é", strings.Repeat("a", 4095)+"é"
	short, long := strings.Repeat("a", 199)+"é", strings.Repeat("a", 199)+"éz"
	cases := []struct {
		name, data, want string
	}{
		{"user message", `{"type":"user.message","seq":1,"time":"T","turn_id":"t1","agent_id":"a1","source":"user","message_id":"m","text":"` + below + `"}`,
			`{"type":"user.message","time":"T","turn_id":"t1","agent_id":"a1","source":"user","text":"` + below + `"}`},
		{"long agent message", `{"type":"agent.message","text":"` + above + `","model":"m","truncated":true}`,
			`{"type":"agent.message","text":"` + above[:4095] + `","cut":true,"bytes":4097,"truncated":true}`},
		{"compacted with bytes of its own", `{"type":"session.compacted","text":"` + above + `","bytes":9000}`,
			`{"type":"session.compacted","text":"` + above[:4095] + `","cut":true,"bytes":9000}`},
		{"close requested", `{"type":"session.close_requested","time":"T","text":"done"}`,
			`{"type":"session.close_requested","time":"T","text":"done"}`},
		{"slash command", `{"type":"turn.started","source":"user","text":"/clear"}`,
			`{"type":"turn.started","source":"user","text":"/clear"}`},
		{"turn started without text", `{"type":"turn.started","source":"user"}`, ""},
		{"tool use", `{"type":"agent.tool_use","tool_use_id":"tu","name":"Bash","input":{"c":"ls <a>"}}`,
			`{"type":"agent.tool_use","tool_use_id":"tu","name":"Bash","input":"{\"c\":\"ls <a>\"}"}`},
		{"long tool use", `{"type":"agent.tool_use","tool_use_id":"tu","name":"` + long + `","input":{"c":"` + long + `"}}`,
			`{"type":"agent.tool_use","tool_use_id":"tu","name":"` + short + `","input":"{\"c\":\"` + strings.Repeat("a", 194) + `","cut":true,"bytes":210}`},
		{"tool result", `{"type":"agent.tool_result","tool_use_id":"tu","name":"Bash","is_error":true,"text":"` + short + `"}`,
			`{"type":"agent.tool_result","tool_use_id":"tu","name":"Bash","is_error":true,"text":"` + short + `","bytes":201}`},
		{"long tool result", `{"type":"agent.tool_result","tool_use_id":"tu","text":"` + long + `","bytes":5000,"truncated":true}`,
			`{"type":"agent.tool_result","tool_use_id":"tu","text":"` + short + `","bytes":5000,"cut":true,"truncated":true}`},
		{"turn completed", `{"type":"turn.completed","duration_ms":5,"text":"bye"}`,
			`{"type":"turn.completed","duration_ms":5}`},
		{"turn failed", `{"type":"turn.failed","reason":"` + short + `","duration_ms":0}`,
			`{"type":"turn.failed","reason":"` + short + `","duration_ms":0}`},
		{"turn interrupted", `{"type":"turn.interrupted","reason":"` + long + `"}`,
			`{"type":"turn.interrupted","reason":"` + short + `","cut":true}`},
		{"subagent finished", `{"type":"subagent.finished","parent_tool_use_id":"tu","parent_agent_id":"p","agent_type":"x","description":"` + long + `","reason":"done","model":"m","depth":1}`,
			`{"type":"subagent.finished","parent_tool_use_id":"tu","parent_agent_id":"p","agent_type":"x","description":"` + short + `","reason":"done","cut":true}`},
		{"usage", `{"type":"agent.usage","usage":{}}`, ""},
		{"thinking", `{"type":"agent.thinking","text":"hm"}`, ""},
		{"confirmed", `{"type":"message.confirmed","text":"x"}`, ""},
		{"hook", `{"type":"hook.finished","hook":"h"}`, ""},
		{"no object", `[1]`, ""},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got := read(t, sliceLog{event(7, c.data)}, query(history.Short)).Events
			if c.want == "" {
				if len(got) != 0 {
					t.Fatalf("got %s", got[0])
				}
				return
			}
			if len(got) != 1 {
				t.Fatalf("%d events", len(got))
			}
			want := object(t, []byte(c.want))
			want["id"] = "2.7"
			if g := object(t, got[0]); !reflect.DeepEqual(g, want) {
				t.Fatalf("got  %v\nwant %v", g, want)
			}
		})
	}
}

func TestTypesAndSingleEvents(t *testing.T) {
	l := sliceLog{
		event(0, `{"type":"run.continued"}`),
		event(1, `{"type":"agent.message","text":"<hi>","id":"9.9","run":9}`),
		event(3, `{"type":"agent.thinking","text":"hm"}`),
	}
	for view, want := range map[history.View][]string{history.Short: {"2.1"}, history.Full: {"2.1", "2.3"}} {
		q := query(view)
		q.Types = []string{"agent.message", "agent.thinking"}
		if got := ids(t, read(t, l, q)); !reflect.DeepEqual(got, want) {
			t.Errorf("%s: %v", view, got)
		}
	}
	for seq, want := range map[int64]string{
		0: `{"type":"run.continued","id":"2.0","run":2}`,
		1: `{"type":"agent.message","text":"<hi>","id":"2.1","run":2}`,
	} {
		got, err := history.Event(context.Background(), l, key, run, seq)
		if err != nil {
			t.Fatal(err)
		}
		if g := object(t, got); !reflect.DeepEqual(g, object(t, []byte(want))) {
			t.Errorf("seq %d: %s", seq, got)
		}
		if strings.Contains(string(got), `\u003c`) {
			t.Errorf("HTML escaped: %s", got)
		}
	}
	// An event over EventBytes is named, not sent.
	q := query(history.Full)
	q.EventBytes = 50
	page := read(t, l, q)
	want := `{"id":"2.1","type":"agent.message","bytes":57,"cut":true}`
	if got := object(t, page.Events[1]); !reflect.DeepEqual(got, object(t, []byte(want))) {
		t.Errorf("large event: %s", page.Events[1])
	}
	if got := object(t, page.Events[0]); got["cut"] != nil {
		t.Errorf("small event cut: %s", page.Events[0])
	}
	for _, seq := range []int64{2, 4} {
		if _, err := history.Event(context.Background(), l, key, run, seq); !errors.Is(err, archive.ErrNotFound) {
			t.Errorf("seq %d: %v", seq, err)
		}
	}
}

func TestPreview(t *testing.T) {
	for _, c := range []struct {
		text string
		n    int
		want string
		cut  bool
	}{{"aé", 2, "aé", false}, {"aébc", 2, "aé", true}} {
		if got, cut := history.Preview(c.text, c.n); got != c.want || cut != c.cut {
			t.Errorf("Preview(%q, %d) = %q, %v", c.text, c.n, got, cut)
		}
	}
}
