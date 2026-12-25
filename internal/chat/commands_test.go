package chat_test

import (
	"errors"
	"slices"
	"strings"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/szymonrychu/any-agents-session-operator/api/v1alpha1"
	"github.com/szymonrychu/any-agents-session-operator/internal/chat"
	"github.com/szymonrychu/any-agents-session-operator/internal/queue"
)

// The "@" cases of the connector's TestNeutralize, and ours.
func TestAtWords(t *testing.T) {
	for _, text := range []string{
		"@alice hi", "@robot hello", "a@example.org", "https://example.org/@user/post", "@alice: ok",
		"@Makefile @bob:example.com x(@/a `@/b`",
		"@jan.kowalski hej, @anna.nowak: ok, kto? @ola.k @anna.h",
		"@example.com @10:30 spotkanie @bob:jutro @db:users",
		`@agent @agent smith @agentka @agent- @Agent-tester @"agent-x" @"tester (Agent)"`,
		"`@x.txt`", "(@/a)", "a\u200b@/x",
	} {
		if got := chat.AtWords(text); len(got) != 0 {
			t.Errorf("%q: %q, want none", text, got)
		}
	}
	for text, want := range map[string][]string{
		"@/etc/hosts":                 {"@/etc/hosts"},
		"see @../x":                   {"@../x"},
		"@~/k, @.env and @notes.md.":  {"@~/k,", "@.env", "@notes.md."},
		"ok\u3002@a/b \x1b@c/d":       {"@a/b", "@c/d"},
		`@"my file.txt" @db:file://x`: {`@"my file.txt"`, "@db:file://x"},
		"@application.properties @x.dockerignore @SECRET.TXT": {"@application.properties", "@x.dockerignore", "@SECRET.TXT"},
		"@\x01.. @secret\x01.txt":                             {"@..", "@secret.txt"},
		" \u200b@/x":                                          {"@/x"},
		"see \ufe0f@/a \u034f@/b \u3164@/c":                   {"@/a", "@/b", "@/c"},
		"@\ufeffsecret.txt":                                   {"@secret.txt"},
		"a\u0085@x.txt\u0085b":                                {"@x.txt"},
		"\ufe0f@agent-reviewer":                               {"@agent-reviewer"},
		"@agent-reviewer":                                     {"@agent-reviewer"},
		`@agent-tester, @agent-general-purpose. @"tester (agent)"`: {
			"@agent-tester,", "@agent-general-purpose.", `@"tester (agent)"`,
		},
	} {
		if got := chat.AtWords(text); !slices.Equal(got, want) {
			t.Errorf("%q: %q, want %q", text, got, want)
		}
	}
}

func TestCommandsInARoom(t *testing.T) {
	w := newWorld(t)
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	on := v1alpha1.AgentsChatSpec{EnableSlashCommands: true, EnableAtCommands: true, EnableExclCommands: true}
	followup := func(p string) v1alpha1.AgentsChatSpec { return v1alpha1.AgentsChatSpec{FollowupPrompt: p} }
	for name, spec := range map[string]v1alpha1.AgentsChatSpec{
		"plain":  {},
		"bare":   followup("{{ .text }}"),
		"review": followup("/review {{ .text }}"),
		"git":    followup("!git log {{ .text }}"),
		"docs":   followup("Read @docs/a.md, then: {{ .text }}"),
		"join":   followup("see @{{ .text }}"),
		"under":  followup("see @docs/{{ .text }}"),
		"slash":  followup("/{{ .text }}"),
		"excl":   followup("!{{ .text }}"),
		"cond":   followup(`{{ if eq .text "hi" }}/compact{{ else }}{{ .text }}{{ end }}`),
		"swap":   followup(`{{ if gt (len .text) 3 }}{{ .text }}{{ else }}@/own.txt{{ end }}`),
		"on":     on,
		"slashy": {EnableSlashCommands: true},
	} {
		check(w.rooms.Client.Create(t.Context(), &v1alpha1.AgentsChat{
			ObjectMeta: metav1.ObjectMeta{Namespace: "team", Name: name}, Spec: spec,
		}))
		w.me.Spec.ChatRefs = append(w.me.Spec.ChatRefs, v1alpha1.ChatRef{Name: v1alpha1.ObjectName(name)})
	}
	check(w.rooms.Client.Create(t.Context(), &v1alpha1.SessionPool{
		ObjectMeta: metav1.ObjectMeta{Namespace: "team", Name: "helpers"},
		Spec:       v1alpha1.SessionPoolSpec{AgentRef: "coder", ChatRefs: refs("on", "slashy")},
	}))
	check(w.rooms.Client.Create(t.Context(), &v1alpha1.Session{
		ObjectMeta: metav1.ObjectMeta{Namespace: "team", Name: "peer", UID: "uid-peer"},
		Spec: v1alpha1.SessionSpec{AgentRef: "coder", ChatRefs: refs("plain", "bare", "review", "git", "docs", "join",
			"under", "slash", "excl", "cond", "swap", "on", "slashy")},
		Status: v1alpha1.SessionStatus{Phase: v1alpha1.PhaseRunning},
	}))
	w.queue.living = append(w.queue.living, queue.Living{
		Ref: queue.SessionRef{Namespace: "team", Name: "peer"}, UID: "uid-peer",
	})

	const (
		slash = "slash_commands_not_allowed"
		excl  = "excl_commands_not_allowed"
		at    = "at_commands_not_allowed"
		// The prompt of the room around the text.
		wrapped = "Message from the agent me (coder) in the chat "
	)
	for _, c := range []struct {
		room, text string
		pool       bool
		code, want string // want: the prompt, or wrapped
	}{
		{room: "plain", text: "/compact", want: wrapped},
		{room: "plain", text: "!ls", want: wrapped},
		{room: "plain", text: "mail joe@example.org, @alice", want: wrapped},
		{room: "plain", text: "see @/etc/hostname", code: at},
		{room: "plain", text: "@agent-reviewer", code: at},
		{room: "bare", text: "/compact", code: slash},
		{room: "bare", text: " \u200b/compact", code: slash},
		{room: "bare", text: "!ls", code: excl},
		{room: "bare", text: "\u200b!\x07ls", code: excl},
		{room: "bare", text: " !ls", want: " !ls"},
		{room: "bare", text: "look at /etc/hosts at 10:30, @alice:example.org!", want: "look at /etc/hosts at 10:30, @alice:example.org!"},
		{room: "review", text: "x", want: "/review x"},
		{room: "review", text: "/compact", want: "/review /compact"},
		{room: "git", text: "--oneline", want: "!git log --oneline"},
		{room: "docs", text: "hi @alice", want: "Read @docs/a.md, then: hi @alice"},
		{room: "docs", text: "and @docs/a.md", code: at},
		{room: "join", text: "/etc/hostname", code: at},
		{room: "join", text: "alice", want: "see @alice"},
		{room: "under", text: "../../etc/hostname", code: at},
		{room: "slash", text: "compact", code: slash},
		{room: "excl", text: "x ; ls", code: excl},
		{room: "cond", text: "/clear", code: slash},
		{room: "swap", text: "@/etc/hostname", code: at},
		{room: "slashy", text: "/compact @/etc/hostname", code: at},
		{room: "slashy", text: "!ls", want: wrapped},
		{room: "on", text: " /compact", want: "/compact"},
		{room: "on", text: "!npm i @types/node", want: "!npm i @types/node"},
		{room: "on", text: "!ls", pool: true, want: wrapped},
		{room: "on", text: "see @/etc/hostname", want: wrapped},
		{room: "on", text: "/exit", code: "blocked_command"},
	} {
		before := len(w.queue.sent)
		var err error
		if c.pool {
			_, err = w.rooms.Start(t.Context(), w.me, c.room, "helpers", "", c.text)
		} else {
			_, err = w.rooms.Send(t.Context(), w.me, chat.SendRequest{Chat: c.room, Text: c.text, Session: "peer"})
		}
		var refused chat.Error
		switch {
		case c.code != "":
			if !errors.As(err, &refused) || refused.Code != c.code || len(w.queue.sent) != before {
				t.Errorf("%s %q: %v, want %s and nothing stored", c.room, c.text, err, c.code)
			}
		case err != nil:
			t.Errorf("%s %q: %v", c.room, c.text, err)
		default:
			got := w.queue.sent[before]
			ok := got.Prompt == c.want
			if c.want == wrapped {
				ok = strings.HasPrefix(got.Prompt, wrapped+c.room+":\n"+c.text+"\n")
			}
			if !ok || got.Message.Text != c.text {
				t.Errorf("%s %q: prompt %q, text %q", c.room, c.text, got.Prompt, got.Message.Text)
			}
		}
	}

	_, err := w.rooms.Send(t.Context(), w.me, chat.SendRequest{Chat: "plain", Text: "see @/etc/hostname", Session: "peer"})
	const want = `"@/etc/hostname" would act in the receiver's session, which this chat does not allow; put it in backticks`
	var refused chat.Error
	if !errors.As(err, &refused) || refused.Text != want {
		t.Errorf("the refusal of an @: %v", err)
	}
}
