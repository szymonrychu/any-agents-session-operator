//go:build linux && nightly

package e2e_test

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/szymonrychu/any-agents-session-operator/api/v1alpha1"
	"github.com/szymonrychu/any-agents-session-operator/internal/api"
)

func TestAnAgentCompactsAndClosesItself(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	st := operate(context.Background(), t, 8)
	check(t, st.k8s.Create(ctx, &v1alpha1.AgentAuth{ObjectMeta: metav1.ObjectMeta{Name: "auth", Namespace: ns},
		Spec: v1alpha1.AgentAuthSpec{Subscription: &v1alpha1.AuthSecret{SecretKeyRef: v1alpha1.SecretKeyRef{Name: "claude", Key: "token"}}}}))

	// call returns the status and the body of a call of the admin.
	call := func(method, path, body string) (int, string) {
		t.Helper()
		req, err := http.NewRequestWithContext(ctx, method, st.url+path, strings.NewReader(body))
		check(t, err)
		req.Header.Set("Authorization", "Bearer "+token)
		res, err := http.DefaultClient.Do(req)
		check(t, err)
		defer func() { _ = res.Body.Close() }()
		raw, err := io.ReadAll(res.Body)
		check(t, err)
		return res.StatusCode, string(raw)
	}
	// message sends one and returns the Session that has it, "" while it waits for a slot.
	message := func(target, to, id, text string) string {
		t.Helper()
		var answer api.MessageAnswer
		status, body := call(http.MethodPost, "/v1/messages",
			`{"namespace":"`+ns+`","`+target+`":"`+to+`","id":"`+id+`","text":"`+text+`"}`)
		if status != http.StatusAccepted || json.Unmarshal([]byte(body), &answer) != nil {
			t.Fatalf("message %s: %d %s", id, status, body)
		}
		return answer.Session
	}

	// start runs an Agent with a pool of 1, its first event on the slot and a second one behind it.
	start := func(name, closing string) string {
		t.Helper()
		scenario := `{"turns": [` +
			`{"match": "^first", "steps": [{"call": "self_command", "input": {"command": "/compact keep 7", "next": "carry on"}}, {"text": "compacting"}]},` +
			`{"match": "^carry on", "steps": [` + closing + `{"await_input": true}, {"text": "done here"}]}]}`
		check(t, st.k8s.Create(ctx, &v1alpha1.Agent{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns},
			Spec: v1alpha1.AgentSpec{AuthRef: "auth", Harness: v1alpha1.Harness{Image: "img:1"},
				IdleTimeout: metav1.Duration{Duration: time.Hour},
				SelfCommand: &v1alpha1.SelfCommand{Enabled: true, AllowedCommands: []v1alpha1.AllowedCommand{"compact *", "self-close"}},
				Envs:        []corev1.EnvVar{{Name: "FAKE_CLAUDE_SCENARIO", Value: scenario}}}}))
		check(t, st.k8s.Create(ctx, &v1alpha1.SessionPool{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns},
			Spec: v1alpha1.SessionPoolSpec{AgentRef: v1alpha1.ObjectName(name), MaxSessions: 1}}))
		var session string
		eventually(t, "the session of "+name, func() bool {
			status, _ := call(http.MethodGet, "/v1/pools/"+ns+"/"+name+"/queue", "")
			if status != http.StatusOK {
				return false
			}
			session = message("pool", name, name+"-1", "first")
			return session != ""
		})
		if got := message("pool", name, name+"-2", "second"); got != "" {
			t.Fatalf("the second event of %s did not wait: %s", name, got)
		}
		return session
	}
	// follow collects the events of a Session.
	follow := func(session string) *stream {
		t.Helper()
		var res *http.Response
		eventually(t, "the event stream of "+session, func() bool {
			req, err := http.NewRequestWithContext(ctx, http.MethodGet, st.url+"/v1/events?namespace="+ns+"&session="+session, nil)
			check(t, err)
			req.Header.Set("Authorization", "Bearer "+token)
			res, err = http.DefaultClient.Do(req)
			check(t, err)
			if res.StatusCode != http.StatusOK {
				_ = res.Body.Close()
				return false
			}
			return true
		})
		t.Cleanup(func() { _ = res.Body.Close() })
		out := &stream{}
		go out.read(res.Body)
		return out
	}
	seen := func(s *stream, kind, text string) func() bool {
		return func() bool {
			return slices.ContainsFunc(s.all(), func(e event) bool { return e.kind == kind && e.text == text })
		}
	}

	closes := start("closes", `{"call": "self_close", "input": {"explanation": "nothing left"}},`)
	stays := start("stays", "")
	closing, staying := follow(closes), follow(stays)
	eventually(t, "the call of self_close", seen(closing, "agent.tool_result", "The session ends when this reply is over. Finish it now."))
	message("session", closes, "during", "meanwhile")
	eventually(t, "the turn of the next message", seen(staying, "user.message", "carry on"))
	message("session", stays, "during-stays", "meanwhile")

	eventually(t, "the last reply without the call", seen(staying, "agent.message", "echo: meanwhile"))
	replied := time.Now()

	type run struct{ UID, Session, Reason, Message string }
	var ended run
	eventually(t, "the run in the history", func() bool {
		var list struct{ Runs []run }
		status, body := call(http.MethodGet, "/v1/history?pool=closes", "")
		if status != http.StatusOK || json.Unmarshal([]byte(body), &list) != nil {
			return false
		}
		i := slices.IndexFunc(list.Runs, func(r run) bool { return r.Session == closes })
		if i >= 0 {
			ended = list.Runs[i]
		}
		return i >= 0
	})
	if ended.Reason != "self_closed" || ended.Message != "nothing left" {
		t.Errorf("run: %+v", ended)
	}
	var content struct {
		Events []struct{ Type, Text string }
	}
	status, body := call(http.MethodGet, "/v1/history/"+ended.UID+"/1", "")
	if status != http.StatusOK {
		t.Fatalf("history: %d %s", status, body)
	}
	check(t, json.Unmarshal([]byte(body), &content))
	var got []string
	for _, e := range content.Events {
		got = append(got, e.Type+" "+e.Text)
	}
	// The wrapper publishes the wish at once, ahead of what it still reads from the transcript.
	if !slices.Contains(got, "session.close_requested nothing left") {
		t.Errorf("history lacks the wish: %q", got)
	}
	// In this order: the command, the next message, the one sent meanwhile and its answer.
	at := 0
	for _, want := range []string{"turn.started /compact keep 7", "user.message carry on", "agent.message echo: meanwhile"} {
		i := slices.Index(got[at:], want)
		if i < 0 {
			t.Fatalf("history lacks %q, or not in this order: %q", want, got)
		}
		at += i
	}
	var second string
	eventually(t, "the second event on the free slot", func() bool {
		second = message("pool", "closes", "closes-2", "second")
		return second != ""
	})
	eventually(t, "the second event answered", seen(follow(second), "agent.message", "echo: second"))

	// The control: the same without self_close holds the slot.
	time.Sleep(time.Until(replied.Add(5 * time.Second)))
	if got := message("pool", "stays", "stays-2", "second"); got != "" {
		t.Errorf("the second event of stays has a session: %s", got)
	}
	check(t, st.k8s.Get(ctx, client.ObjectKey{Namespace: ns, Name: stays}, &v1alpha1.Session{}))
}
