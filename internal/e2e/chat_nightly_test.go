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
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/szymonrychu/any-agents-session-operator/api/v1alpha1"
	"github.com/szymonrychu/any-agents-session-operator/internal/api"
)

func TestAPlannerAsksAPool(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	st := operate(context.Background(), t, 9)
	check(t, st.k8s.Create(ctx, &v1alpha1.AgentAuth{ObjectMeta: metav1.ObjectMeta{Name: "auth", Namespace: ns},
		Spec: v1alpha1.AgentAuthSpec{Subscription: &v1alpha1.AuthSecret{SecretKeyRef: v1alpha1.SecretKeyRef{Name: "claude", Key: "token"}}}}))
	check(t, st.k8s.Create(ctx, &v1alpha1.AgentsChat{ObjectMeta: metav1.ObjectMeta{Name: "feature-x", Namespace: ns}}))

	call := func(method, path, body string, out any) int {
		t.Helper()
		req, err := http.NewRequestWithContext(ctx, method, st.url+path, strings.NewReader(body))
		check(t, err)
		req.Header.Set("Authorization", "Bearer "+token)
		res, err := http.DefaultClient.Do(req)
		check(t, err)
		defer func() { _ = res.Body.Close() }()
		raw, err := io.ReadAll(res.Body)
		check(t, err)
		if res.StatusCode < 300 {
			check(t, json.Unmarshal(raw, out))
		}
		return res.StatusCode
	}
	// room makes an Agent and its pool in the room.
	room := func(name, agent, scenario string, idle time.Duration, newSessions bool) {
		t.Helper()
		check(t, st.k8s.Create(ctx, &v1alpha1.Agent{ObjectMeta: metav1.ObjectMeta{Name: agent, Namespace: ns},
			Spec: v1alpha1.AgentSpec{AuthRef: "auth", Harness: v1alpha1.Harness{Image: "img:1"},
				IdleTimeout: metav1.Duration{Duration: idle},
				Envs:        []corev1.EnvVar{{Name: "FAKE_CLAUDE_SCENARIO", Value: scenario}}}}))
		pool := &v1alpha1.SessionPool{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns},
			Spec: v1alpha1.SessionPoolSpec{AgentRef: v1alpha1.ObjectName(agent), MaxSessions: 1,
				ChatRefs: []v1alpha1.ChatRef{{Name: "feature-x", AllowNewSessions: newSessions}}}}
		check(t, st.k8s.Create(ctx, pool))
		eventually(t, "the token of the pool "+name, func() bool {
			return st.mgr.GetClient().Get(ctx, client.ObjectKeyFromObject(pool), pool) == nil &&
				meta.IsStatusConditionTrue(pool.Status.Conditions, v1alpha1.ConditionTokenReady)
		})
	}

	room("planners", "planner", `{"turns": [{"match": "^ask", "steps": [`+
		`{"call": "chat_send", "input": {"chat": "feature-x", "pool": "reviewers", "text": "review branch a"}},`+
		`{"text": "asked"}]}]}`, time.Hour, true)
	var planner string
	eventually(t, "the session planner", func() bool {
		var answer api.MessageAnswer
		status := call(http.MethodPost, "/v1/messages", `{"namespace":"`+ns+`","pool":"planners","id":"p1","text":"first"}`, &answer)
		planner = answer.Session
		return status == http.StatusAccepted && planner != ""
	})
	room("reviewers", "reviewer", `{"turns": [{"match": "^Message from", "steps": [`+
		`{"call": "chat_send", "input": {"chat": "feature-x", "session": "`+planner+`", "text": "looks good"}},`+
		`{"text": "sent"}]}]}`, 10*time.Second, false)

	var res *http.Response
	eventually(t, "the event stream of the planner", func() bool {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, st.url+"/v1/events?namespace="+ns+"&session="+planner, nil)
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
	var asked api.MessageAnswer
	if status := call(http.MethodPost, "/v1/messages",
		`{"namespace":"`+ns+`","session":"`+planner+`","id":"p2","text":"ask"}`, &asked); status != http.StatusAccepted {
		t.Fatalf("message: %d", status)
	}

	var run api.RunView
	eventually(t, "the run of the reviewer in the history", func() bool {
		var list api.RunList
		if call(http.MethodGet, "/v1/history?pool=reviewers", "", &list) != http.StatusOK || len(list.Runs) == 0 {
			return false
		}
		run = list.Runs[0]
		return true
	})
	if run.Trigger == nil || run.Trigger.Kind != "chat" || run.Trigger.Name != "feature-x" || run.Trigger.From != planner {
		t.Errorf("trigger of the run: %+v", run.Trigger)
	}
	var content struct {
		Events []struct{ Type, Text string }
	}
	if status := call(http.MethodGet, "/v1/history/"+run.UID+"/1", "", &content); status != http.StatusOK {
		t.Fatalf("history: %d", status)
	}
	prompt := "Message from the agent " + planner + " (planner) in the chat feature-x:\nreview branch a\n" +
		"To answer, call chat_send with chat \"feature-x\" and session \"" + planner + "\".\n" +
		"Without that call the other agent gets no answer."
	var typed []string
	for _, e := range content.Events {
		if e.Type == "user.message" {
			typed = append(typed, e.Text)
		}
	}
	if len(typed) == 0 || typed[0] != prompt {
		t.Errorf("first prompt of the reviewer: %q", typed)
	}
	answered := "echo: Message from the agent " + run.Session + " (reviewer) in the chat feature-x:\nlooks good\n"
	eventually(t, "the planner to answer the message", func() bool {
		return slices.ContainsFunc(out.all(), func(e event) bool {
			return e.kind == "agent.message" && strings.HasPrefix(e.text, answered)
		})
	})

	var log api.ChatMessageList
	if status := call(http.MethodGet, "/v1/chats/"+ns+"/feature-x/messages", "", &log); status != http.StatusOK ||
		len(log.Messages) != 2 {
		t.Fatalf("messages: %d %+v", status, log)
	}
	// Newest first.
	back, there := log.Messages[0], log.Messages[1]
	if there.Text != "review branch a" || back.Text != "looks good" || len(there.To) != 1 || len(back.To) != 1 {
		t.Fatalf("messages: %+v", log.Messages)
	}
	// The same two sessions, each with its uid and run on both sides.
	if there.From.Session != planner || there.From.SessionUID == "" || there.From.Run != 1 ||
		there.To[0].Session != run.Session || there.To[0].SessionUID != run.UID || there.To[0].Run != 1 ||
		back.From != there.To[0] || back.To[0] != there.From {
		t.Errorf("sides: %+v", log.Messages)
	}
}
