package controller_test

import (
	"context"
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/config"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	"github.com/szymonrychu/any-agents-session-operator/api/v1alpha1"
	"github.com/szymonrychu/any-agents-session-operator/internal/controller"
	"github.com/szymonrychu/any-agents-session-operator/internal/render"
)

func TestARoomIsNeeded(t *testing.T) {
	on := render.Gateway{Service: "aaso-chat", Port: 8070, Key: []byte("0123456789abcdef0123456789abcdef")}
	for name, c := range map[string]struct {
		room   v1alpha1.ObjectName
		chat   render.Gateway
		server bool
		why    string
	}{
		"missing room": {room: "gone", chat: on, why: `"gone" not found`},
		"chat off":     {room: "feature", why: "the chat is off: set chat.enabled in the chart"},
		"server named session": {room: "feature", chat: on, server: true,
			why: "mcpServerRefs: session is the name of the wrapper's own MCP server, which chatRefs turns on"},
	} {
		w := newWorld(t)
		w.rec.Chat, w.rec.Gateway = c.chat, on
		w.create(&v1alpha1.AgentsChat{ObjectMeta: w.meta("feature")})
		if c.server {
			w.create(&v1alpha1.AgentMcpServer{ObjectMeta: w.meta("session"), Spec: v1alpha1.McpServerSpec{URL: "http://docs.elsewhere.svc:8080/mcp"}})
			agent := &v1alpha1.Agent{}
			must(t, w.get("a", agent))
			agent.Spec.McpServerRefs = []v1alpha1.McpServerRef{{Name: "session"}}
			must(t, k8s.Update(context.Background(), agent))
		}
		w.create(&v1alpha1.Session{ObjectMeta: w.meta("s"), Spec: v1alpha1.SessionSpec{
			AgentRef: "a", Prompt: "hello", ChatRefs: []v1alpha1.ChatRef{{Name: c.room}},
		}})
		w.slots.grant("s-1")
		w.reconcile("s")
		if got := w.session("s").Status; got.Phase != v1alpha1.PhaseFailed || !strings.Contains(got.Message, c.why) || len(w.jobs()) != 0 {
			t.Errorf("%s: %+v", name, got)
		}
	}
}

func TestAgentsChatAccepted(t *testing.T) {
	// accepted runs the controllers over one room and waits for its condition.
	accepted := func(chatOn bool, spec v1alpha1.AgentsChatSpec, status metav1.ConditionStatus, why string) {
		t.Helper()
		w := newWorld(t)
		mgr, err := ctrl.NewManager(cfg, ctrl.Options{
			Scheme:     scheme,
			Metrics:    metricsserver.Options{BindAddress: "0"},
			Cache:      cache.Options{DefaultNamespaces: map[string]cache.Config{w.ns: {}}},
			Controller: config.Controller{SkipNameValidation: ptr.To(true)},
		})
		must(t, err)
		must(t, controller.SetupConditions(mgr, map[string]string{"app": "operator"}, chatOn))
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() { done <- mgr.Start(ctx) }()
		defer func() {
			cancel()
			must(t, <-done)
		}()
		w.create(&v1alpha1.AgentsChat{ObjectMeta: w.meta("feature"), Spec: spec})
		eventually(t, "the room "+string(status)+" "+why, func() bool {
			room := &v1alpha1.AgentsChat{}
			if w.get("feature", room) != nil {
				return false
			}
			c := meta.FindStatusCondition(room.Status.Conditions, v1alpha1.ConditionAccepted)
			return c != nil && c.Status == status && strings.Contains(c.Message, why)
		})
	}
	accepted(true, v1alpha1.AgentsChatSpec{}, metav1.ConditionTrue, "")
	accepted(true, v1alpha1.AgentsChatSpec{FollowupPrompt: "{{ .text"}, metav1.ConditionFalse, "followupPrompt: ")
	accepted(false, v1alpha1.AgentsChatSpec{}, metav1.ConditionFalse, "the chat is off: set chat.enabled in the chart")
}
