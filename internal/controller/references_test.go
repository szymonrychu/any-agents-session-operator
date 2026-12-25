package controller_test

import (
	"fmt"
	"strings"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"github.com/szymonrychu/any-agents-session-operator/api/v1alpha1"
	"github.com/szymonrychu/any-agents-session-operator/internal/controller"
)

func named(name string) metav1.ObjectMeta { return metav1.ObjectMeta{Name: name, Namespace: "n"} }

// referenced is one object of each of the seven kinds, the Agent linking the four it can.
func referenced() []client.Object {
	return []client.Object{
		&v1alpha1.Agent{ObjectMeta: named("a"), Spec: v1alpha1.AgentSpec{
			AuthRef:             "login",
			McpServerRefs:       []v1alpha1.McpServerRef{{Name: "docs"}, {Name: "code"}},
			McpToolOverrideRefs: []v1alpha1.ObjectName{"short"},
			EgressRefs:          []v1alpha1.ObjectName{"web"},
		}},
		&v1alpha1.AgentAuth{ObjectMeta: named("login")},
		&v1alpha1.AgentMcpServer{ObjectMeta: named("docs")},
		&v1alpha1.AgentMcpServer{ObjectMeta: named("code")},
		&v1alpha1.AgentMcpServerToolOverride{ObjectMeta: named("short")},
		&v1alpha1.AgentHttpEgress{ObjectMeta: named("web")},
		&v1alpha1.SessionPool{ObjectMeta: named("p")},
		&v1alpha1.AgentsChat{ObjectMeta: named("one")},
		&v1alpha1.AgentsChat{ObjectMeta: named("two")},
	}
}

var spec = v1alpha1.SessionSpec{AgentRef: "a", PoolRef: "p", ChatRefs: []v1alpha1.ChatRef{{Name: "one"}, {Name: "two"}}}

func TestWhatASessionNeeds(t *testing.T) {
	missing := func(without ...string) string {
		t.Helper()
		b := fake.NewClientBuilder().WithScheme(scheme)
		for _, o := range referenced() {
			if !strings.Contains(" "+strings.Join(without, " ")+" ", " "+o.GetName()+" ") {
				b.WithObjects(o)
			}
		}
		got, err := controller.Missing(t.Context(), b.Build(), "n", spec)
		must(t, err)
		return got
	}
	for without, want := range map[string]string{
		"":      "",
		"a":     `Agent "a" is missing`,
		"login": `AgentAuth "login" of Agent "a" is missing`,
		"docs":  `AgentMcpServer "docs" of Agent "a" is missing`,
		"short": `AgentMcpServerToolOverride "short" of Agent "a" is missing`,
		"web":   `AgentHttpEgress "web" of Agent "a" is missing`,
		"p":     `SessionPool "p" is missing`,
		"two":   `AgentsChat "two" is missing`,
	} {
		if got := missing(without); got != want {
			t.Errorf("without %q: %q", without, got)
		}
	}
	if got := missing("login", "one"); got != `AgentAuth "login" of Agent "a" is missing; AgentsChat "one" is missing` {
		t.Error(got)
	}
}

func TestWhoUsesAnObject(t *testing.T) {
	now := metav1.Now()
	condition := func(kind string) []metav1.Condition {
		return []metav1.Condition{{Type: kind, Status: metav1.ConditionTrue}}
	}
	session := func(name string, change func(*v1alpha1.Session)) *v1alpha1.Session {
		s := &v1alpha1.Session{ObjectMeta: named(name), Spec: spec}
		if change != nil {
			change(s)
		}
		return s
	}
	usedBy := func(kind, name string, sessions ...*v1alpha1.Session) string {
		t.Helper()
		b := fake.NewClientBuilder().WithScheme(scheme).WithObjects(referenced()...)
		for _, s := range sessions {
			b.WithObjects(s)
		}
		got, err := controller.UsedBy(t.Context(), b.Build(), kind, "n", name)
		must(t, err)
		return got
	}
	for state, c := range map[string]struct {
		uses   bool
		change func(*v1alpha1.Session)
	}{
		"no status": {true, nil},
		"queued":    {true, func(s *v1alpha1.Session) { s.Status.Phase = v1alpha1.PhaseQueued }},
		"running":   {true, func(s *v1alpha1.Session) { s.Status.Phase = v1alpha1.PhaseRunning }},
		"start failed": {true, func(s *v1alpha1.Session) {
			s.Status.Phase, s.Status.Conditions = v1alpha1.PhaseFailed, condition(controller.ConditionStartFailed)
		}},
		"interrupted": {true, func(s *v1alpha1.Session) {
			s.Status.Phase, s.Status.Conditions = v1alpha1.PhaseFailed, condition(controller.ConditionInterrupted)
		}},
		"stopping": {true, func(s *v1alpha1.Session) { s.Spec.Stop, s.Status.Phase = true, v1alpha1.PhaseRunning }},
		"being deleted": {true, func(s *v1alpha1.Session) {
			s.DeletionTimestamp, s.Finalizers = &now, []string{controller.SlotFinalizer}
		}},
		"finished": {false, func(s *v1alpha1.Session) { s.Status.Phase = v1alpha1.PhaseFinished }},
		"stopped":  {false, func(s *v1alpha1.Session) { s.Spec.Stop, s.Status.Phase = true, v1alpha1.PhaseFinished }},
		"warm":     {false, func(s *v1alpha1.Session) { s.Status.Phase = v1alpha1.PhaseWarm }},
		"warm being deleted": {false, func(s *v1alpha1.Session) {
			s.Status.Phase = v1alpha1.PhaseWarm
			s.DeletionTimestamp, s.Finalizers = &now, []string{controller.SlotFinalizer}
		}},
		"being cleaned up": {false, func(s *v1alpha1.Session) {
			s.DeletionTimestamp, s.Finalizers = &now, []string{"any-agents.io/cleanup"}
		}},
	} {
		want := ""
		if c.uses {
			want = `Agent "a" is used by Session "s"`
		}
		if got := usedBy("Agent", "a", session("s", c.change)); got != want {
			t.Errorf("%s: %q", state, got)
		}
	}
	for kind, c := range map[string]struct{ name, via string }{
		"Agent":                      {"a", ""},
		"SessionPool":                {"p", ""},
		"AgentsChat":                 {"two", ""},
		"AgentAuth":                  {"login", ` (Agent "a")`},
		"AgentMcpServer":             {"code", ` (Agent "a")`},
		"AgentMcpServerToolOverride": {"short", ` (Agent "a")`},
		"AgentHttpEgress":            {"web", ` (Agent "a")`},
	} {
		want := fmt.Sprintf("%s %q is used by Session \"s\"%s", kind, c.name, c.via)
		if got := usedBy(kind, c.name, session("s", nil)); got != want {
			t.Errorf("%s: %q", kind, got)
		}
		elsewhere := session("s", func(s *v1alpha1.Session) { s.Namespace = "m" })
		if got := usedBy(kind, c.name, elsewhere); got != "" {
			t.Errorf("%s without a Session: %q", kind, got)
		}
	}
	var many []*v1alpha1.Session
	for i := range 12 {
		many = append(many, session(fmt.Sprintf("s%02d", i), nil))
	}
	got := usedBy("AgentAuth", "login", many...)
	if strings.Count(got, `Session "`) != 10 || !strings.HasSuffix(got, `Session "s09" (Agent "a") and 2 more`) {
		t.Error(got)
	}
}
