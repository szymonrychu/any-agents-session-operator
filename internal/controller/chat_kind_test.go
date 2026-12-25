package controller_test

import (
	"context"
	"testing"

	apierrors "k8s.io/apimachinery/pkg/api/errors"

	"github.com/szymonrychu/any-agents-session-operator/api/v1alpha1"
)

func TestChatRefsAreFixed(t *testing.T) {
	w := newWorld(t)
	room := []v1alpha1.ChatRef{{Name: "a-room"}}
	w.create(&v1alpha1.Session{ObjectMeta: w.meta("in"), Spec: v1alpha1.SessionSpec{AgentRef: "a", ChatRefs: room}})
	w.newSession("out")

	for name, c := range map[string]struct {
		session string
		refs    []v1alpha1.ChatRef
	}{
		"lose":   {"in", nil},
		"change": {"in", []v1alpha1.ChatRef{{Name: "a-room", AllowRoomMessages: true}}},
		"gain":   {"out", room},
	} {
		s := w.session(c.session)
		s.Spec.ChatRefs = c.refs
		if err := k8s.Update(context.Background(), s); !apierrors.IsInvalid(err) {
			t.Errorf("%s: %v", name, err)
		}
	}

	s := w.session("in")
	s.Spec.Description = "plans"
	must(t, k8s.Update(context.Background(), s))

	pool := &v1alpha1.SessionPool{ObjectMeta: w.meta("p"), Spec: v1alpha1.SessionPoolSpec{AgentRef: "a", MaxSessions: 1, ChatRefs: room}}
	w.create(pool)
	pool.Spec.ChatRefs = []v1alpha1.ChatRef{{Name: "another-room"}}
	must(t, k8s.Update(context.Background(), pool))
}
