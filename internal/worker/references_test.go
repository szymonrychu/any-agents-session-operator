package worker_test

import (
	"context"
	"strings"
	"sync/atomic"
	"testing"

	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/szymonrychu/any-agents-session-operator/api/v1alpha1"
	"github.com/szymonrychu/any-agents-session-operator/internal/queue"
	"github.com/szymonrychu/any-agents-session-operator/internal/render"
	"github.com/szymonrychu/any-agents-session-operator/internal/worker"
)

func TestAPoolWaitsForItsRoom(t *testing.T) {
	w := newWorld(t)
	w.options = func(o *worker.Options) {
		o.Chat = render.Gateway{Service: "aaso-chat", Port: 8070, Key: []byte("0123456789abcdef0123456789abcdef")}
	}
	// stale keeps what the pool said before its room went, so only the check before the
	// Session is made can hold the message back.
	var stale atomic.Bool
	w.funcs.SubResourceUpdate = func(ctx context.Context, c client.Client, sub string, o client.Object, opts ...client.SubResourceUpdateOption) error {
		if _, pool := o.(*v1alpha1.SessionPool); pool && stale.Load() {
			return nil
		}
		return c.SubResource(sub).Update(ctx, o, opts...)
	}
	p := w.pool("p", 2, func(p *v1alpha1.SessionPool) { p.Spec.ChatRefs = []v1alpha1.ChatRef{{Name: "feature"}} })
	other := w.pool("other", 2)
	// No idle end: a Session that is gone could not show its failed starts.
	w.idle(0)
	w.operate()
	w.eventually("the pool to name its room", func() bool {
		var now v1alpha1.SessionPool
		if w.get("p", &now) != nil {
			return false
		}
		c := meta.FindStatusCondition(now.Status.Conditions, v1alpha1.ConditionAccepted)
		return c != nil && strings.Contains(c.Message, `AgentsChat "feature" is missing`)
	})
	// held reports that the message waits while a later one of another pool is answered.
	held := func(i queue.Item, barrier string) {
		t.Helper()
		b := w.enqueue(other, barrier)
		w.eventually("the other pool", func() bool { return len(w.done(name(b))) == 1 })
		if !w.gone(name(i)) || len(w.done(name(i))) != 0 {
			t.Fatalf("a Session without its room: %+v", w.session(name(i)))
		}
	}
	room := func() *v1alpha1.AgentsChat { return &v1alpha1.AgentsChat{ObjectMeta: w.meta("feature")} }
	answered := func(i queue.Item) {
		t.Helper()
		w.eventually("the answer", func() bool { return len(w.done(name(i))) == 1 })
		var got v1alpha1.Session
		must(t, w.get(name(i), &got))
		if got.Status.StartFailures != 0 {
			t.Errorf("%+v", got.Status)
		}
	}

	one := w.enqueue(p, "one")
	held(one, "first barrier")
	w.create(room())
	answered(one)
	must(t, k8s.Patch(context.Background(), &v1alpha1.Session{ObjectMeta: w.meta(name(one))},
		client.RawPatch(types.MergePatchType, []byte(`{"spec":{"stop":true}}`))))
	w.eventually("the session over", func() bool { return w.over(name(one)) })

	stale.Store(true)
	must(t, k8s.Delete(context.Background(), room()))
	two := w.enqueue(p, "two")
	held(two, "second barrier")
	w.create(room())
	answered(two)
}
