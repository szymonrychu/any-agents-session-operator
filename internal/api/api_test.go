package api_test

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"

	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/szymonrychu/any-agents-session-operator/api/v1alpha1"
	"github.com/szymonrychu/any-agents-session-operator/internal/queue"
)

const messagesURL = "/v1/messages"

// toPool is a message for a pool, toSession one for a Session.
func toPool(pool, id string) map[string]any {
	return map[string]any{"namespace": "team", "pool": pool, "id": id, "text": "do " + id}
}

func toSession(name, id string) map[string]any {
	return map[string]any{"namespace": "team", "session": name, "id": id, "text": "do " + id}
}

func with(m map[string]any, k string, v any) map[string]any {
	m[k] = v
	return m
}

func TestPoolTokenStaysInItsPool(t *testing.T) {
	h := newHarness(t)
	h.status("s-a", v1alpha1.PhaseRunning, 1, "192.0.2.1")
	h.archive.add(keyA, 1, 1, 1)
	check(t, h.archive.PutTranscript(t.Context(), keyA, 1, "claude-id", strings.NewReader("line\n")))
	item := h.want(202, "pool-a", "POST", messagesURL, toPool("a", "1"))["item"].(string)
	own := h.want(202, "pool-b", "POST", messagesURL, toPool("b", "1"))["item"].(string)

	const s = "/v1/sessions/team/s-a"
	for _, c := range []struct {
		method, path string
		body         any
	}{
		{"POST", messagesURL, toPool("a", "2")},
		{"POST", messagesURL, toSession("s-a", "m")},
		{"GET", "/v1/pools/team/a/queue", nil},
		{"PATCH", "/v1/queue/" + item, `{"first":true}`},
		{"PATCH", "/v1/queue/" + own, `{"before":"` + item + `"}`},
		{"DELETE", "/v1/queue/" + item, nil},
		{"GET", s, nil},
		{"DELETE", s, nil},
		{"GET", s + "/messages", nil},
		{"GET", eventsURL, nil},
		{"GET", s + "/transcript", nil},
		{"POST", s + "/interrupt", nil},
		{"POST", s + "/stop", nil},
	} {
		h.want(404, "pool-b", c.method, c.path, c.body)
		h.want(404, "nobody", c.method, c.path, c.body)
		h.want(401, "", c.method, c.path, c.body)
	}
	// Another pool's token learns nothing about what exists.
	for _, token := range []string{"pool-b", "nobody"} {
		for _, pair := range [][2]map[string]any{
			{toPool("a", "2"), toPool("none", "2")},
			{toSession("s-a", "m"), toSession("none", "m")},
			{toSession("s-a", "m"), with(toSession("s-a", "m"), "namespace", "none")},
		} {
			there, gone := h.want(404, token, "POST", messagesURL, pair[0]), h.want(404, token, "POST", messagesURL, pair[1])
			if !reflect.DeepEqual(there, gone) {
				t.Fatalf("%s tells %v from %v: %v, %v", token, pair[0], pair[1], there, gone)
			}
		}
	}
	for _, token := range []string{"pool-b", "nobody"} {
		there := h.want(404, token, "GET", eventsURL, nil)
		for _, gone := range []string{"namespace=team&session=none", "namespace=none&session=s-a"} {
			if got := h.want(404, token, "GET", "/v1/events?"+gone, nil); !reflect.DeepEqual(there, got) {
				t.Fatalf("%s tells %s apart: %v, %v", token, gone, there, got)
			}
		}
	}
	if got := h.session("s-a"); got.Spec.Stop {
		t.Fatal("stopped by another pool")
	}
	if got := h.want(200, "pool-a", "GET", "/v1/pools/team/a/queue", nil); len(got["waiting"].([]any)) != 1 {
		t.Fatalf("queue touched: %v", got)
	}
	if got := h.want(200, "pool-a", "GET", s+"/messages", nil); len(got["messages"].([]any)) != 0 {
		t.Fatalf("messaged by another pool: %v", got)
	}

	for token, want := range map[string]string{"pool-a": "s-a", "pool-b": "s-b", adminToken: "s-a s-b"} {
		var names []string
		for _, v := range h.want(200, token, "GET", "/v1/sessions", nil)["sessions"].([]any) {
			names = append(names, v.(map[string]any)["name"].(string))
		}
		if got := strings.Join(names, " "); got != want {
			t.Fatalf("%s lists %q, want %q", token, got, want)
		}
	}
	if got := h.want(200, "pool-b", "GET", "/v1/sessions?pool=a&ns=team", nil); len(got["sessions"].([]any)) != 0 {
		t.Fatalf("filter opens another pool: %v", got)
	}
	h.want(401, "nobody", "GET", "/v1/sessions", nil)
	h.want(200, "pool-a", "GET", s+"/transcript", nil)
	h.want(200, adminToken, "GET", s, nil)

	h.server.Namespaces = []string{"elsewhere"}
	h.want(404, adminToken, "GET", s, nil)
}

func TestSendingWork(t *testing.T) {
	h := newHarness(t)
	h.status("s-a", v1alpha1.PhaseQueued, 1, "")
	big := strings.Repeat("x", 256<<10+1)
	for _, c := range []struct {
		name string
		body func() map[string]any
		// state of the first answer
		state string
	}{
		{"pool", func() map[string]any { return toPool("a", "m") }, "queued"},
		{"session", func() map[string]any { return toSession("s-a", "m") }, "pending"},
	} {
		one := h.want(202, "pool-a", "POST", messagesURL, c.body())
		two := h.want(202, "pool-a", "POST", messagesURL, with(c.body(), "text", "other"))
		if one["id"] != "m" || one["duplicate"] != false || one["state"] != c.state ||
			two["id"] != "m" || two["duplicate"] != true || two["item"] != one["item"] || two["position"] != one["position"] {
			t.Fatalf("%s: %v then %v", c.name, one, two)
		}
		switch c.name {
		case "pool":
			if one["item"] == nil || one["position"] != 1.0 || one["session"] != "" {
				t.Fatalf("pool: %v", one)
			}
		case "session":
			if _, ok := one["item"]; ok || one["session"] != "s-a" {
				t.Fatalf("session: %v", one)
			}
		}
		for _, text := range []string{"/exit", "  /Quit now", "/login", "/logout"} {
			h.want(422, "pool-a", "POST", messagesURL, with(c.body(), "text", text))
		}
		h.want(413, "pool-a", "POST", messagesURL, with(c.body(), "text", big))
		for _, id := range []string{"", "aaso:prompt", "two words", strings.Repeat("a", 129)} {
			h.want(400, "pool-a", "POST", messagesURL, with(c.body(), "id", id))
		}
		h.want(400, "pool-a", "POST", messagesURL, with(c.body(), "text", ""))
		h.want(400, "pool-a", "POST", messagesURL, with(c.body(), "mounts", []string{}))
		h.want(400, "pool-a", "POST", messagesURL, with(c.body(), "namespace", ""))
	}
	for _, body := range []any{
		`{"namespace":"team","id":"2","text":"p"}`,
		with(toPool("a", "2"), "session", "s-a"),
		with(toPool("a", "2"), "lane", "next"),
		with(toSession("s-a", "2"), "priority", 0),
		with(toSession("s-a", "2"), "labels", map[string]string{}),
		with(toSession("s-a", "2"), "lane", "first"),
		// A cache would take this for the pool team/a.
		with(with(toPool("team/a", "2"), "namespace", ""), "id", "2"),
		with(toPool("a", "2"), "labels", map[string]string{"k": strings.Repeat("v", 257)}),
		`{"namespace":"team","pool":"a","id":"2","text":"p"}{}`,
	} {
		h.want(400, adminToken, "POST", messagesURL, body)
	}
	h.want(404, adminToken, "POST", messagesURL, toPool("none", "2"))
	h.want(404, adminToken, "POST", messagesURL, toSession("none", "2"))
	h.want(202, "pool-a", "POST", messagesURL, with(toSession("s-a", "now"), "lane", "interrupt"))

	const messages = "/v1/sessions/team/s-a/messages"
	pending, err := h.queue.Pending(t.Context(), queue.SessionRef{Namespace: "team", Name: "s-a"})
	check(t, err)
	check(t, h.queue.MarkDelivered(t.Context(), pending[0].ID, "turn-1"))
	got := h.want(200, "pool-a", "GET", messages, nil)["messages"].([]any)[0].(map[string]any)
	if got["state"] != "delivered" || got["turnId"] != "turn-1" {
		t.Fatalf("state: %v", got)
	}
	if again := h.want(202, "pool-a", "POST", messagesURL, toSession("s-a", "m")); again["state"] != "delivered" {
		t.Fatalf("repeated: %v", again)
	}
}

func TestReorderAndRemove(t *testing.T) {
	h := newHarness(t)
	var ids []string
	for i := range 3 {
		ids = append(ids, h.want(202, "pool-a", "POST", messagesURL, toPool("a", fmt.Sprint(i)))["item"].(string))
	}
	order := func() string {
		var out []string
		for _, v := range h.want(200, "pool-a", "GET", "/v1/pools/team/a/queue", nil)["waiting"].([]any) {
			out = append(out, v.(map[string]any)["prompt"].(string)[3:])
		}
		return strings.Join(out, "")
	}
	h.want(200, "pool-a", "PATCH", "/v1/queue/"+ids[2], `{"first":true}`)
	h.want(200, "pool-a", "PATCH", "/v1/queue/"+ids[1], `{"before":"`+ids[0]+`"}`)
	if got := order(); got != "210" {
		t.Fatalf("order %s", got)
	}
	h.want(400, "pool-a", "PATCH", "/v1/queue/"+ids[1], `{}`)
	h.want(204, "pool-a", "DELETE", "/v1/queue/"+ids[1], nil)
	if got := order(); got != "20" {
		t.Fatalf("order %s", got)
	}
	claimed, err := h.queue.Claim(t.Context(), queue.Limits{Default: 1})
	check(t, err)
	h.want(409, "pool-a", "DELETE", "/v1/queue/"+claimed.ID.String(), nil)
	h.want(409, adminToken, "PATCH", "/v1/queue/"+claimed.ID.String(), `{"first":true}`)
	got := h.want(200, "pool-a", "GET", "/v1/pools/team/a/queue", nil)
	if got["maxSessions"] != 2.0 || got["counts"].(map[string]any)["running"] != 1.0 {
		t.Fatalf("queue: %v", got)
	}
}

func TestSessionControl(t *testing.T) {
	h := newHarness(t)
	const s = "/v1/sessions/team/s-a"
	p := h.pod("192.0.2.1", 1, 0)
	h.want(409, "pool-a", "POST", s+"/interrupt", nil)
	h.status("s-a", v1alpha1.PhaseRunning, 1, "192.0.2.1")
	h.want(409, "pool-a", "POST", s+"/interrupt", nil)
	p.busy = true
	h.want(200, "pool-a", "POST", s+"/interrupt", nil)
	h.want(202, "pool-a", "POST", s+"/stop", nil)
	if !h.session("s-a").Spec.Stop {
		t.Fatal("not stopped")
	}
	h.want(202, "pool-a", "DELETE", s, nil)
	err := h.kube.Get(context.Background(), types.NamespacedName{Namespace: "team", Name: "s-a"}, &v1alpha1.Session{})
	if !apierrors.IsNotFound(err) {
		t.Fatalf("not deleted: %v", err)
	}
	h.want(404, "pool-a", "POST", messagesURL, toSession("s-a", "m"))
}

// brokenSecret fails to read the Secret of one pool.
type brokenSecret struct {
	client.Reader
	name string
}

func (b brokenSecret) Get(ctx context.Context, key client.ObjectKey, o client.Object, opts ...client.GetOption) error {
	if key.Name == b.name {
		return errors.New("forbidden")
	}
	return b.Reader.Get(ctx, key, o, opts...)
}

func TestAnUnreadablePoolSecretClosesOnlyItsPool(t *testing.T) {
	h := newHarness(t)
	h.server.Secrets = brokenSecret{h.kube, "token-a"}
	listed := h.want(200, "pool-b", "GET", "/v1/sessions", nil)
	if body := fmt.Sprint(listed); !strings.Contains(body, "s-b") || strings.Contains(body, "s-a") {
		t.Fatalf("listed %s", body)
	}
	h.want(404, "pool-a", "GET", "/v1/sessions/team/s-a", nil)
	h.want(401, "pool-a", "GET", "/v1/sessions", nil)
	h.want(200, adminToken, "GET", "/v1/sessions/team/s-a", nil)
}

func TestTokenRotation(t *testing.T) {
	h := newHarness(t)
	var later time.Duration
	h.server.Now = func() time.Time { return time.Now().Add(later) }
	const path = "/v1/pools/team/a/queue"
	h.want(200, "pool-a", "GET", path, nil)
	secret := &corev1.Secret{}
	check(t, h.kube.Get(t.Context(), types.NamespacedName{Namespace: "team", Name: "token-a"}, secret))
	secret.Data["token"] = []byte("rotated")
	check(t, h.kube.Update(t.Context(), secret))
	later = time.Minute
	h.want(404, "pool-a", "GET", path, nil)
	h.want(200, "rotated", "GET", path, nil)
}
