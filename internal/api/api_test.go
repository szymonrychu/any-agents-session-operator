package api_test

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"

	"github.com/szymonrychu/any-agents-session-operator/api/v1alpha1"
	"github.com/szymonrychu/any-agents-session-operator/internal/queue"
)

const eventsA = "/v1/pools/team/a/events"

func event(id string) map[string]any { return map[string]any{"id": id, "prompt": "do " + id} }

func TestPoolTokenStaysInItsPool(t *testing.T) {
	h := newHarness(t)
	h.status("s-a", v1alpha1.PhaseRunning, 1, "192.0.2.1")
	h.archive.add(keyA, 1, 1, 1)
	check(t, h.archive.PutTranscript(t.Context(), keyA, 1, "claude-id", strings.NewReader("line\n")))
	item := h.want(202, "pool-a", "POST", eventsA, event("1"))["item"].(string)
	own := h.want(202, "pool-b", "POST", "/v1/pools/team/b/events", event("1"))["item"].(string)

	const s = "/v1/sessions/team/s-a"
	for _, c := range []struct {
		method, path string
		body         any
	}{
		{"POST", eventsA, event("2")},
		{"GET", "/v1/pools/team/a/queue", nil},
		{"PATCH", "/v1/queue/" + item, `{"first":true}`},
		{"PATCH", "/v1/queue/" + own, `{"before":"` + item + `"}`},
		{"DELETE", "/v1/queue/" + item, nil},
		{"GET", s, nil},
		{"DELETE", s, nil},
		{"POST", s + "/messages", `{"id":"m","text":"hi"}`},
		{"GET", s + "/messages", nil},
		{"GET", s + "/events", nil},
		{"GET", s + "/transcript", nil},
		{"POST", s + "/interrupt", nil},
		{"POST", s + "/stop", nil},
	} {
		h.want(404, "pool-b", c.method, c.path, c.body)
		h.want(404, "nobody", c.method, c.path, c.body)
		h.want(401, "", c.method, c.path, c.body)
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
	one := h.want(202, "pool-a", "POST", eventsA, event("1"))
	two := h.want(202, "pool-a", "POST", eventsA, map[string]any{"id": "1", "prompt": "other"})
	if one["duplicate"] != false || two["duplicate"] != true || two["item"] != one["item"] || two["position"] != 1.0 {
		t.Fatalf("duplicate: %v then %v", one, two)
	}
	h.want(400, "pool-a", "POST", eventsA, `{"id":"2","prompt":"p","mounts":[]}`)
	h.want(400, "pool-a", "POST", eventsA, `{"prompt":"p"}`)
	h.want(400, "pool-a", "POST", eventsA, `{"id":"2","prompt":"p"}{}`)
	h.want(404, adminToken, "POST", "/v1/pools/team/none/events", event("2"))

	const messages = "/v1/sessions/team/s-a/messages"
	big := strings.Repeat("x", 256<<10+1)
	for _, text := range []string{"/exit", "  /Quit now", "/login", "/logout"} {
		h.want(422, "pool-a", "POST", eventsA, map[string]any{"id": "c", "prompt": text})
		h.want(422, "pool-a", "POST", messages, map[string]any{"id": "c", "text": text})
	}
	h.want(413, "pool-a", "POST", eventsA, map[string]any{"id": "b", "prompt": big})
	h.want(413, "pool-a", "POST", messages, map[string]any{"id": "b", "text": big})
	h.want(400, "pool-a", "POST", messages, `{"id":"m","text":"hi","lane":"first"}`)

	m := h.want(202, "pool-a", "POST", messages, `{"id":"m","text":"hi"}`)
	again := h.want(202, "pool-a", "POST", messages, `{"id":"m","text":"hi"}`)
	if m["duplicate"] != false || again["duplicate"] != true || again["id"] != m["id"] || m["state"] != "pending" {
		t.Fatalf("message: %v then %v", m, again)
	}
	pending, err := h.queue.Pending(t.Context(), queue.SessionRef{Namespace: "team", Name: "s-a"})
	check(t, err)
	check(t, h.queue.MarkDelivered(t.Context(), pending[0].ID, "turn-1"))
	got := h.want(200, "pool-a", "GET", messages, nil)["messages"].([]any)[0].(map[string]any)
	if got["state"] != "delivered" || got["turnId"] != "turn-1" {
		t.Fatalf("state: %v", got)
	}
}

func TestReorderAndRemove(t *testing.T) {
	h := newHarness(t)
	var ids []string
	for i := range 3 {
		ids = append(ids, h.want(202, "pool-a", "POST", eventsA, event(fmt.Sprint(i)))["item"].(string))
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
	h.want(404, "pool-a", "POST", s+"/messages", `{"id":"m","text":"hi"}`)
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

// The ids mark texts in the transcript, and aaso: ones are the operator's.
func TestCallerIDsAreChecked(t *testing.T) {
	h := newHarness(t)
	for _, id := range []string{"aaso:prompt", "two words", strings.Repeat("a", 129)} {
		h.want(400, "pool-a", "POST", "/v1/pools/team/a/events", `{"id":"`+id+`","prompt":"p"}`)
		h.want(400, "pool-a", "POST", "/v1/sessions/team/s-a/messages", `{"id":"`+id+`","text":"hi"}`)
	}
}
