package api_test

import (
	"slices"
	"testing"
	"time"

	"github.com/google/uuid"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/szymonrychu/any-agents-session-operator/api/v1alpha1"
	"github.com/szymonrychu/any-agents-session-operator/internal/queue"
)

func TestReadingRooms(t *testing.T) {
	h := newHarness(t)
	h.server.Namespaces = []string{"team"}
	for _, ref := range [][2]string{{"team", "room"}, {"team", "attic"}, {"other", "room"}} {
		check(t, h.kube.Create(t.Context(), &v1alpha1.AgentsChat{
			ObjectMeta: metav1.ObjectMeta{Namespace: ref[0], Name: ref[1]},
		}))
	}
	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	// send stores a message of the room "gone", which has no object.
	send := func(n int, from, to string) string {
		id := uuid.New()
		_, err := h.queue.SendChat(t.Context(), queue.ChatSend{
			Message: queue.ChatMessage{
				ID: id, At: start.Add(time.Duration(n) * time.Minute), Namespace: "team", Chat: "gone", Text: "text " + to,
				From: queue.ChatSide{Session: "s-" + from, SessionUID: "uid-" + from, Run: 1, Pool: from},
			},
			Hours: 72, Prompt: "p",
			To: []queue.Session{{Ref: queue.SessionRef{Namespace: "team", Name: "s-" + to}, UID: "uid-" + to}},
		})
		check(t, err)
		return id.String()
	}
	first, second, third := send(1, "a", "b"), send(2, "b", "a"), send(3, "a", "a")

	chats := h.want(200, adminToken, "GET", "/v1/chats", nil)["chats"].([]any)
	if len(chats) != 2 || chats[0].(map[string]any)["name"] != "attic" || chats[1].(map[string]any)["namespace"] != "team" {
		t.Fatalf("chats: %v", chats)
	}

	const messages = "/v1/chats/team/gone/messages"
	ids := func(query string) (out []string, next string) {
		page := h.want(200, adminToken, "GET", messages+query, nil)
		for _, m := range page["messages"].([]any) {
			out = append(out, m.(map[string]any)["id"].(string))
		}
		next, _ = page["next"].(string)
		return out, next
	}
	for query, want := range map[string][]string{
		"":                  {third, second, first},
		"?sessionUid=uid-b": {second, first},
		"?since=2026-01-01T00:02:00Z&until=2026-01-01T00:03:00Z": {second},
	} {
		if got, next := ids(query); !slices.Equal(got, want) || next != "" {
			t.Errorf("%q: %v %q, want %v", query, got, next, want)
		}
	}
	got, next := ids("?limit=2")
	rest, end := ids("?limit=2&after=" + next)
	if !slices.Equal(got, []string{third, second}) || !slices.Equal(rest, []string{first}) || end != "" {
		t.Errorf("pages: %v then %v", got, rest)
	}
	h.want(400, adminToken, "GET", messages+"?limit=0", nil)

	one := h.want(200, adminToken, "GET", messages+"/"+first, nil)
	from, to := one["from"].(map[string]any), one["to"].([]any)[0].(map[string]any)
	if one["text"] != "text b" || one["at"] != "2026-01-01T00:01:00Z" || from["sessionUid"] != "uid-a" || from["run"] != 1.0 ||
		to["session"] != "s-b" || to["sessionUid"] != "uid-b" || to["pool"] != "b" {
		t.Errorf("message: %v", one)
	}
	h.want(404, adminToken, "GET", messages+"/"+uuid.NewString(), nil)
	h.want(404, adminToken, "GET", "/v1/chats/other/gone/messages", nil)

	for _, path := range []string{"/v1/pools", "/v1/chats", messages, messages + "/" + first} {
		if out := h.want(403, "pool-a", "GET", path, nil); out["error"] != "admin_only" {
			t.Errorf("%s: %v", path, out)
		}
		h.want(401, "", "GET", path, nil)
	}
}
