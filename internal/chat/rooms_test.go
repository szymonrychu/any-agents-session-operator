package chat_test

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"github.com/szymonrychu/any-agents-session-operator/api/v1alpha1"
	"github.com/szymonrychu/any-agents-session-operator/internal/chat"
	"github.com/szymonrychu/any-agents-session-operator/internal/queue"
)

// store is a queue with fixed living Sessions that keeps what was sent.
type store struct {
	living []queue.Living
	sent   []queue.ChatSend
}

func (s *store) Living(_ context.Context, namespace string) ([]queue.Living, error) {
	var out []queue.Living
	for _, l := range s.living {
		if l.Ref.Namespace == namespace {
			out = append(out, l)
		}
	}
	return out, nil
}

func (s *store) SendChat(_ context.Context, send queue.ChatSend) ([]queue.SessionRef, error) {
	s.sent = append(s.sent, send)
	if send.Pool != "" {
		return []queue.SessionRef{{Namespace: send.Message.Namespace, Name: "session-new"}}, nil
	}
	var out []queue.SessionRef
	for _, to := range send.To {
		out = append(out, to.Ref)
	}
	return out, nil
}

func (s *store) ListChat(context.Context, queue.ChatFilter) ([]queue.ChatMessage, bool, error) {
	return nil, false, nil
}

func refs(names ...string) []v1alpha1.ChatRef {
	var out []v1alpha1.ChatRef
	for _, n := range names {
		out = append(out, v1alpha1.ChatRef{Name: v1alpha1.ObjectName(n)})
	}
	return out
}

type world struct {
	rooms *chat.Rooms
	queue *store
	// me is in dev and ops, may start sessions in dev, and names a room that was deleted.
	me *v1alpha1.Session
}

func newWorld(t *testing.T) *world {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := v1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	q := &store{}
	var objects []client.Object
	room := func(namespace, name string, spec v1alpha1.AgentsChatSpec) {
		objects = append(objects, &v1alpha1.AgentsChat{ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: name}, Spec: spec})
	}
	room("team", "dev", v1alpha1.AgentsChatSpec{
		StartPrompt:    "start: {{ .from.session }} {{ .from.pool }} {{ .from.agent }} {{ .chat }} {{ .toRoom }} {{ .text }}",
		FollowupPrompt: "more: {{ .from.session }} {{ .toRoom }} {{ .text }}",
	})
	room("team", "ops", v1alpha1.AgentsChatSpec{HistoryHours: new(int32)})
	room("team", "other", v1alpha1.AgentsChatSpec{})
	room("team", "broken", v1alpha1.AgentsChatSpec{FollowupPrompt: "{{ .text.no }}"})
	room("far", "dev", v1alpha1.AgentsChatSpec{})
	pool := func(name, description string, rooms ...string) {
		objects = append(objects, &v1alpha1.SessionPool{
			ObjectMeta: metav1.ObjectMeta{Namespace: "team", Name: name, Generation: 4},
			Spec:       v1alpha1.SessionPoolSpec{AgentRef: "agent-" + v1alpha1.ObjectName(name), ChatRefs: refs(rooms...), Description: description},
		})
	}
	pool("plan", "plans", "dev")
	pool("review", "reviews", "dev", "ops")
	pool("closed", "", "other")

	session := func(namespace, name, pool string, phase v1alpha1.SessionPhase, working bool, rooms ...string) *v1alpha1.Session {
		s := &v1alpha1.Session{
			ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: name, UID: types.UID("uid-" + name)},
			Spec:       v1alpha1.SessionSpec{AgentRef: "coder", PoolRef: v1alpha1.ObjectName(pool), ChatRefs: refs(rooms...)},
			Status:     v1alpha1.SessionStatus{Phase: phase, Run: 2},
		}
		objects = append(objects, s)
		q.living = append(q.living, queue.Living{
			Ref: queue.SessionRef{Namespace: namespace, Name: name}, UID: "uid-" + name, Pool: pool, Working: working,
		})
		return s
	}
	me := session("team", "me", "plan", v1alpha1.PhaseRunning, true, "dev", "ops", "gone", "broken")
	me.Spec.ChatRefs[0].AllowNewSessions = true
	me.Spec.ChatRefs[1].AllowNewSessions = true
	me.Spec.ChatRefs[0].AllowRoomMessages = true // dev
	me.Spec.ChatRefs[3].AllowRoomMessages = true // broken
	session("team", "busy", "review", v1alpha1.PhaseRunning, true, "dev", "broken").Spec.Description = "tests"
	session("team", "idle", "", v1alpha1.PhaseRunning, false, "dev", "ops")
	session("team", "starting", "review", v1alpha1.PhaseStarting, false, "dev")
	session("team", "crashed", "review", v1alpha1.PhaseFailed, false, "dev")
	session("team", "foreign", "closed", v1alpha1.PhaseRunning, false, "other")
	session("team", "stopped", "review", v1alpha1.PhaseRunning, false, "dev").Spec.Stop = true
	deleted := session("team", "deleted", "review", v1alpha1.PhaseRunning, false, "dev")
	deleted.DeletionTimestamp, deleted.Finalizers = &metav1.Time{Time: time.Now()}, []string{"any-agents.io/test"}
	// A new object of the name of a row is not that Session.
	session("team", "replaced", "review", v1alpha1.PhaseRunning, false, "dev").UID = "uid-anew"
	session("far", "abroad", "", v1alpha1.PhaseRunning, false, "dev")
	// Ended: an object without a row.
	objects = append(objects, &v1alpha1.Session{
		ObjectMeta: metav1.ObjectMeta{Namespace: "team", Name: "ended", UID: "uid-ended"},
		Spec:       v1alpha1.SessionSpec{AgentRef: "coder", ChatRefs: refs("dev")},
		Status:     v1alpha1.SessionStatus{Phase: v1alpha1.PhaseFinished},
	})
	// Waiting for a slot: rows without an object.
	for name, pool := range map[string]string{"queued": "review", "queued-elsewhere": "closed"} {
		q.living = append(q.living, queue.Living{Ref: queue.SessionRef{Namespace: "team", Name: name}, Pool: pool})
	}
	kube := fake.NewClientBuilder().WithScheme(scheme).WithObjects(objects...).Build()
	return &world{rooms: &chat.Rooms{Client: kube, Queue: q}, queue: q, me: me}
}

func TestMembers(t *testing.T) {
	w := newWorld(t)
	got, err := w.rooms.Members(t.Context(), w.me, "dev")
	if err != nil {
		t.Fatal(err)
	}
	if len(got.Chats) != 1 || got.Chats[0].Name != "dev" {
		t.Fatalf("rooms %+v", got)
	}
	members := map[string]chat.Member{}
	for _, m := range got.Chats[0].Sessions {
		members[m.Name] = m
	}
	want := map[string]chat.Member{
		"me":       {Name: "me", Pool: "plan", Agent: "coder", State: "working", You: true},
		"busy":     {Name: "busy", Pool: "review", Agent: "coder", State: "working", Description: "tests"},
		"idle":     {Name: "idle", Agent: "coder", State: "idle"},
		"starting": {Name: "starting", Pool: "review", Agent: "coder", State: "starting"},
		"crashed":  {Name: "crashed", Pool: "review", Agent: "coder", State: "waiting"},
		"queued":   {Name: "queued", Pool: "review", Agent: "agent-review", State: "waiting", Description: "reviews"},
	}
	for name, m := range want {
		if members[name] != m {
			t.Errorf("%s: %+v, want %+v", name, members[name], m)
		}
	}
	if len(members) != len(want) {
		t.Errorf("members %+v", members)
	}
	if !slices.Equal(got.Chats[0].Pools, []chat.MemberPool{{Name: "plan", Description: "plans"}, {Name: "review", Description: "reviews"}}) {
		t.Errorf("pools %+v", got.Chats[0].Pools)
	}

	all, err := w.rooms.Members(t.Context(), w.me, "")
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, r := range all.Chats {
		names = append(names, r.Name)
	}
	if !slices.Equal(names, []string{"dev", "ops", "broken"}) {
		t.Fatalf("every room %v", names)
	}
}

func TestSend(t *testing.T) {
	w := newWorld(t)
	send := func(req chat.SendRequest) (chat.SendAnswer, queue.ChatSend) {
		t.Helper()
		out, err := w.rooms.Send(t.Context(), w.me, req)
		if err != nil {
			t.Fatal(err)
		}
		got := w.queue.sent[len(w.queue.sent)-1]
		if out.ID != got.Message.ID.String() || got.Message.Text != req.Text || got.Hours != 72 && req.Chat == "dev" ||
			got.Message.From != (queue.ChatSide{Session: "me", SessionUID: "uid-me", Run: 2, Pool: "plan"}) {
			t.Fatalf("sent %+v, answer %+v", got, out)
		}
		return out, got
	}
	to := func(s queue.ChatSend) map[string]string {
		out := map[string]string{}
		for _, r := range s.To {
			out[r.Ref.Name] = r.UID
		}
		return out
	}

	out, got := send(chat.SendRequest{Chat: "dev", Text: "hi", Session: "busy"})
	if got.Prompt != "more: me false hi" || !slices.Equal(out.Sessions, []string{"busy"}) || to(got)["busy"] != "uid-busy" {
		t.Fatalf("to one %+v", got)
	}
	// One that waits has no uid yet.
	if _, got := send(chat.SendRequest{Chat: "dev", Text: "hi", Session: "queued"}); len(got.To) != 1 || got.To[0].UID != "" {
		t.Fatalf("to a waiting one %+v", got.To)
	}
	out, got = send(chat.SendRequest{Chat: "dev", Text: "all", Room: true})
	if got.Prompt != "more: me true all" || !got.Room || len(out.Sessions) != 2 ||
		to(got)["busy"] != "uid-busy" || to(got)["idle"] != "uid-idle" {
		t.Fatalf("to the room %+v %v", got, out.Sessions)
	}
	out, got = send(chat.SendRequest{Chat: "dev", Text: "new", Pool: "review"})
	if got.Pool != "review" || got.PoolGeneration != 4 || got.Prompt != "start: me plan coder dev false new" || len(got.To) != 0 ||
		!slices.Equal(out.Sessions, []string{"session-new"}) {
		t.Fatalf("to a pool %+v %v", got, out.Sessions)
	}
	// The room's own hours, and the default text.
	_, got = send(chat.SendRequest{Chat: "ops", Text: "note", Session: "idle"})
	if got.Hours != 0 || !strings.HasPrefix(got.Prompt, "Message from the agent me (coder) in the chat ops:\nnote\n") {
		t.Fatalf("default %+v", got)
	}
}

func TestSendRefusals(t *testing.T) {
	w := newWorld(t)
	session := func(name string) chat.SendRequest { return chat.SendRequest{Chat: "dev", Text: "x", Session: name} }
	in := func(room string) chat.SendRequest { return chat.SendRequest{Chat: room, Text: "x", Room: true} }
	pool := func(room, name string) chat.SendRequest { return chat.SendRequest{Chat: room, Text: "x", Pool: name} }
	const (
		gone = "no such session in this chat, it may have ended"
		one  = "give exactly one of session, pool and room"
	)
	for name, c := range map[string]struct {
		req        chat.SendRequest
		code, text string
	}{
		"own session":          {session("me"), "own_session", "this is your own session"},
		"foreign session":      {session("foreign"), "not_found", gone},
		"another namespace":    {session("abroad"), "not_found", gone},
		"ended session":        {session("ended"), "not_found", gone},
		"stopped session":      {session("stopped"), "not_found", gone},
		"unknown session":      {session("nobody"), "not_found", gone},
		"foreign pool":         {pool("dev", "closed"), "not_found", "no such pool in this chat"},
		"pool without switch":  {pool("broken", "review"), "new_sessions_not_allowed", "your session may not start sessions in this chat"},
		"room without switch":  {in("ops"), "room_messages_not_allowed", "your session may not message the whole chat"},
		"room of others":       {in("other"), "not_found", "no such chat"},
		"room deleted":         {in("gone"), "not_found", "no such chat"},
		"no room":              {in("never"), "not_found", "no such chat"},
		"no target":            {chat.SendRequest{Chat: "dev", Text: "x"}, "bad_request", one},
		"two targets":          {chat.SendRequest{Chat: "dev", Text: "x", Session: "busy", Room: true}, "bad_request", one},
		"empty text":           {chat.SendRequest{Chat: "dev", Room: true}, "bad_text", ""},
		"NUL":                  {chat.SendRequest{Chat: "dev", Text: "a\x00", Room: true}, "bad_text", ""},
		"template not fitting": {in("broken"), "template", ""},
		"prompt too large":     {chat.SendRequest{Chat: "dev", Text: strings.Repeat("a", 256<<10), Room: true}, "too_large", ""},
	} {
		_, err := w.rooms.Send(t.Context(), w.me, c.req)
		var refused chat.Error
		if !errors.As(err, &refused) || refused.Code != c.code || c.text != "" && refused.Text != c.text {
			t.Errorf("%s: %v, want %s %q", name, err, c.code, c.text)
		}
	}
	if len(w.queue.sent) != 0 {
		t.Fatalf("stored %+v", w.queue.sent)
	}
	// Reading is for members of the room alone too.
	for _, name := range []string{"other", "gone", "never"} {
		var refused chat.Error
		if _, err := w.rooms.Members(t.Context(), w.me, name); !errors.As(err, &refused) || refused.Code != "not_found" {
			t.Errorf("members of %s: %v", name, err)
		}
		if _, _, err := w.rooms.History(t.Context(), w.me, name, queue.ChatFilter{}); !errors.As(err, &refused) || refused.Code != "not_found" {
			t.Errorf("history of %s: %v", name, err)
		}
	}
}

// The limit holds for the text itself, also where the prompt of the room leaves it out.
func TestSendTooLong(t *testing.T) {
	w := newWorld(t)
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	check(w.rooms.Client.Create(t.Context(), &v1alpha1.AgentsChat{
		ObjectMeta: metav1.ObjectMeta{Namespace: "team", Name: "bare"},
		Spec:       v1alpha1.AgentsChatSpec{StartPrompt: "ping", FollowupPrompt: "ping"},
	}))
	w.me.Spec.ChatRefs = append(w.me.Spec.ChatRefs, v1alpha1.ChatRef{Name: "bare", AllowRoomMessages: true})
	send := func(n int) error {
		_, err := w.rooms.Send(t.Context(), w.me, chat.SendRequest{Chat: "bare", Text: strings.Repeat("a", n), Room: true})
		return err
	}
	var refused chat.Error
	if err := send(256<<10 + 1); !errors.As(err, &refused) || refused.Code != "too_large" || len(w.queue.sent) != 0 {
		t.Fatalf("one byte over: %v, stored %d", err, len(w.queue.sent))
	}
	check(send(256 << 10))
}
