package api_test

import (
	"bufio"
	"context"
	"encoding/json"
	"io"
	"iter"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/szymonrychu/any-agents-session-operator/api/v1alpha1"
	"github.com/szymonrychu/any-agents-session-operator/internal/archive"
)

var keyA = archive.SessionKey{Namespace: "team", Name: "s-a", UID: "uid-a"}

func TestStreamAcrossRuns(t *testing.T) {
	h := newHarness(t)
	first := h.pod("192.0.2.1", 1, 5) // ahead of the archive
	h.archive.add(keyA, 1, 1, 3)
	h.status("s-a", v1alpha1.PhaseRunning, 1, "192.0.2.1")

	s := h.follow("", "")
	s.want("1.1", "1.2", "1.3", "1.4", "1.5")
	first.publish(6)
	s.want("1.6")
	s.stop()

	// The client reconnects in the middle.
	s = h.follow("", "1.4")
	s.want("1.5", "1.6")
	first.publish(8)
	s.want("1.7", "1.8")
	// The pod dies before the archive has everything.
	first.kill()
	s.silent()
	h.archive.add(keyA, 1, 4, 9)
	s.want("1.9")
	h.archive.complete(keyA, 1)
	s.want("1.done")
	h.status("s-a", v1alpha1.PhaseFinished, 1, "")
	s.silent()
	if s.beats.Load() == 0 {
		t.Fatal("no heartbeat")
	}

	// The Session resumes.
	second := h.pod("192.0.2.2", 1, 2)
	second.run = "uid-a/2"
	h.archive.add(keyA, 2, 1, 1)
	h.status("s-a", v1alpha1.PhaseRunning, 2, "192.0.2.2")
	s.want("2.1", "2.2")
	second.publish(3)
	s.want("2.3")

	s = h.follow("&follow=false&after=1.7", "")
	s.want("1.8", "1.9", "1.done", "2.1", "2.2", "2.3")
	s.end()

	h.want(202, "pool-a", "DELETE", "/v1/sessions/team/s-a", nil)
}

func TestStreamGapFilledByArchive(t *testing.T) {
	h := newHarness(t)
	h.pod("192.0.2.1", 5, 6) // dropped 1 to 4
	h.archive.add(keyA, 1, 1, 2)
	h.status("s-a", v1alpha1.PhaseRunning, 1, "192.0.2.1")
	s := h.follow("", "")
	s.want("1.1", "1.2")
	s.silent()
	h.archive.add(keyA, 1, 3, 4) // the turn is saved
	s.want("1.3", "1.4", "1.5", "1.6")
}

// The address of a pod is reused while the status still points at it.
func TestAddressTakenByAnotherSession(t *testing.T) {
	h := newHarness(t)
	other := h.pod("192.0.2.1", 1, 3)
	other.run, other.busy = "uid-b/1", true
	h.status("s-a", v1alpha1.PhaseRunning, 1, "192.0.2.1")
	s := h.follow("", "")
	s.silent()
	h.want(502, "pool-a", "POST", "/v1/sessions/team/s-a/interrupt", nil)
}

// The next run waits until the archive holds all of the one before.
func TestNextRunWaitsForTheCompleteRun(t *testing.T) {
	h := newHarness(t)
	h.pod("192.0.2.2", 1, 1).run = "uid-a/2"
	h.archive.add(keyA, 1, 1, 2)
	h.status("s-a", v1alpha1.PhaseRunning, 2, "192.0.2.2")
	s := h.follow("", "")
	s.want("1.1", "1.2")
	s.silent()
	h.archive.add(keyA, 2, 1, 1)
	s.silent()

	once := h.follow("&follow=false", "")
	once.want("1.1", "1.2")
	once.end()

	h.archive.add(keyA, 1, 3, 3) // the tail, archived late
	s.want("1.3")
	s.silent()
	h.archive.complete(keyA, 1)
	s.want("1.done", "2.1")

	s = h.follow("", "1."+marker)
	s.want("2.1")
}

// open starts a stream that stays open until the returned func is called.
func (h *harness) open(token, session string) (int, string, func()) {
	h.t.Helper()
	ctx, cancel := context.WithCancel(h.t.Context())
	h.t.Cleanup(cancel)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, h.url+"/v1/events?namespace=team&session="+session, nil)
	check(h.t, err)
	req.Header.Set("Authorization", "Bearer "+token)
	res, err := http.DefaultClient.Do(req)
	check(h.t, err)
	h.t.Cleanup(func() { _ = res.Body.Close() })
	var body []byte
	if res.StatusCode != http.StatusOK {
		body, err = io.ReadAll(res.Body)
		check(h.t, err)
	}
	return res.StatusCode, strings.TrimSpace(string(body)), cancel
}

func TestMainAgentOnly(t *testing.T) {
	h := newHarness(t)
	mixed := func(n int64) json.RawMessage {
		if slices.Contains([]int64{2, 4, 5, 8, 9, 10, 12, 13}, n) {
			return json.RawMessage(`{"type":"agent.message","agent_id":"a1"}`)
		}
		return data(n)
	}
	p := h.pod("192.0.2.1", 1, 7)
	p.data = mixed
	h.archive.put(keyA, 1, 1, 3, mixed)
	h.status("s-a", v1alpha1.PhaseRunning, 1, "192.0.2.1")

	s := h.follow("&agent=main", "")
	s.want("1.1", "1.3", "1.6", "1.7")
	s.stop()

	s = h.follow("&agent=main", "1.3")
	s.want("1.6", "1.7")
	beats := s.beats.Load()
	p.publish(10) // nothing but what is left out
	s.silent()
	if s.beats.Load() == beats {
		t.Error("no heartbeat while everything is left out")
	}
	p.publish(11)
	s.want("1.11")
	p.publish(13)
	s.silent()
	p.kill()
	// The archive goes on after what was left out: that is no gap.
	h.archive.put(keyA, 1, 4, 14, mixed)
	s.want("1.14")
	h.archive.complete(keyA, 1)
	s.want("1.done")

	s = h.follow("&agent=main&follow=false", "1.11")
	s.want("1.14", "1.done")
	s.end()
	s = h.follow("&follow=false", "1.11")
	s.want("1.12", "1.13", "1.14", "1.done")
	s.end()

	for _, query := range []string{
		"namespace=team&session=s-a&agent=a1", "namespace=team&session=s-a&agent=",
		"namespace=team", "session=s-a", "namespace=team&session=x/s-a", "namespace=Team&session=s-a",
	} {
		h.want(400, "pool-a", "GET", "/v1/events?"+query, nil)
	}
}

func TestAPodCannotNameItsEvents(t *testing.T) {
	h := newHarness(t)
	forged := func(int64) json.RawMessage {
		return json.RawMessage(`{"type":"agent.message","id":"9.9","run":7,"id":"8.8"}`)
	}
	h.pod("192.0.2.1", 1, 2).data = forged
	h.archive.put(keyA, 1, 1, 1, forged)
	h.status("s-a", v1alpha1.PhaseRunning, 1, "192.0.2.1")
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, h.url+eventsURL+"&follow=false", nil)
	check(t, err)
	req.Header.Set("Authorization", "Bearer pool-a")
	res, err := http.DefaultClient.Do(req)
	check(t, err)
	defer func() { _ = res.Body.Close() }()
	var got []string
	for lines := bufio.NewScanner(res.Body); lines.Scan(); {
		if value, ok := strings.CutPrefix(lines.Text(), "data: "); ok {
			got = append(got, value)
		}
	}
	want := []string{`{"id":"1.1","run":1,"type":"agent.message"}`, `{"id":"1.2","run":1,"type":"agent.message"}`}
	if !slices.Equal(got, want) {
		t.Errorf("data %v, want %v", got, want)
	}
}

func TestStreamsAreLimitedPerPool(t *testing.T) {
	h := newHarness(t)
	opened := func(token, session string) func() {
		t.Helper()
		code, body, stop := h.open(token, session)
		if code != http.StatusOK {
			t.Fatalf("%s %s: %d %s", token, session, code, body)
		}
		return stop
	}
	refused := func(token, session string) {
		t.Helper()
		if code, body, _ := h.open(token, session); code != http.StatusServiceUnavailable || body != `{"error":"too_many_streams"}` {
			t.Fatalf("%s %s: %d %s", token, session, code, body)
		}
	}
	freed := func(token, session string) {
		t.Helper()
		for end := time.Now().Add(5 * time.Second); ; time.Sleep(20 * time.Millisecond) {
			code, _, _ := h.open(token, session)
			if code == http.StatusOK {
				return
			}
			if time.Now().After(end) {
				t.Fatalf("no slot for %s %s", token, session)
			}
		}
	}
	var first func()
	for i := range 16 {
		if stop := opened("pool-a", "s-a"); i == 0 {
			first = stop
		}
	}
	refused("pool-a", "s-a")
	opened(adminToken, "s-a") // counts for the total only
	for range 15 {
		opened("pool-b", "s-b")
	}
	refused("pool-b", "s-b")
	refused(adminToken, "s-b")
	// A client that goes away gives its slot back,
	first()
	freed("pool-b", "s-b")
	refused(adminToken, "s-b")
	// and so does the end of the Session.
	check(t, h.kube.Delete(t.Context(), h.session("s-a")))
	freed(adminToken, "s-b")
}

// slowArchive takes long to say that it holds no more.
type slowArchive struct {
	archive.Archive
	wait time.Duration
}

func (a slowArchive) Events(ctx context.Context, key archive.SessionKey, after archive.Cursor) iter.Seq2[archive.Event, error] {
	return func(yield func(archive.Event, error) bool) {
		a.Archive.Events(ctx, key, after)(yield)
		time.Sleep(a.wait)
	}
}

// The end of the response has its own time, not what is left of the last event's.
func TestStreamEndsCleanlyLongAfterItsLastEvent(t *testing.T) {
	h := newHarness(t)
	h.archive.add(keyA, 1, 1, 2)
	h.server.Archive = slowArchive{h.archive, 600 * time.Millisecond}
	h.server.WriteWait, h.server.Heartbeat = 300*time.Millisecond, time.Hour
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, h.url+eventsURL+"&follow=false", nil)
	check(t, err)
	req.Header.Set("Authorization", "Bearer pool-a")
	res, err := http.DefaultClient.Do(req)
	check(t, err)
	defer func() { _ = res.Body.Close() }()
	body, err := io.ReadAll(res.Body)
	if err != nil || !strings.Contains(string(body), "id: 1.2\n") {
		t.Fatalf("%v: %q", err, body)
	}
}
