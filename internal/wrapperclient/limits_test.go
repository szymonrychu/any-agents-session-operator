package wrapperclient_test

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/szymonrychu/any-agents-session-operator/internal/wrapperclient"
)

// endless writes one line, or one body, that never ends.
func endless(prefix string) http.HandlerFunc {
	chunk := []byte(strings.Repeat("a", 32<<10))
	return func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, prefix)
		for {
			if _, err := w.Write(chunk); err != nil {
				return
			}
		}
	}
}

func events(c *wrapperclient.Client, to wrapperclient.Target, after uint64) (ids []uint64, err error) {
	err = c.Events(context.Background(), to, after, func(e wrapperclient.Event) error {
		ids = append(ids, e.ID)
		return nil
	})
	return ids, err
}

func TestEndlessAnswersStayFlat(t *testing.T) {
	for name, call := range map[string]func(*wrapperclient.Client, wrapperclient.Target) error{
		"event line": func(c *wrapperclient.Client, to wrapperclient.Target) error {
			_, err := events(c, to, 0)
			return err
		},
		"state": func(c *wrapperclient.Client, to wrapperclient.Target) error {
			_, err := c.State(context.Background(), to)
			return err
		},
		"transcript": func(c *wrapperclient.Client, to wrapperclient.Target) error {
			body, _, err := c.Transcript(context.Background(), to)
			if err != nil {
				return err
			}
			defer func() { _ = body.Close() }()
			n, err := io.Copy(io.Discard, body)
			if n > 4<<20 {
				t.Errorf("transcript: %d bytes passed the limit", n)
			}
			return err
		},
		"subagents": func(c *wrapperclient.Client, to wrapperclient.Target) error {
			body, err := c.Subagents(context.Background(), to)
			if err != nil {
				return err
			}
			defer func() { _ = body.Close() }()
			n, err := io.Copy(io.Discard, body)
			if n > 4<<20 {
				t.Errorf("subagents: %d bytes passed the limit", n)
			}
			return err
		},
	} {
		prefix := "data: "
		if name == "state" {
			prefix = `{"state":"`
		}
		c, to := client(t, endless(prefix))
		c.MaxTranscript, c.MaxSubagents = 4<<20, 4<<20
		var before, after runtime.MemStats
		runtime.ReadMemStats(&before)
		err := call(c, to)
		runtime.ReadMemStats(&after)
		if !errors.Is(err, wrapperclient.ErrViolation) {
			t.Errorf("%s: %v", name, err)
		}
		if grown := after.TotalAlloc - before.TotalAlloc; grown > 8<<20 {
			t.Errorf("%s: allocated %d bytes", name, grown)
		}
	}
}

func TestSeqMustIncrease(t *testing.T) {
	event := func(id, data string) string { return "id: " + id + "\nevent: agent.message\ndata: " + data + "\n\n" }
	gap := func(id string) string { return "id: " + id + "\nevent: gap\ndata: {\"seq\":" + id + "}\n\n" }
	for name, c := range map[string]struct {
		stream string
		after  uint64
		ok     int // events handled before the violation
		bad    bool
	}{
		"ascending":            {event("5", `{"seq":5}`) + event("7", `{}`), 4, 2, false},
		"gap after a restart":  {gap("0") + event("1", `{}`), 9, 2, false},
		"gap ahead":            {gap("8") + event("9", `{}`), 4, 2, false},
		"zero":                 {event("0", `{}`), 0, 0, true},
		"no id":                {"event: agent.message\ndata: {}\n\n", 0, 0, true},
		"not a number":         {event("-1", `{}`), 0, 0, true},
		"too large":            {event("9223372036854775807", `{}`), 0, 0, true},
		"repeated":             {event("2", `{}`) + event("2", `{}`), 0, 1, true},
		"not after the cursor": {event("4", `{}`), 4, 0, true},
		"other seq in data":    {event("1", `{"seq":99}`), 0, 0, true},
		"data not json":        {event("1", `nope`), 0, 0, true},
	} {
		cl, to := client(t, func(w http.ResponseWriter, _ *http.Request) { _, _ = io.WriteString(w, c.stream) })
		ids, err := events(cl, to, c.after)
		if len(ids) != c.ok || errors.Is(err, wrapperclient.ErrViolation) != c.bad || !c.bad && err != nil {
			t.Errorf("%s: %v %v", name, ids, err)
		}
	}
}

func TestCallsAreBoundInTime(t *testing.T) {
	hang := func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/state" {
			w.(http.Flusher).Flush()
		}
		<-r.Context().Done()
	}
	c, to := client(t, hang)
	c.CallTimeout, c.TransferTimeout, c.IdleTimeout = 100*time.Millisecond, 100*time.Millisecond, 100*time.Millisecond
	start := time.Now()
	if _, err := c.State(context.Background(), to); err == nil {
		t.Error("state answered")
	}
	body, _, err := c.Transcript(context.Background(), to)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := io.ReadAll(body); err == nil {
		t.Error("transcript ended well")
	}
	_ = body.Close()
	// A silent stream is an ordinary failure: the caller reconnects.
	if _, err := events(c, to, 0); err == nil || errors.Is(err, wrapperclient.ErrViolation) {
		t.Errorf("silent stream: %v", err)
	}
	if took := time.Since(start); took > 5*time.Second {
		t.Errorf("took %s", took)
	}
}

// Heartbeats keep a stream open, and a slow handler is not silence of the pod.
func TestIdleTimeoutSparesALiveStream(t *testing.T) {
	c, to := client(t, func(w http.ResponseWriter, _ *http.Request) {
		for i := 1; i <= 3; i++ {
			for range 4 {
				time.Sleep(50 * time.Millisecond)
				_, _ = io.WriteString(w, ": heartbeat\n\n")
				w.(http.Flusher).Flush()
			}
			_, _ = io.WriteString(w, "id: "+strconv.Itoa(i)+"\ndata: {}\n\n")
		}
	})
	c.IdleTimeout = 150 * time.Millisecond
	seen := 0
	err := c.Events(context.Background(), to, 0, func(wrapperclient.Event) error {
		seen++
		time.Sleep(200 * time.Millisecond)
		return nil
	})
	if err != nil || seen != 3 {
		t.Fatalf("%d events, %v", seen, err)
	}
}

func TestHeadersAreBoundAndRedirectsRefused(t *testing.T) {
	elsewhere := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		t.Error("followed a redirect of the pod")
	}))
	defer elsewhere.Close()
	c, to := client(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/state" {
			w.Header().Set("X-Big", strings.Repeat("a", 128<<10))
			return
		}
		http.Redirect(w, r, elsewhere.URL, http.StatusTemporaryRedirect)
	})
	if _, err := c.State(context.Background(), to); err == nil {
		t.Error("huge headers accepted")
	}
	if err := c.Interrupt(context.Background(), to); err == nil {
		t.Error("redirect accepted")
	}
}
