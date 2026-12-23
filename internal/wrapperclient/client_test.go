package wrapperclient_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"

	"github.com/szymonrychu/any-agents-session-operator/internal/wrapperclient"
)

func client(t *testing.T, h http.HandlerFunc) (*wrapperclient.Client, wrapperclient.Target) {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Aaso-Run", r.Header.Get("X-Aaso-Run"))
		w.Header().Set("X-Aaso-Protocol", wrapperclient.Protocol)
		h(w, r)
	}))
	t.Cleanup(srv.Close)
	return dial(srv)
}

func dial(srv *httptest.Server) (*wrapperclient.Client, wrapperclient.Target) {
	host, port, _ := net.SplitHostPort(srv.Listener.Addr().String())
	p, _ := strconv.Atoi(port)
	return &wrapperclient.Client{Port: p}, wrapperclient.Target{IP: host, RunID: wrapperclient.RunID("uid", 1)}
}

// Another pod may have taken the address: nothing it answers is used.
func TestAnotherRunIsRefused(t *testing.T) {
	for name, header := range map[string]string{"another run": "uid/2", "no header": ""} {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			if header != "" {
				w.Header().Set("X-Aaso-Run", header)
			}
			_, _ = io.WriteString(w, "id: 1\nevent: assistant_text\ndata: {}\n\n")
		}))
		t.Cleanup(srv.Close)
		c, to := dial(srv)
		err := c.Events(context.Background(), to, 0, func(wrapperclient.Event) error {
			t.Errorf("%s: event handled", name)
			return nil
		})
		if !errors.Is(err, wrapperclient.ErrWrongRun) {
			t.Errorf("%s: %v", name, err)
		}
		if _, _, err := c.Transcript(context.Background(), to); !errors.Is(err, wrapperclient.ErrWrongRun) {
			t.Errorf("%s: transcript: %v", name, err)
		}
	}
	c, to := client(t, func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusMisdirectedRequest) })
	if err := c.Interrupt(context.Background(), to); !errors.Is(err, wrapperclient.ErrWrongRun) {
		t.Errorf("421: %v", err)
	}
}

// An image of another release answers: nothing of it is used.
func TestAnotherProtocolIsAViolation(t *testing.T) {
	for _, header := range []string{"", "2", wrapperclient.Protocol} {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("X-Aaso-Run", r.Header.Get("X-Aaso-Run"))
			if header != "" {
				w.Header().Set("X-Aaso-Protocol", header)
			}
		}))
		t.Cleanup(srv.Close)
		c, to := dial(srv)
		err := c.Ready(context.Background(), to)
		if header == wrapperclient.Protocol {
			if err != nil {
				t.Errorf("own protocol: %v", err)
			}
			continue
		}
		if !errors.Is(err, wrapperclient.ErrViolation) || !strings.Contains(err.Error(), "spec.harness.image") {
			t.Errorf("protocol %q: %v", header, err)
		}
	}
}

func TestEventsResumesAfterTheLastID(t *testing.T) {
	c, to := client(t, func(w http.ResponseWriter, r *http.Request) {
		_, _ = fmt.Fprintf(w, "event: gap\ndata: {\"type\":\"gap\"}\n\n: heartbeat\n\nid: %s0\nevent: assistant_text\ndata: {\"text\":\"hi\"}\n\n",
			r.Header.Get("Last-Event-ID"))
	})
	var got []string
	err := c.Events(context.Background(), to, 4, func(e wrapperclient.Event) error {
		got = append(got, fmt.Sprintf("%d %s %s", e.ID, e.Type, e.Data))
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	want := `[0 gap {"type":"gap"} 40 assistant_text {"text":"hi"}]`
	if fmt.Sprint(got) != want {
		t.Errorf("got %v", got)
	}
}

func TestErrorsCarryTheCode(t *testing.T) {
	c, to := client(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost {
			w.WriteHeader(http.StatusUnprocessableEntity)
			_, _ = io.WriteString(w, `{"error":"blocked_command"}`)
			return
		}
		w.WriteHeader(http.StatusNotFound)
	})
	_, err := c.Messages(context.Background(), to, wrapperclient.Message{ID: "p", Text: "/exit"})
	if e, ok := err.(*wrapperclient.Error); !ok || e.Code != "blocked_command" || !e.Permanent() {
		t.Errorf("message: %v", err)
	}
	if _, _, err := c.Transcript(context.Background(), to); err != wrapperclient.ErrNoTranscript {
		t.Errorf("transcript: %v", err)
	}
}

func TestHandshake(t *testing.T) {
	c, to := client(t, func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		switch r.Method + " " + r.URL.Path {
		case "POST /v1/start":
			_, _ = fmt.Fprintf(w, `{"claude_session_id":%q}`, body)
		case "POST /v1/messages":
			_, _ = io.WriteString(w, `{"disposition":"started","turn_id":"t","confirmed":true,"state":"confirmed"}`)
		case "GET /v1/messages/u.1":
			_, _ = io.WriteString(w, `{"id":"u.1","state":"dropped","turn_id":"t"}`)
		case "GET /v1/state":
			_, _ = io.WriteString(w, `{"ready_once":true,"transcript_bytes":42}`)
		}
	})
	ctx := context.Background()
	if sent, err := c.Start(ctx, to, "abc"); err != nil || sent != `{"resume":"abc"}` {
		t.Errorf("start: %s %v", sent, err)
	}
	d, err := c.Messages(ctx, to, wrapperclient.Message{ID: "u.1", Text: "go"})
	if err != nil || !d.Confirmed || d.State != wrapperclient.MessageConfirmed {
		t.Errorf("delivery: %+v %v", d, err)
	}
	m, err := c.Message(ctx, to, "u.1")
	if err != nil || m.State != wrapperclient.MessageDropped || m.TurnID != "t" {
		t.Errorf("message: %+v %v", m, err)
	}
	if s, err := c.State(ctx, to); err != nil || s.TranscriptBytes != 42 {
		t.Errorf("state: %+v %v", s, err)
	}
}
