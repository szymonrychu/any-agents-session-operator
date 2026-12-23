package hooks

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"
)

func newServer(t *testing.T) *Server {
	t.Helper()
	s, err := NewServer("tok-123")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Close)
	return s
}

func post(t *testing.T, url, token, body string) (int, string) {
	t.Helper()
	req, _ := http.NewRequest(http.MethodPost, url, strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	b, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, strings.TrimSpace(string(b))
}

func TestListensOnLoopbackAndBuildsEventURLs(t *testing.T) {
	s := newServer(t)
	if !strings.HasPrefix(s.URL(Stop), "http://127.0.0.1:") || !strings.HasSuffix(s.URL(Stop), "/hooks/Stop") {
		t.Fatalf("url = %s", s.URL(Stop))
	}
}

func TestAuthRequiresBearerToken(t *testing.T) {
	s := newServer(t)
	for _, tok := range []string{"", "wrong", "tok-1234"} {
		if code, _ := post(t, s.URL(Stop), tok, `{}`); code != http.StatusUnauthorized {
			t.Errorf("token %q: status %d, want 401", tok, code)
		}
	}
	if code, body := post(t, s.URL(Stop), "tok-123", `{}`); code != 200 || body != "{}" {
		t.Fatalf("status %d body %q", code, body)
	}
}

func TestHandlersReceiveDecodedPayload(t *testing.T) {
	s := newServer(t)
	got := make(chan Payload, 1)
	s.Handle(Stop, func(_ context.Context, p Payload) error { got <- p; return nil })
	body := `{"session_id":"s1","hook_event_name":"Stop","last_assistant_message":"done","stop_hook_active":false,"extra":1}`
	if code, _ := post(t, s.URL(Stop), "tok-123", body); code != 200 {
		t.Fatalf("status %d", code)
	}
	p := <-got
	if p.SessionID != "s1" || p.LastAssistantMessage != "done" || p.Event != Stop {
		t.Fatalf("payload = %+v", p)
	}
	if !bytes.Contains(p.Raw, []byte(`"extra":1`)) {
		t.Fatalf("raw = %s", p.Raw)
	}
}

func TestUnknownEventAndBadMethodAndBadJSON(t *testing.T) {
	s := newServer(t)
	base := strings.TrimSuffix(s.URL(Stop), "Stop")
	if code, _ := post(t, base+"Nope", "tok-123", `{}`); code != http.StatusNotFound {
		t.Errorf("unknown event: %d", code)
	}
	if code, _ := post(t, s.URL(Stop), "tok-123", `not json`); code != http.StatusBadRequest {
		t.Errorf("bad json: %d", code)
	}
	req, _ := http.NewRequest(http.MethodGet, s.URL(Stop), nil)
	req.Header.Set("Authorization", "Bearer tok-123")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusMethodNotAllowed {
		t.Errorf("GET: %d", resp.StatusCode)
	}
}

func TestBodyLimit(t *testing.T) {
	s := newServer(t)
	big := `{"prompt":"` + strings.Repeat("a", MaxBodyBytes+10) + `"}`
	if code, _ := post(t, s.URL(UserPromptSubmit), "tok-123", big); code != http.StatusRequestEntityTooLarge {
		t.Fatalf("status %d", code)
	}
}

func TestObserverErrorDoesNotFailNonDecisionEvents(t *testing.T) {
	s := newServer(t)
	s.Handle(PostToolUse, func(context.Context, Payload) error { return errors.New("boom") })
	if code, body := post(t, s.URL(PostToolUse), "tok-123", `{}`); code != 200 || body != "{}" {
		t.Fatalf("status %d body %q", code, body)
	}
}
