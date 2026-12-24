package api

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

// Anyone can cause both on the open reads: a slow read and a client that hangs up.
func TestARequestThatEndedEarly(t *testing.T) {
	var log bytes.Buffer
	defer slog.SetDefault(slog.Default())
	slog.SetDefault(slog.New(slog.NewTextHandler(&log, nil)))
	answer := func(err error) *httptest.ResponseRecorder {
		w := httptest.NewRecorder()
		failWith(w, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/", nil), fmt.Errorf("read: %w", err))
		return w
	}
	got := answer(context.DeadlineExceeded)
	if got.Code != http.StatusGatewayTimeout || strings.TrimSpace(got.Body.String()) != `{"error":"timeout"}` {
		t.Errorf("deadline: %d %s", got.Code, got.Body)
	}
	answer(context.Canceled)
	if strings.Contains(log.String(), "level=ERROR") {
		t.Errorf("logged: %s", log.String())
	}
}
