package mcpgateway

import (
	"context"
	"io"
	"log"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"testing"

	"github.com/szymonrychu/any-agents-session-operator/api/v1alpha1"
)

type logBuffer struct {
	mu sync.Mutex
	b  strings.Builder
}

func (l *logBuffer) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.Write(p)
}

func (l *logBuffer) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.String()
}

// What a server or a token endpoint writes back, such as the login it was just sent, reaches no
// error and no log line.
func TestNoTextOfAPeer(t *testing.T) {
	logs := &logBuffer{}
	old, output, flags := slog.Default(), log.Writer(), log.Flags()
	slog.SetDefault(slog.New(slog.NewTextHandler(logs, &slog.HandlerOptions{Level: slog.LevelDebug})))
	t.Cleanup(func() {
		slog.SetDefault(old)
		log.SetOutput(output)
		log.SetFlags(flags)
	})
	raw := func(answer func(secret string) string, secret func(r *http.Request) string) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			s := secret(r)
			c, _, err := http.NewResponseController(w).Hijack()
			if err != nil {
				t.Error(err)
				return
			}
			_, _ = io.WriteString(c, answer(s))
			_ = c.Close()
		}
	}
	for name, answer := range map[string]func(string) string{
		"bad Location": func(s string) string {
			return "HTTP/1.1 302 Found\r\nLocation: http://x/%zz" + s + "\r\nContent-Length: 0\r\n\r\n"
		},
		"bad status": func(s string) string { return "HTTP/1.1 " + s + "\r\n\r\n" },
		"not http":   func(s string) string { return s + "\r\n\r\n" },
		"bad header": func(s string) string { return "HTTP/1.1 200 OK\r\n" + s + "\r\n\r\n" },
	} {
		g := New(Options{Direct: fakeKube(t, adminSecret("sessions")), Transport: serve(t, map[string]http.HandlerFunc{
			"mcp.tools.svc": raw(answer, func(r *http.Request) string {
				return strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
			}),
			"auth.tools.svc": raw(answer, func(r *http.Request) string {
				_, password, _ := r.BasicAuth()
				return password
			}),
		})})
		static := loginServer("sessions", "s", v1alpha1.GrantClientCredentials)
		static.Spec.Auth = &v1alpha1.McpAuth{Token: &v1alpha1.McpTokenAuth{SecretRef: *ref("clientSecret")}}
		oauth := loginServer("sessions", "s", v1alpha1.GrantClientCredentials)
		for peer, server := range map[string]*v1alpha1.AgentMcpServer{"server": static, "token endpoint": oauth} {
			// What discovery writes to the condition.
			_, err := discoverer(g).discover(context.Background(), server)
			if err == nil || strings.Contains(err.Error(), secretText) {
				t.Errorf("%s, %s: %v", peer, name, err)
			}
		}
		g.Close()
	}
	if strings.Contains(logs.String(), secretText) {
		t.Errorf("logs: %s", logs)
	}
}
