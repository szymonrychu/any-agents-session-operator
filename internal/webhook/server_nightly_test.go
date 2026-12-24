//go:build nightly

package webhook

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestLargeEventsAtOnce(t *testing.T) {
	w := newWorld(t, signedHook())
	// Longer than any machine needs to store the events one after the other.
	w.h.bodyWait = time.Minute
	server := httptest.NewServer(w.h.Handler())
	t.Cleanup(server.Close)
	body := `{"n":1,"a":"` + strings.Repeat("x", 20<<20) + `"}`
	signature := sign(body)

	var all, done sync.WaitGroup
	rest := make(chan struct{})
	for range 4 {
		all.Add(1)
		held := sync.OnceFunc(all.Done)
		done.Go(func() {
			defer held()
			r, err := http.NewRequest(http.MethodPost, server.URL+"/hooks/signed",
				&gated{body: strings.NewReader(body[:len(body)-1]), held: held, rest: rest})
			if err != nil {
				t.Error(err)
				return
			}
			r.ContentLength = int64(len(body))
			r.Header.Set("X-Hub-Signature-256", signature)
			answer, err := http.DefaultClient.Do(r)
			if err != nil {
				t.Error(err)
				return
			}
			_ = answer.Body.Close()
			if answer.StatusCode != http.StatusAccepted {
				t.Errorf("one of 4 large events at once: %d", answer.StatusCode)
			}
		})
	}
	all.Wait()
	close(rest)
	done.Wait()
}

// gated sends all of its body but the last byte, says so, and sends that one when told to.
type gated struct {
	body io.Reader
	held func()
	rest <-chan struct{}
	sent bool
}

func (g *gated) Read(p []byte) (int, error) {
	n, err := g.body.Read(p)
	if err != io.EOF || g.sent {
		return n, err
	}
	g.sent = true
	g.held()
	<-g.rest
	p[0] = '}'
	return 1, io.EOF
}
