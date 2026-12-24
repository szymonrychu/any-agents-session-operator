package api_test

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"iter"
	"log"
	"maps"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"github.com/szymonrychu/any-agents-session-operator/api/v1alpha1"
	"github.com/szymonrychu/any-agents-session-operator/internal/api"
	"github.com/szymonrychu/any-agents-session-operator/internal/archive"
	"github.com/szymonrychu/any-agents-session-operator/internal/queue"
	"github.com/szymonrychu/any-agents-session-operator/internal/wrapperclient"
)

var (
	dsn     string
	schemas atomic.Int64
)

func TestMain(m *testing.M) {
	os.Exit(run(m))
}

func run(m *testing.M) int {
	// timeout stops the container even if the test binary dies without cleanup.
	out, err := exec.Command("docker", "run", "-d", "--rm", "--tmpfs", "/var/lib/postgresql/data", "-p", "127.0.0.1::5432",
		"-e", "POSTGRES_HOST_AUTH_METHOD=trust", "--entrypoint", "timeout",
		"postgres:17-alpine", "900", "docker-entrypoint.sh", "postgres").Output()
	if err != nil {
		var ee *exec.ExitError
		if errors.As(err, &ee) {
			log.Printf("%s", ee.Stderr)
		}
		log.Printf("FAIL: the api tests need Docker and postgres: %v", err)
		return 1
	}
	id := strings.TrimSpace(string(out))
	defer func() { _ = exec.Command("docker", "rm", "-f", "-v", id).Run() }()
	port, err := exec.Command("docker", "port", id, "5432/tcp").Output()
	if err != nil {
		log.Printf("FAIL: container port: %v", err)
		return 1
	}
	addr, _, _ := strings.Cut(strings.TrimSpace(string(port)), "\n")
	dsn = "postgres://postgres@" + addr + "/postgres?sslmode=disable"
	for deadline := time.Now().Add(time.Minute); ; time.Sleep(200 * time.Millisecond) {
		c, err := pgx.Connect(context.Background(), dsn)
		if err == nil {
			_ = c.Close(context.Background())
			break
		}
		if time.Now().After(deadline) {
			log.Printf("FAIL: postgres not ready: %v", err)
			return 1
		}
	}
	return m.Run()
}

func check(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

// memory is an Archive.
type memory struct {
	mu          sync.Mutex
	events      map[archive.SessionKey]map[archive.Cursor]json.RawMessage
	transcripts map[archive.SessionKey]string
}

func (m *memory) PutTranscript(_ context.Context, k archive.SessionKey, _ int, _ string, r io.ReaderAt, size int64) error {
	b, err := io.ReadAll(io.NewSectionReader(r, 0, size))
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.transcripts == nil {
		m.transcripts = map[archive.SessionKey]string{}
	}
	m.transcripts[k] = string(b)
	return err
}

func (m *memory) Transcript(_ context.Context, k archive.SessionKey) (io.ReadCloser, string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	body, ok := m.transcripts[k]
	if !ok {
		return nil, "", archive.ErrNotFound
	}
	return io.NopCloser(strings.NewReader(body)), "claude-id", nil
}

func (m *memory) AppendEvents(_ context.Context, k archive.SessionKey, run int, events []archive.Event) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.events == nil {
		m.events = map[archive.SessionKey]map[archive.Cursor]json.RawMessage{}
	}
	if m.events[k] == nil {
		m.events[k] = map[archive.Cursor]json.RawMessage{}
	}
	for _, e := range events {
		m.events[k][archive.Cursor{Run: run, Seq: e.Seq}] = e.Data
	}
	return nil
}

func (m *memory) Events(_ context.Context, k archive.SessionKey, after archive.Cursor) iter.Seq2[archive.Event, error] {
	m.mu.Lock()
	var out []archive.Event
	for c, data := range m.events[k] {
		if c.Run > after.Run || c.Run == after.Run && c.Seq > after.Seq {
			out = append(out, archive.Event{Run: c.Run, Seq: c.Seq, Data: data})
		}
	}
	m.mu.Unlock()
	slices.SortFunc(out, func(a, b archive.Event) int {
		if a.Run != b.Run {
			return a.Run - b.Run
		}
		return int(a.Seq - b.Seq)
	})
	return func(yield func(archive.Event, error) bool) {
		for _, e := range out {
			if !yield(e, nil) {
				return
			}
		}
	}
}

func (m *memory) RunEvents(ctx context.Context, k archive.SessionKey, run int, after int64) iter.Seq2[archive.Event, error] {
	return func(yield func(archive.Event, error) bool) {
		for e, err := range m.Events(ctx, k, archive.Cursor{Run: run, Seq: after}) {
			if e.Run != run || !yield(e, err) {
				return
			}
		}
	}
}

func (m *memory) Delete(_ context.Context, k archive.SessionKey, keep ...int) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.transcripts, k)
	maps.DeleteFunc(m.events[k], func(c archive.Cursor, _ json.RawMessage) bool { return !slices.Contains(keep, c.Run) })
	return nil
}

func (m *memory) DeleteRun(_ context.Context, k archive.SessionKey, run int) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	maps.DeleteFunc(m.events[k], func(c archive.Cursor, _ json.RawMessage) bool { return c.Run == run })
	return nil
}

func data(n int64) json.RawMessage {
	return json.RawMessage(fmt.Sprintf(`{"seq":%d,"type":"agent.message"}`, n))
}

func (m *memory) add(k archive.SessionKey, run int, from, to int64) {
	m.put(k, run, from, to, data)
}

func (m *memory) put(k archive.SessionKey, run int, from, to int64, data func(int64) json.RawMessage) {
	var events []archive.Event
	for n := from; n <= to; n++ {
		events = append(events, archive.Event{Seq: n, Data: data(n)})
	}
	_ = m.AppendEvents(context.Background(), k, run, events)
}

// complete is what the follower does after the last save of a run.
func (m *memory) complete(k archive.SessionKey, run int) {
	_ = m.AppendEvents(context.Background(), k, run, []archive.Event{archive.RunComplete()})
}

// pod is a fake wrapper: it keeps the events floor..last and follows the protocol of /v1/events.
type pod struct {
	mu          sync.Mutex
	floor, last int64
	dead        bool
	busy        bool
	violate     bool // answer the events with a seq that is past
	data        func(int64) json.RawMessage
	asked       int
	run         string // the run id the wrapper was started with
	changed     chan struct{}
	srv         *httptest.Server
}

func (p *pod) publish(to int64) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.last = to
	close(p.changed)
	p.changed = make(chan struct{})
}

func (p *pod) kill() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.dead = true
	close(p.changed)
	p.changed = make(chan struct{})
}

func (p *pod) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	p.mu.Lock()
	dead, busy, run, newest := p.dead, p.busy, p.run, p.last
	p.mu.Unlock()
	w.Header().Set("X-Aaso-Run", run)
	w.Header().Set("X-Aaso-Protocol", wrapperclient.Protocol)
	switch {
	case dead:
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	case r.Header.Get("X-Aaso-Run") != run:
		w.WriteHeader(http.StatusMisdirectedRequest)
		return
	case r.URL.Path == "/v1/state":
		_ = json.NewEncoder(w).Encode(map[string]any{"run_id": run, "last_seq": newest})
		return
	case r.URL.Path == "/v1/interrupt":
		if !busy {
			w.WriteHeader(http.StatusConflict)
		}
		return
	}
	p.mu.Lock()
	p.asked++
	violate := p.violate
	p.mu.Unlock()
	if violate {
		_, _ = fmt.Fprintf(w, "id: 0\nevent: agent.message\ndata: {\"seq\":0}\n\n")
		return
	}
	next, _ := strconv.ParseInt(r.Header.Get("Last-Event-ID"), 10, 64)
	next++
	for first := true; ; first = false {
		p.mu.Lock()
		floor, last, dead, changed := p.floor, p.last, p.dead, p.changed
		p.mu.Unlock()
		if dead {
			return
		}
		if first && next < floor {
			_, _ = fmt.Fprintf(w, "id: %d\nevent: gap\ndata: {\"type\":\"gap\",\"seq\":%d}\n\n", floor-1, floor-1)
			next = floor
		}
		for ; next <= last; next++ {
			_, _ = fmt.Fprintf(w, "id: %d\nevent: agent.message\ndata: %s\n\n", next, p.data(next))
		}
		w.(http.Flusher).Flush()
		select {
		case <-changed:
		case <-r.Context().Done():
			return
		}
	}
}

const adminToken = "admin-token"

const eventsURL = "/v1/events?namespace=team&session=s-a"

var marker = strconv.FormatInt(archive.RunCompleteSeq, 10)

type harness struct {
	t       *testing.T
	server  *api.Server
	url     string
	kube    client.Client
	queue   *queue.Postgres
	archive *memory
	mu      sync.Mutex
	pods    map[string]string // pod IP to address
}

func newHarness(t *testing.T) *harness {
	t.Helper()
	t.Parallel()
	scheme := runtime.NewScheme()
	check(t, errors.Join(clientgoscheme.AddToScheme(scheme), v1alpha1.AddToScheme(scheme)))
	var objects []client.Object
	for _, name := range []string{"a", "b"} {
		objects = append(objects,
			&v1alpha1.SessionPool{
				ObjectMeta: metav1.ObjectMeta{Namespace: "team", Name: name},
				Spec:       v1alpha1.SessionPoolSpec{MaxSessions: 2},
				Status:     v1alpha1.SessionPoolStatus{TokenHash: v1alpha1.HashToken("pool-" + name)},
			},
			&v1alpha1.Session{
				ObjectMeta: metav1.ObjectMeta{Namespace: "team", Name: "s-" + name, UID: types.UID("uid-" + name)},
				Spec:       v1alpha1.SessionSpec{AgentRef: "agent", PoolRef: v1alpha1.ObjectName(name)},
			})
	}
	h := &harness{t: t, archive: &memory{}, pods: map[string]string{}}
	h.kube = fake.NewClientBuilder().WithScheme(scheme).WithObjects(objects...).
		WithStatusSubresource(&v1alpha1.Session{}, &v1alpha1.SessionPool{}).Build()
	q, err := queue.Open(t.Context(), queue.Config{DSN: dsn, Schema: fmt.Sprintf("api%d", schemas.Add(1))})
	check(t, err)
	t.Cleanup(q.Close)
	h.queue = q
	// The Sessions of the objects, as the controller leaves them after their first run: they take messages.
	for _, o := range objects {
		s, ok := o.(*v1alpha1.Session)
		if !ok {
			continue
		}
		_, err := q.EnqueueSession(t.Context(), queue.SessionRef{Namespace: s.Namespace, Name: s.Name}, string(s.UID),
			queue.PoolRef{Namespace: s.Namespace, Name: string(s.Spec.PoolRef)}, 0, queue.Trigger{}, queue.Log{})
		check(t, err)
		item, err := q.Claim(t.Context(), queue.Limits{Default: 1})
		check(t, err)
		check(t, q.Release(t.Context(), item.ID, true))
	}
	tokenFile := filepath.Join(t.TempDir(), "admin")
	check(t, os.WriteFile(tokenFile, []byte(adminToken+"\n"), 0o600))
	dialer := &net.Dialer{}
	wrapper := &wrapperclient.Client{HTTP: &http.Client{Transport: &http.Transport{
		DisableKeepAlives: true,
		DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
			ip, _, _ := net.SplitHostPort(addr)
			h.mu.Lock()
			real := h.pods[ip]
			h.mu.Unlock()
			return dialer.DialContext(ctx, network, real)
		},
	}}}
	h.server = &api.Server{
		Client: h.kube, Queue: q, Archive: h.archive, Wrapper: wrapper, AdminTokenFile: tokenFile,
		Poll: 10 * time.Millisecond, Heartbeat: 20 * time.Millisecond, GapWait: 500 * time.Millisecond,
		RunWait: time.Hour,
	}
	srv := httptest.NewServer(h.server.Handler())
	t.Cleanup(srv.Close)
	h.url = srv.URL
	return h
}

func (h *harness) pod(ip string, floor, last int64) *pod {
	p := &pod{floor: floor, last: last, data: data, run: "uid-a/1", changed: make(chan struct{})}
	p.srv = httptest.NewServer(p)
	h.t.Cleanup(func() {
		p.srv.CloseClientConnections()
		p.srv.Close()
	})
	h.mu.Lock()
	defer h.mu.Unlock()
	h.pods[ip] = p.srv.Listener.Addr().String()
	return p
}

func (h *harness) session(name string) *v1alpha1.Session {
	h.t.Helper()
	s := &v1alpha1.Session{}
	check(h.t, h.kube.Get(h.t.Context(), types.NamespacedName{Namespace: "team", Name: name}, s))
	return s
}

func (h *harness) status(name string, phase v1alpha1.SessionPhase, run int32, ip string) {
	h.t.Helper()
	s := h.session(name)
	s.Status.Phase, s.Status.Run, s.Status.PodIP = phase, run, ip
	check(h.t, h.kube.Status().Update(h.t.Context(), s))
}

// call answers the status and the decoded body.
func (h *harness) call(token, method, path string, body any) (int, map[string]any) {
	h.t.Helper()
	var raw []byte
	switch b := body.(type) {
	case nil:
	case string:
		raw = []byte(b)
	default:
		var err error
		raw, err = json.Marshal(b)
		check(h.t, err)
	}
	req, err := http.NewRequestWithContext(h.t.Context(), method, h.url+path, bytes.NewReader(raw))
	check(h.t, err)
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	res, err := http.DefaultClient.Do(req)
	check(h.t, err)
	defer func() { _ = res.Body.Close() }()
	out := map[string]any{}
	_ = json.NewDecoder(res.Body).Decode(&out)
	return res.StatusCode, out
}

func (h *harness) want(code int, token, method, path string, body any) map[string]any {
	h.t.Helper()
	got, out := h.call(token, method, path, body)
	if got != code {
		h.t.Fatalf("%s %s: %d %v, want %d", method, path, got, out, code)
	}
	return out
}

type sse struct {
	t     *testing.T
	lines chan string // "<id> <event>", closed at the end of the stream
	beats atomic.Int64
	stop  context.CancelFunc
}

func (h *harness) follow(query, lastEventID string) *sse {
	h.t.Helper()
	ctx, cancel := context.WithCancel(h.t.Context())
	h.t.Cleanup(cancel)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, h.url+eventsURL+query, nil)
	check(h.t, err)
	req.Header.Set("Authorization", "Bearer pool-a")
	if lastEventID != "" {
		req.Header.Set("Last-Event-ID", lastEventID)
	}
	res, err := http.DefaultClient.Do(req)
	check(h.t, err)
	if res.StatusCode != http.StatusOK {
		h.t.Fatalf("events: %d", res.StatusCode)
	}
	s := &sse{t: h.t, lines: make(chan string, 1000), stop: cancel}
	go func() {
		defer close(s.lines)
		defer func() { _ = res.Body.Close() }()
		lines := bufio.NewScanner(res.Body)
		id := ""
		for lines.Scan() {
			field, value, _ := strings.Cut(lines.Text(), ": ")
			switch field {
			case "id":
				id = value
			case "event":
				s.lines <- id + " " + value
			case "":
				s.beats.Add(1)
			}
		}
	}()
	return s
}

// want expects exactly these events next; "1.3" is an event of the session, "1.3 gap" a gap.
func (s *sse) want(events ...string) {
	s.t.Helper()
	for _, want := range events {
		name, done := strings.CutSuffix(want, "done")
		switch {
		case done: // the run.complete marker of a run
			want = name + marker + " run.complete"
		case strings.HasSuffix(want, "lost"): // a run given up on
			want = strings.TrimSuffix(want, "lost") + marker + " gap"
		case !strings.Contains(want, " "):
			want += " agent.message"
		}
		select {
		case got, ok := <-s.lines:
			if !ok || got != want {
				s.t.Fatalf("event %q (open %v), want %q", got, ok, want)
			}
		case <-time.After(5 * time.Second):
			s.t.Fatalf("no event, want %q", want)
		}
	}
}

func (s *sse) silent() {
	s.t.Helper()
	select {
	case got, ok := <-s.lines:
		s.t.Fatalf("unexpected %q (open %v)", got, ok)
	case <-time.After(150 * time.Millisecond):
	}
}

func (s *sse) end() {
	s.t.Helper()
	select {
	case got, ok := <-s.lines:
		if ok {
			s.t.Fatalf("unexpected %q", got)
		}
	case <-time.After(5 * time.Second):
		s.t.Fatal("stream did not end")
	}
}
