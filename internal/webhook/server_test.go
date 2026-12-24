package webhook

import (
	"bufio"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"github.com/szymonrychu/any-agents-session-operator/api/v1alpha1"
	"github.com/szymonrychu/any-agents-session-operator/internal/queue"
)

var (
	dsn     string
	schemas atomic.Int64
)

func TestMain(m *testing.M) {
	os.Exit(run(m))
}

// run gives the tests of the server a PostgreSQL; without Docker they are skipped and the
// others still run.
func run(m *testing.M) int {
	if err := exec.Command("docker", "info").Run(); err != nil {
		if os.Getenv("CI") != "" {
			log.Printf("FAIL: the webhook tests need Docker: %v", err)
			return 1
		}
		return m.Run()
	}
	// timeout stops the container even if the test binary dies without cleanup.
	out, err := exec.Command("docker", "run", "-d", "--rm", "--tmpfs", "/var/lib/postgresql/data", "-p", "127.0.0.1::5432",
		"-e", "POSTGRES_HOST_AUTH_METHOD=trust", "--entrypoint", "timeout",
		"postgres:17-alpine", "900", "docker-entrypoint.sh", "postgres").Output()
	if err != nil {
		log.Printf("FAIL: start postgres: %v", err)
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

const (
	ns     = "team"
	secret = "s3cr-of-the-test"
)

type world struct {
	t    *testing.T
	kube client.Client
	q    *queue.Postgres
	h    *Hooks
}

func newWorld(t *testing.T, objects ...client.Object) *world {
	t.Helper()
	if dsn == "" {
		t.Skip("the test needs Docker")
	}
	scheme := runtime.NewScheme()
	if err := errors.Join(clientgoscheme.AddToScheme(scheme), v1alpha1.AddToScheme(scheme)); err != nil {
		t.Fatal(err)
	}
	objects = append(objects,
		&v1alpha1.SessionPool{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "events"}},
		&corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "login"}, Data: map[string][]byte{"key": []byte(secret + "\n")}})
	kube := fake.NewClientBuilder().WithScheme(scheme).WithIndex(&v1alpha1.Webhook{}, pathField, indexPath).
		WithStatusSubresource(&v1alpha1.Webhook{}).WithObjects(objects...).Build()
	w := &world{t: t, kube: kube}
	w.q, w.h = w.copyOf(fmt.Sprintf("hooks%d", schemas.Add(1)))
	return w
}

// copyOf is one replica on the schema.
func (w *world) copyOf(schema string) (*queue.Postgres, *Hooks) {
	q, err := queue.Open(w.t.Context(), queue.Config{DSN: dsn, Schema: schema})
	if err != nil {
		w.t.Fatal(err)
	}
	w.t.Cleanup(q.Close)
	return q, New(Options{Client: w.kube, Secrets: w.kube, Queue: q, PublicURL: "https://hooks.example.com"})
}

func hook(name string, spec v1alpha1.WebhookSpec) *v1alpha1.Webhook {
	if spec.PoolRef == "" {
		spec.PoolRef = "events"
	}
	if spec.Path == "" {
		spec.Path = name
	}
	if spec.StartPrompt == "" {
		spec.StartPrompt = "start {{ .body.n }}"
	}
	return &v1alpha1.Webhook{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name, UID: types.UID("uid-" + name)}, Spec: spec}
}

func token() *v1alpha1.WebhookAuth {
	return &v1alpha1.WebhookAuth{Token: &v1alpha1.WebhookSecret{SecretKeyRef: v1alpha1.SecretKeyRef{Name: "login", Key: "key"}}}
}

func post(h *Hooks, path, body, bearer string) (int, string) {
	r := httptest.NewRequest(http.MethodPost, "/hooks/"+path, strings.NewReader(body))
	if bearer != "" {
		r.Header.Set("Authorization", "Bearer "+bearer)
	}
	r.Header.Add("X-Two", "a")
	r.Header.Add("X-Two", "b")
	return serveOne(h, r)
}

func serveOne(h *Hooks, r *http.Request) (int, string) {
	w := httptest.NewRecorder()
	h.Handler().ServeHTTP(w, r)
	var answer struct{ Trigger string }
	_ = json.Unmarshal(w.Body.Bytes(), &answer)
	return w.Code, answer.Trigger
}

func (w *world) entry(id string) queue.TriggerEntry {
	w.t.Helper()
	e, err := w.q.GetTrigger(w.t.Context(), uuid.MustParse(id))
	if err != nil {
		w.t.Fatal(err)
	}
	return e
}

func (w *world) entries() []queue.TriggerEntry {
	w.t.Helper()
	l, err := w.q.ListTriggers(w.t.Context(), queue.TriggerFilter{})
	if err != nil {
		w.t.Fatal(err)
	}
	return l
}

func TestAWebhook(t *testing.T) {
	none := int32(0)
	w := newWorld(t,
		hook("plain", v1alpha1.WebhookSpec{Auth: token(), Reuse: true, FollowupPrompt: "again {{ .body.n }}",
			StartPrompt: `start {{ .body.n }} {{ index .header "x-two" }}{{ index .header "authorization" }}`}),
		hook("filtered", v1alpha1.WebhookSpec{Filter: `body.n == 1`}),
		hook("template", v1alpha1.WebhookSpec{StartPrompt: "{{ .body.n.name }}"}),
		hook("command", v1alpha1.WebhookSpec{StartPrompt: "/exit"}),
		hook("unused", v1alpha1.WebhookSpec{FollowupPrompt: "{{ .body.n.name }}"}),
		hook("forgetful", v1alpha1.WebhookSpec{HistoryHours: &none}),
		hook("lost", v1alpha1.WebhookSpec{PoolRef: "gone"}),
		hook("unparsed", v1alpha1.WebhookSpec{Filter: "body.("}),
		hook("keyless", v1alpha1.WebhookSpec{Auth: &v1alpha1.WebhookAuth{
			Token: &v1alpha1.WebhookSecret{SecretKeyRef: v1alpha1.SecretKeyRef{Name: "none", Key: "key"}}}}),
		hook("startonly", v1alpha1.WebhookSpec{Reuse: true, FollowupPrompt: "{{ .body.n.name }}"}),
		hook("followonly", v1alpha1.WebhookSpec{Reuse: true, StartPrompt: "{{ .body.n.name }}", FollowupPrompt: "again"}),
		hook("moved", v1alpha1.WebhookSpec{}),
		&v1alpha1.SessionPool{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "other"}},
	)

	code, first := post(w.h, "plain", `{"n":1}`, secret)
	if code != http.StatusAccepted {
		t.Fatalf("started: %d", code)
	}
	e := w.entry(first)
	if e.Outcome != queue.OutcomeStarted || e.Trigger.Kind != "webhook" || e.Trigger.Name != "plain" || e.Trigger.ID != first ||
		e.Pool != "events" || string(e.Body) != `{"n":1}` || e.Headers["x-two"] != "a, b" {
		t.Errorf("started: %+v", e)
	}
	if _, ok := e.Headers["authorization"]; ok {
		t.Error("the login header is in the log")
	}
	items, err := w.q.List(t.Context(), queue.PoolRef{Namespace: ns, Name: "events"})
	if err != nil || len(items) != 1 || items[0].Prompt != "start 1 a, b" {
		t.Fatalf("items: %+v, %v", items, err)
	}
	code, second := post(w.h, "plain", `{"n":2}`, secret)
	if e := w.entry(second); code != http.StatusAccepted || e.Outcome != queue.OutcomeSent || e.Session != w.entry(first).Session {
		t.Errorf("sent: %d %+v", code, e)
	}

	for _, c := range []struct {
		path, body string
		outcome    queue.Outcome
		reason     bool
		want       string
	}{
		{"filtered", `{"n":2}`, queue.OutcomeFiltered, false, ""},
		{"filtered", `{}`, queue.OutcomeFiltered, true, ""},
		{"template", `{"n":"text"}`, queue.OutcomeFailed, true, "template"},
		{"command", `{}`, queue.OutcomeFailed, true, "blocked_command"},
		// Without reuse the followupPrompt is never used, so it cannot fail an event.
		{"unused", `{"n":"text"}`, queue.OutcomeStarted, false, ""},
	} {
		code, id := post(w.h, c.path, c.body, "")
		if code != http.StatusAccepted {
			t.Errorf("%s %s: %d", c.path, c.body, code)
			continue
		}
		if e := w.entry(id); e.Outcome != c.outcome || (e.Reason != "") != c.reason || c.want != "" && e.Reason != c.want ||
			string(e.Body) != c.body {
			t.Errorf("%s %s: %+v", c.path, c.body, e)
		}
	}
	if code, id := post(w.h, "forgetful", `{"n":1}`, ""); code != http.StatusAccepted || id != "" {
		t.Errorf("historyHours 0: %d %q", code, id)
	}

	// With reuse only the prompt that is used can fail an event.
	for _, c := range []struct {
		path, body string
		outcome    queue.Outcome
		reason     string
	}{
		{"startonly", `{"n":"text"}`, queue.OutcomeStarted, ""},
		{"startonly", `{"n":"text"}`, queue.OutcomeFailed, "template"},
		{"followonly", `{"n":"text"}`, queue.OutcomeFailed, "template"},
		{"followonly", `{"n":{"name":1}}`, queue.OutcomeStarted, ""},
		{"followonly", `{"n":"text"}`, queue.OutcomeSent, ""},
	} {
		code, id := post(w.h, c.path, c.body, "")
		if e := w.entry(id); code != http.StatusAccepted || e.Outcome != c.outcome || e.Reason != c.reason {
			t.Errorf("%s %s: %d %+v", c.path, c.body, code, e)
		}
	}

	var moved v1alpha1.Webhook
	key := types.NamespacedName{Namespace: ns, Name: "moved"}
	_, before := post(w.h, "moved", `{"n":1}`, "")
	if err := w.kube.Get(t.Context(), key, &moved); err != nil {
		t.Fatal(err)
	}
	moved.Spec.PoolRef = "other"
	moved.Generation++
	if err := w.kube.Update(t.Context(), &moved); err != nil {
		t.Fatal(err)
	}
	_, after := post(w.h, "moved", `{"n":2}`, "")
	if a, b := w.entry(before).Pool, w.entry(after).Pool; a != "events" || b != "other" {
		t.Errorf("changed poolRef: %q then %q", a, b)
	}
	if err := w.kube.Delete(t.Context(), &moved); err != nil {
		t.Fatal(err)
	}
	if code, _ := post(w.h, "moved", `{"n":3}`, ""); code != http.StatusNotFound {
		t.Errorf("deleted Webhook: %d", code)
	}

	logged := len(w.entries())
	large := httptest.NewRequest(http.MethodPost, "/hooks/filtered", strings.NewReader("{}"))
	large.ContentLength = maxBody + 1
	// Without a declared length the size shows only while reading.
	chunked := httptest.NewRequest(http.MethodPost, "/hooks/filtered", io.LimitReader(spaces{}, maxBody+1))
	chunked.ContentLength = -1
	for name, c := range map[string]struct {
		r    *http.Request
		want int
	}{
		"not JSON":      {httptest.NewRequest(http.MethodPost, "/hooks/filtered", strings.NewReader("n=1")), http.StatusBadRequest},
		"no login":      {httptest.NewRequest(http.MethodPost, "/hooks/plain", strings.NewReader("{}")), http.StatusUnauthorized},
		"unknown path":  {httptest.NewRequest(http.MethodPost, "/hooks/nothing", strings.NewReader("{}")), http.StatusNotFound},
		"declared size": {large, http.StatusRequestEntityTooLarge},
		"size":          {chunked, http.StatusRequestEntityTooLarge},
		"not accepted":  {httptest.NewRequest(http.MethodPost, "/hooks/lost", strings.NewReader("{}")), http.StatusServiceUnavailable},
		"bad filter":    {httptest.NewRequest(http.MethodPost, "/hooks/unparsed", strings.NewReader("{}")), http.StatusServiceUnavailable},
		"no Secret":     {httptest.NewRequest(http.MethodPost, "/hooks/keyless", strings.NewReader("{}")), http.StatusServiceUnavailable},
	} {
		if code, _ := serveOne(w.h, c.r); code != c.want {
			t.Errorf("%s: %d, want %d", name, code, c.want)
		}
	}
	if code, _ := post(w.h, "plain", "{}", "wrong"); code != http.StatusUnauthorized {
		t.Errorf("wrong login: %d", code)
	}
	if n := len(w.entries()); n != logged {
		t.Errorf("refused requests left %d entries", n-logged)
	}

	// While the bodies in work take all the memory, what is refused is still answered.
	w.h.bodyWait = 10 * time.Millisecond
	if err := w.h.bodies.Acquire(t.Context(), bodyBudget); err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		path, bearer string
		want         int
	}{
		{"nothing", "", http.StatusNotFound},
		{"lost", "", http.StatusServiceUnavailable},
		{"plain", "wrong", http.StatusUnauthorized},
		{"plain", secret, http.StatusServiceUnavailable},
	} {
		if code, _ := post(w.h, c.path, "{}", c.bearer); code != c.want {
			t.Errorf("busy, %s: %d, want %d", c.path, code, c.want)
		}
	}
	w.h.bodies.Release(bodyBudget)

	w.q.Close()
	for _, path := range []string{"filtered", "unused"} {
		if code, _ := post(w.h, path, `{"n":1}`, ""); code != http.StatusServiceUnavailable {
			t.Errorf("database down, %s: %d", path, code)
		}
	}
}

func signedHook() *v1alpha1.Webhook {
	return hook("signed", v1alpha1.WebhookSpec{Auth: &v1alpha1.WebhookAuth{
		HMAC: &v1alpha1.WebhookSecret{SecretKeyRef: v1alpha1.SecretKeyRef{Name: "login", Key: "key"}}}})
}

func sign(body string) string {
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte(body))
	return "sha256=" + hex.EncodeToString(mac.Sum(nil))
}

type unread struct{ t *testing.T }

func (u unread) Read([]byte) (int, error) {
	u.t.Error("the body of a request without a signature was read")
	return 0, io.EOF
}

func TestNoSignatureNoBody(t *testing.T) {
	w := newWorld(t, signedHook())
	for _, header := range []string{"", "sha256=nothex", "sha256=abcd"} {
		r := httptest.NewRequest(http.MethodPost, "/hooks/signed", unread{t})
		if header != "" {
			r.Header.Set("X-Hub-Signature-256", header)
		}
		if code, _ := serveOne(w.h, r); code != http.StatusUnauthorized {
			t.Errorf("%q: %d", header, code)
		}
	}
}

func TestStalledSenders(t *testing.T) {
	w := newWorld(t, signedHook())
	server := httptest.NewServer(w.h.Handler())
	t.Cleanup(server.Close)
	address := server.Listener.Addr().String()
	for range 8 {
		c, err := net.Dial("tcp", address)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = c.Close() })
		_ = c.SetDeadline(time.Now().Add(time.Minute))
		_, _ = fmt.Fprintf(c, "POST /hooks/signed HTTP/1.1\r\nHost: h\r\nContent-Length: %d\r\nExpect: 100-continue\r\n"+
			"X-Hub-Signature-256: sha256=%s\r\n\r\n", 8<<20, strings.Repeat("ab", 32))
		// The server says so when it starts to read the body, or says why it will not.
		if _, err := bufio.NewReader(c).ReadString('\n'); err != nil {
			t.Fatal(err)
		}
		if _, err := c.Write([]byte("{")); err != nil {
			t.Fatal(err)
		}
	}
	body := `{"n":1}`
	r, err := http.NewRequest(http.MethodPost, server.URL+"/hooks/signed", strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	r.Header.Set("X-Hub-Signature-256", sign(body))
	answer, err := http.DefaultClient.Do(r)
	if err != nil {
		t.Fatal(err)
	}
	_ = answer.Body.Close()
	if answer.StatusCode != http.StatusAccepted {
		t.Errorf("a signed event beside 8 stalled senders: %d", answer.StatusCode)
	}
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

func TestNoLoginNoParsingBudget(t *testing.T) {
	w := newWorld(t, signedHook())
	w.h.bodyWait = 10 * time.Millisecond
	if err := w.h.bodies.Acquire(t.Context(), bodyBudget); err != nil {
		t.Fatal(err)
	}
	r := httptest.NewRequest(http.MethodPost, "/hooks/signed", io.LimitReader(spaces{}, 20<<20))
	r.Header.Set("X-Hub-Signature-256", sign("another body"))
	if code, _ := serveOne(w.h, r); code != http.StatusUnauthorized {
		t.Errorf("a complete body with a wrong signature while the parsing budget is taken: %d", code)
	}
}

type spaces struct{}

func (spaces) Read(p []byte) (int, error) {
	for i := range p {
		p[i] = ' '
	}
	return len(p), nil
}

func TestReuseOverTwoCopies(t *testing.T) {
	w := newWorld(t, hook("one", v1alpha1.WebhookSpec{Reuse: true}))
	schema := fmt.Sprintf("hooks%d", schemas.Add(1))
	var copies [2]*Hooks
	w.q, copies[0] = w.copyOf(schema)
	_, copies[1] = w.copyOf(schema)

	var wg sync.WaitGroup
	for i := range 20 {
		wg.Go(func() {
			if code, _ := post(copies[i%2], "one", `{"n":1}`, ""); code != http.StatusAccepted {
				t.Errorf("%d", code)
			}
		})
	}
	wg.Wait()

	outcomes, sessions := map[queue.Outcome]int{}, map[string]bool{}
	for _, e := range w.entries() {
		outcomes[e.Outcome]++
		sessions[e.Session] = true
	}
	if outcomes[queue.OutcomeStarted] != 1 || outcomes[queue.OutcomeSent] != 19 || len(sessions) != 1 {
		t.Errorf("%v, sessions %v", outcomes, sessions)
	}
}

func TestWhoOwnsAPath(t *testing.T) {
	at := func(name, namespace, path string, age time.Duration) *v1alpha1.Webhook {
		w := hook(name, v1alpha1.WebhookSpec{Path: path, Filter: "false"})
		w.Namespace = namespace
		w.CreationTimestamp = metav1.NewTime(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC).Add(-age))
		return w
	}
	older := at("z-older", ns, "shared", time.Hour)
	newer := at("a-newer", ns, "shared", 0)
	// Of the same age: by namespace, then name.
	first := at("b", ns, "same", 0)
	second := at("c", ns, "same", 0)
	other := at("a", "zz", "same", 0)
	own := at("own", ns, "", 0)
	own.Spec.Path = ""
	w := newWorld(t, older, newer, first, second, other, own)

	for _, c := range []struct {
		o      *v1alpha1.Webhook
		reason string
		url    string
	}{
		{older, "Accepted", "https://hooks.example.com/hooks/shared"},
		{newer, "PathTaken", ""},
		{first, "Accepted", "https://hooks.example.com/hooks/same"},
		{second, "PathTaken", ""},
		{other, "PathTaken", ""},
		{own, "Accepted", "https://hooks.example.com/hooks/uid-own"},
	} {
		key := client.ObjectKeyFromObject(c.o)
		if _, err := w.h.Reconcile(t.Context(), ctrl.Request{NamespacedName: key}); err != nil {
			t.Fatal(err)
		}
		var got v1alpha1.Webhook
		if err := w.kube.Get(t.Context(), key, &got); err != nil {
			t.Fatal(err)
		}
		accepted := meta.FindStatusCondition(got.Status.Conditions, v1alpha1.ConditionAccepted)
		if accepted == nil || accepted.Reason != c.reason || got.Status.URL != c.url {
			t.Errorf("%s: %+v", key, got.Status)
		}
	}
	code, id := post(w.h, "shared", "{}", "")
	if code != http.StatusAccepted || w.entry(id).Trigger.Name != "z-older" {
		t.Errorf("shared: %d", code)
	}
}

func TestAChangedSecret(t *testing.T) {
	w := newWorld(t, hook("one", v1alpha1.WebhookSpec{Auth: token(), Filter: "false"}))
	now := time.Now()
	w.h.now = func() time.Time { return now }
	want := func(bearer string, code int) {
		t.Helper()
		if got, _ := post(w.h, "one", "{}", bearer); got != code {
			t.Errorf("%q: %d, want %d", bearer, got, code)
		}
	}
	want(secret, http.StatusAccepted)

	s := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "login"}, Data: map[string][]byte{"key": []byte("another-one")}}
	if err := w.kube.Update(t.Context(), s); err != nil {
		t.Fatal(err)
	}
	now = now.Add(29 * time.Second)
	want(secret, http.StatusAccepted)
	now = now.Add(2 * time.Second)
	want(secret, http.StatusUnauthorized)
	want("another-one", http.StatusAccepted)

	s.Data["key"] = []byte(" \n")
	if err := w.kube.Update(t.Context(), s); err != nil {
		t.Fatal(err)
	}
	now = now.Add(31 * time.Second)
	want("another-one", http.StatusServiceUnavailable)
}
