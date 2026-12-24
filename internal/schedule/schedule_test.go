package schedule

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"os/exec"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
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

func run(m *testing.M) int {
	// timeout stops the container even if the test binary dies without cleanup.
	out, err := exec.Command("docker", "run", "-d", "--rm", "--tmpfs", "/var/lib/postgresql/data", "-p", "127.0.0.1::5432",
		"-e", "POSTGRES_HOST_AUTH_METHOD=trust", "--entrypoint", "timeout",
		"postgres:17-alpine", "600", "docker-entrypoint.sh", "postgres").Output()
	if err != nil {
		log.Printf("FAIL: the schedule tests need PostgreSQL in Docker: %v", err)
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
			return m.Run()
		}
		if time.Now().After(deadline) {
			log.Printf("FAIL: postgres not ready: %v", err)
			return 1
		}
	}
}

var (
	pool = queue.PoolRef{Namespace: "ns", Name: "dreams"}
	// The Schedules of the tests are made at noon and run every minute.
	noon = time.Date(2026, 12, 24, 12, 0, 0, 0, time.UTC)
)

type world struct {
	t     *testing.T
	q     *queue.Postgres
	k8s   client.Client
	mu    sync.Mutex
	clock time.Time
}

func newWorld(t *testing.T, change func(*v1alpha1.ScheduleSpec)) *world {
	t.Helper()
	t.Parallel()
	q, err := queue.Open(t.Context(), queue.Config{DSN: dsn, Schema: fmt.Sprintf("s%d", schemas.Add(1))})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(q.Close)
	scheme := runtime.NewScheme()
	if err := v1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	s := &v1alpha1.Schedule{
		ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "nightly", UID: "uid-nightly"},
		Spec: v1alpha1.ScheduleSpec{PoolRef: "dreams", Schedule: "* * * * *", TimeZone: "Etc/UTC",
			StartPrompt: "start", FollowupPrompt: "again"},
	}
	if change != nil {
		change(&s.Spec)
	}
	w := &world{t: t, q: q, clock: noon.Add(time.Second)}
	w.k8s = fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(s).WithObjects(s).Build()
	w.makePool(1)
	return w
}

func (w *world) makePool(max int32) {
	w.t.Helper()
	if err := w.k8s.Create(w.t.Context(), &v1alpha1.SessionPool{
		ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "dreams"},
		Spec:       v1alpha1.SessionPoolSpec{AgentRef: "dream", MaxSessions: max},
	}); err != nil {
		w.t.Fatal(err)
	}
}

func (w *world) reconciler() *reconciler {
	return &reconciler{client: w.k8s, reader: w.k8s, queue: w.q, now: func() time.Time {
		w.mu.Lock()
		defer w.mu.Unlock()
		return w.clock
	}}
}

func (w *world) at(t time.Time) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.clock = t
}

var name = types.NamespacedName{Namespace: "ns", Name: "nightly"}

// reconcile moves the clock and runs what is due.
func (w *world) reconcile(t time.Time) v1alpha1.Schedule {
	w.t.Helper()
	w.at(t)
	if _, err := w.reconciler().Reconcile(w.t.Context(), ctrl.Request{NamespacedName: name}); err != nil {
		w.t.Fatal(err)
	}
	return w.schedule()
}

func (w *world) schedule() v1alpha1.Schedule {
	w.t.Helper()
	var s v1alpha1.Schedule
	if err := w.k8s.Get(w.t.Context(), name, &s); err != nil {
		w.t.Fatal(err)
	}
	return s
}

func (w *world) edit(change func(*v1alpha1.ScheduleSpec)) {
	w.t.Helper()
	s := w.schedule()
	change(&s.Spec)
	if err := w.k8s.Update(w.t.Context(), &s); err != nil {
		w.t.Fatal(err)
	}
}

// entries are the log, the oldest first, as "hh:mm outcome reason".
func (w *world) entries() (out []string, all []queue.TriggerEntry) {
	w.t.Helper()
	all, err := w.q.ListTriggers(w.t.Context(), queue.TriggerFilter{Kind: "schedule", Name: "nightly", Limit: 100})
	if err != nil {
		w.t.Fatal(err)
	}
	slices.Reverse(all)
	for _, e := range all {
		out = append(out, strings.TrimSpace(fmt.Sprintf("%s %s %s", e.Trigger.At.UTC().Format("15:04"), e.Outcome, e.Reason)))
	}
	return out, all
}

func (w *world) want(entries ...string) {
	w.t.Helper()
	if got, _ := w.entries(); !slices.Equal(got, entries) {
		w.t.Fatalf("log: %q, want %q", got, entries)
	}
}

func (w *world) queued() []queue.Item {
	w.t.Helper()
	items, err := w.q.List(w.t.Context(), pool)
	if err != nil {
		w.t.Fatal(err)
	}
	return items
}

func (w *world) texts(session string) (out []string) {
	w.t.Helper()
	messages, err := w.q.Messages(w.t.Context(), queue.SessionRef{Namespace: "ns", Name: session})
	if err != nil {
		w.t.Fatal(err)
	}
	for _, m := range messages {
		out = append(out, m.Text)
	}
	return out
}

// claim takes the slot of the pool for the first waiting item and returns its session.
func (w *world) claim() queue.SessionRef {
	w.t.Helper()
	item, err := w.q.Claim(w.t.Context(), queue.Limits{Pools: map[queue.PoolRef]int{pool: 1}})
	if err != nil || item == nil {
		w.t.Fatalf("claim: %v %v", item, err)
	}
	return item.Session
}

func minute(n int) time.Time { return noon.Add(time.Duration(n) * time.Minute) }

func TestMissedRuns(t *testing.T) {
	t.Run("60 s late is on time", func(t *testing.T) {
		w := newWorld(t, nil)
		w.reconcile(noon.Add(time.Second))
		s := w.reconcile(minute(2))
		w.want("12:01 started", "12:02 missed no_slot")
		if !s.Status.LastScheduleTime.Time.Equal(minute(2)) || !s.Status.NextScheduleTime.Time.Equal(minute(3)) {
			t.Fatalf("status: %v %v", s.Status.LastScheduleTime, s.Status.NextScheduleTime)
		}
	})
	t.Run("operator_down, dropped", func(t *testing.T) {
		w := newWorld(t, nil)
		w.reconcile(noon.Add(time.Second))
		w.reconcile(minute(3).Add(time.Second))
		// 12:02 is 61 s late, 12:03 is on time.
		w.want("12:01 missed operator_down", "12:02 missed operator_down", "12:03 started")
	})
	t.Run("operator_down, made up", func(t *testing.T) {
		w := newWorld(t, func(s *v1alpha1.ScheduleSpec) { s.QueueMissed = true })
		w.reconcile(noon.Add(time.Second))
		w.reconcile(minute(3).Add(30 * time.Second))
		w.want("12:01 started", "12:02 started", "12:03 started")
		if got := len(w.queued()); got != 3 {
			t.Fatalf("sessions: %d", got)
		}
	})
	t.Run("made up to one session", func(t *testing.T) {
		w := newWorld(t, func(s *v1alpha1.ScheduleSpec) { s.QueueMissed, s.Reuse = true, true })
		w.reconcile(noon.Add(time.Second))
		w.reconcile(minute(2).Add(30 * time.Second))
		w.edit(func(s *v1alpha1.ScheduleSpec) { s.FollowupPrompt = "later" })
		w.reconcile(minute(4).Add(30 * time.Second))
		w.want("12:01 started", "12:02 sent", "12:03 sent", "12:04 sent")
		items := w.queued()
		if len(items) != 1 || items[0].Prompt != "start" {
			t.Fatalf("queue: %+v", items)
		}
		_, all := w.entries()
		if got := w.texts(all[0].Session); !slices.Equal(got, []string{"again", "later", "later"}) {
			t.Fatalf("messages: %q", got)
		}
	})
	for _, queueMissed := range []bool{false, true} {
		t.Run(fmt.Sprintf("no slot, queueMissed %v", queueMissed), func(t *testing.T) {
			w := newWorld(t, func(s *v1alpha1.ScheduleSpec) { s.QueueMissed = queueMissed })
			w.reconcile(noon.Add(time.Second))
			w.reconcile(minute(1))
			w.claim()
			w.reconcile(minute(2))
			if queueMissed {
				w.want("12:01 started", "12:02 started")
			} else {
				w.want("12:01 started", "12:02 missed no_slot")
			}
		})
	}
}

func TestEachRunOnce(t *testing.T) {
	t.Run("two at once", func(t *testing.T) {
		w := newWorld(t, nil)
		w.reconcile(noon.Add(time.Second))
		w.at(minute(1))
		var (
			wg   sync.WaitGroup
			errs [2]error
		)
		for i := range errs {
			wg.Go(func() {
				_, errs[i] = w.reconciler().Reconcile(t.Context(), ctrl.Request{NamespacedName: name})
			})
		}
		wg.Wait()
		// One may lose the write of the status.
		if errs[0] != nil && errs[1] != nil {
			t.Fatal(errors.Join(errs[:]...))
		}
		w.want("12:01 started")
		if got := len(w.queued()); got != 1 {
			t.Fatalf("sessions: %d", got)
		}
	})
	t.Run("stopped before the status was saved", func(t *testing.T) {
		w := newWorld(t, nil)
		before := w.reconcile(noon.Add(time.Second))
		saved := w.reconcile(minute(1))
		// The slot is free again.
		first := w.queued()[0]
		w.claim()
		if err := w.q.Release(t.Context(), first.ID, true); err != nil {
			t.Fatal(err)
		}
		saved.Status = before.Status
		if err := w.k8s.Status().Update(t.Context(), &saved); err != nil {
			t.Fatal(err)
		}
		w.reconcile(minute(3).Add(time.Second))
		w.want("12:01 started", "12:02 missed operator_down", "12:03 started")
		if got := len(w.queued()); got != 1 {
			t.Fatalf("waiting: %d", got)
		}
	})
}

func TestReuse(t *testing.T) {
	w := newWorld(t, func(s *v1alpha1.ScheduleSpec) { s.Reuse = true })
	w.reconcile(noon.Add(time.Second))
	w.reconcile(minute(1))
	w.reconcile(minute(2)) // waits for a slot
	first := w.claim()
	w.reconcile(minute(3)) // living, the pool is full
	if got := w.texts(first.Name); !slices.Equal(got, []string{"again", "again"}) {
		t.Fatalf("messages: %q", got)
	}
	items := w.queued()
	if err := w.q.End(t.Context(), first, "", "idle"); err != nil {
		t.Fatal(err)
	}
	if err := w.q.Release(t.Context(), items[0].ID, true); err != nil {
		t.Fatal(err)
	}
	w.reconcile(minute(4))
	w.want("12:01 started", "12:02 sent", "12:03 sent", "12:04 started")
	if items := w.queued(); len(items) != 1 || items[0].Prompt != "start" {
		t.Fatalf("queue: %+v", items)
	}
}

func TestOnlyTheUsedPromptFails(t *testing.T) {
	t.Run("followupPrompt", func(t *testing.T) {
		w := newWorld(t, func(s *v1alpha1.ScheduleSpec) { s.Reuse, s.FollowupPrompt = true, "/exit" })
		w.reconcile(noon.Add(time.Second))
		w.reconcile(minute(1))
		w.reconcile(minute(2))
		w.want("12:01 started", "12:02 failed blocked_command")
	})
	t.Run("startPrompt", func(t *testing.T) {
		w := newWorld(t, func(s *v1alpha1.ScheduleSpec) { s.Reuse, s.StartPrompt = true, "/exit" })
		w.reconcile(noon.Add(time.Second))
		w.reconcile(minute(1))
		w.want("12:01 failed blocked_command")
		w.edit(func(s *v1alpha1.ScheduleSpec) { s.StartPrompt = "start" })
		w.reconcile(minute(2))
		w.edit(func(s *v1alpha1.ScheduleSpec) { s.StartPrompt = "/exit" })
		w.reconcile(minute(3))
		w.want("12:01 failed blocked_command", "12:02 started", "12:03 sent")
	})
}

func TestAChangedSchedule(t *testing.T) {
	t.Run("a new prompt loses no missed run", func(t *testing.T) {
		w := newWorld(t, func(s *v1alpha1.ScheduleSpec) { s.QueueMissed = true })
		w.reconcile(noon.Add(time.Second))
		w.edit(func(s *v1alpha1.ScheduleSpec) { s.StartPrompt = "new" })
		w.reconcile(minute(2))
		w.want("12:01 started", "12:02 started")
		if got := w.queued()[0].Prompt; got != "new" {
			t.Fatalf("prompt: %q", got)
		}
	})
	t.Run("a new time makes up for none", func(t *testing.T) {
		w := newWorld(t, func(s *v1alpha1.ScheduleSpec) { s.QueueMissed = true })
		w.reconcile(noon.Add(time.Second))
		w.edit(func(s *v1alpha1.ScheduleSpec) { s.Schedule = "*/5 * * * *" })
		s := w.reconcile(minute(7))
		w.want()
		if !s.Status.NextScheduleTime.Time.Equal(minute(10)) {
			t.Fatalf("next: %v", s.Status.NextScheduleTime)
		}
	})
	t.Run("a pool missing for a while", func(t *testing.T) {
		w := newWorld(t, func(s *v1alpha1.ScheduleSpec) { s.QueueMissed = true })
		w.reconcile(noon.Add(time.Second))
		p := &v1alpha1.SessionPool{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "dreams"}}
		if err := w.k8s.Delete(t.Context(), p); err != nil {
			t.Fatal(err)
		}
		s := w.reconcile(minute(2))
		if s.Status.NextScheduleTime != nil || s.Status.Conditions[0].Status != metav1.ConditionFalse {
			t.Fatalf("status: %+v", s.Status)
		}
		w.makePool(1)
		s = w.reconcile(minute(5).Add(time.Second))
		w.want()
		if s.Status.Conditions[0].Status != metav1.ConditionTrue || !s.Status.NextScheduleTime.Time.Equal(minute(6)) {
			t.Fatalf("status: %+v", s.Status)
		}
	})
	for _, bad := range []v1alpha1.ScheduleSpec{
		{Schedule: "TZ=UTC 0 3 * * *"}, {Schedule: "0 0 30 2 *"}, {Schedule: "0 3 * *"}, {Schedule: "0 3 * * *", TimeZone: "Mars/Olympus"},
	} {
		t.Run("refused "+bad.Schedule+bad.TimeZone, func(t *testing.T) {
			w := newWorld(t, func(s *v1alpha1.ScheduleSpec) { s.Schedule, s.TimeZone = bad.Schedule, bad.TimeZone })
			s := w.reconcile(noon)
			if s.Status.NextScheduleTime != nil || len(s.Status.Conditions) != 1 || s.Status.Conditions[0].Status != metav1.ConditionFalse {
				t.Fatalf("status: %+v", s.Status)
			}
		})
	}
}

func TestTheClocksChange(t *testing.T) {
	for _, c := range []struct {
		name     string
		from, to time.Time
		want     []string
	}{
		{"forward", time.Date(2027, 3, 27, 12, 0, 0, 0, time.UTC), time.Date(2027, 3, 29, 12, 0, 0, 0, time.UTC),
			[]string{"2027-03-29T00:30:00Z"}},
		{"back", time.Date(2027, 10, 30, 12, 0, 0, 0, time.UTC), time.Date(2027, 10, 31, 12, 0, 0, 0, time.UTC),
			[]string{"2027-10-31T00:30:00Z", "2027-10-31T01:30:00Z"}},
	} {
		t.Run(c.name, func(t *testing.T) {
			w := newWorld(t, func(s *v1alpha1.ScheduleSpec) { s.Schedule, s.TimeZone = "30 2 * * *", "Europe/Warsaw" })
			w.reconcile(c.from)
			w.reconcile(c.to)
			var got []string
			_, all := w.entries()
			for _, e := range all {
				got = append(got, e.Trigger.At.UTC().Format(time.RFC3339))
			}
			if !slices.Equal(got, c.want) {
				t.Fatalf("runs: %q, want %q", got, c.want)
			}
		})
	}
}
