package queue

import (
	"errors"
	"testing"
	"time"
)

func TestARunHoldsItsOwnSlot(t *testing.T) {
	q, _ := newQueue(t)
	ctx := t.Context()
	s := SessionRef{"ns", "s"}
	must(q.EnqueueSession(ctx, s, PoolRef{}, 0))(t)
	if ok := must(q.Bind(ctx, s, 1))(t); ok {
		t.Fatal("bound a queued item")
	}
	must(q.Claim(ctx, wide))(t)
	for range 2 {
		if !must(q.Bind(ctx, s, 1))(t) {
			t.Fatal("binding does not repeat")
		}
	}
	check(t, q.ReleaseRun(ctx, s, 1))
	must(q.EnqueueResume(ctx, s, PoolRef{}, must(q.Finished(ctx, s))(t)))(t)
	must(q.Claim(ctx, wide))(t)
	check(t, q.ReleaseRun(ctx, s, 1)) // a repeated release of the last run
	open := must(q.Active(ctx))(t)
	if len(open) != 1 || open[0].State != StateClaimed || open[0].Run != 0 {
		t.Fatalf("the slot of the next run was freed: %+v", open)
	}
	if must(q.Bind(ctx, s, 2))(t); must(q.Active(ctx))(t)[0].Run != 2 {
		t.Fatal("run not recorded")
	}
	check(t, q.Cancel(ctx, s))
	if open := must(q.Active(ctx))(t); len(open) != 0 {
		t.Fatalf("still open: %+v", open)
	}
}

func TestForgetKeepsTheEventKeyUntilPurged(t *testing.T) {
	q, _ := newQueue(t)
	ctx := t.Context()
	e := Event{Pool: poolA, DedupID: "d", Prompt: "p", Labels: map[string]string{"k": "v"}}
	first, _, err := q.Enqueue(ctx, e)
	check(t, err)
	claimed := must(q.Claim(ctx, wide))(t)
	check(t, q.Release(ctx, claimed.ID, true))
	check(t, q.Forget(ctx, claimed.Session))

	again, created, err := q.Enqueue(ctx, e)
	check(t, err)
	if created || again.ID != first.ID || again.Prompt != "" || again.Session.Name != "" {
		t.Fatalf("a redelivery runs again or keeps content: %v %+v", created, again)
	}
	check(t, q.Purge(ctx, time.Hour))
	if _, err := q.Get(ctx, first.ID); err != nil {
		t.Fatalf("purged too early: %v", err)
	}
	check(t, q.Purge(ctx, 0))
	if _, err := q.Get(ctx, first.ID); !errors.Is(err, ErrNotFound) {
		t.Fatalf("not purged: %v", err)
	}
}

func TestPendingMessagesWakeAndRequeue(t *testing.T) {
	q, _ := newQueue(t)
	ctx := t.Context()
	wake := q.Wait(ctx)
	s := SessionRef{"ns", "s"}
	m, _, err := q.AddMessage(ctx, s, "1", "hi", LaneRegular)
	check(t, err)
	signal(t, wake, "message")
	if got := must(q.PendingSessions(ctx))(t); len(got) != 1 || got[0] != s {
		t.Fatalf("%v", got)
	}
	check(t, q.Reject(ctx, m.ID, "blocked_command"))
	got, _, err := q.AddMessage(ctx, s, "1", "hi", LaneRegular)
	check(t, err)
	if got.State != MessageDelivered || got.Reason != "blocked_command" {
		t.Fatalf("%+v", got)
	}
	if n := len(must(q.PendingSessions(ctx))(t)); n != 0 {
		t.Fatalf("%d pending", n)
	}
	check(t, q.Requeue(ctx, m.ID, 0))
	if n := must(q.Unread(ctx, s))(t); n != 0 {
		t.Fatal("a refused message came back")
	}
}

func TestRequeueReturnsADroppedMessage(t *testing.T) {
	q, _ := newQueue(t)
	ctx := t.Context()
	s := SessionRef{"ns", "s"}
	m, _, err := q.AddMessage(ctx, s, "1", "hi", LaneRegular)
	check(t, err)
	check(t, q.MarkDelivered(ctx, m.ID, "turn"))
	check(t, q.Requeue(ctx, m.ID, 0))
	got := must(q.Pending(ctx, s))(t)
	if len(got) != 1 || got[0].WireID() == m.WireID() {
		t.Fatalf("redelivery needs a new id: %+v", got)
	}
	check(t, q.MarkDelivered(ctx, m.ID, "turn"))
	check(t, q.Requeue(ctx, m.ID, 0)) // the same drop seen twice
	if n := must(q.Unread(ctx, s))(t); n != 0 {
		t.Fatalf("%d unread", n)
	}
}

// After a run that never started, or a removed resume, only a newer message starts another.
// The queue compares its own times, not the operator's.
func TestWhatResumesASession(t *testing.T) {
	q, _ := newQueue(t)
	ctx := t.Context()
	s := SessionRef{"ns", "s"}
	resumes := func(startFailed, want bool) {
		t.Helper()
		if got := must(q.Resumes(ctx, s, startFailed))(t); got != want {
			t.Fatalf("resumes(startFailed=%v) = %v", startFailed, got)
		}
	}
	must(q.EnqueueSession(ctx, s, PoolRef{}, 0))(t)
	resumes(false, false) // no message
	_, _, err := q.AddMessage(ctx, s, "1", "early", LaneRegular)
	check(t, err)
	claimed := must(q.Claim(ctx, wide))(t)
	check(t, q.Release(ctx, claimed.ID, true))
	resumes(true, false)
	resumes(false, true)
	_, _, err = q.AddMessage(ctx, s, "2", "late", LaneRegular)
	check(t, err)
	resumes(true, true)
	resume := must(q.EnqueueResume(ctx, s, PoolRef{}, must(q.Finished(ctx, s))(t)))(t)
	check(t, q.Remove(ctx, resume.ID))
	resumes(false, false)
	_, _, err = q.AddMessage(ctx, s, "3", "again", LaneRegular)
	check(t, err)
	resumes(false, true)
}
