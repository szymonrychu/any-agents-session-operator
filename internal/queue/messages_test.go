package queue

import (
	"slices"
	"testing"
)

func TestAllMessages(t *testing.T) {
	q, _ := newQueue(t)
	ctx := t.Context()
	s := SessionRef{"ns", "s"}
	object(t, q, s, PoolRef{})
	object(t, q, SessionRef{"ns", "other"}, PoolRef{})
	one := send(t, q, s, "1", "one").Message
	must(q.AddMessage(ctx, s, "2", "two", LaneInterrupt, Trigger{}, Log{}))(t)
	send(t, q, SessionRef{"ns", "other"}, "3", "three")
	check(t, q.MarkDelivered(ctx, one.ID, "turn-1"))
	var got []string
	for _, m := range must(q.Messages(ctx, s))(t) {
		got = append(got, m.Text+" "+string(m.State)+" "+m.TurnID)
	}
	if want := []string{"one delivered turn-1", "two pending "}; !slices.Equal(got, want) {
		t.Fatalf("messages %q, want %q", got, want)
	}
}
