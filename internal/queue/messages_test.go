package queue

import (
	"slices"
	"testing"
)

func TestAllMessages(t *testing.T) {
	q, _ := newQueue(t)
	ctx := t.Context()
	s := SessionRef{"ns", "s"}
	one, _, err := q.AddMessage(ctx, s, "1", "one", LaneRegular)
	check(t, err)
	_, _, err = q.AddMessage(ctx, s, "2", "two", LaneInterrupt)
	check(t, err)
	_, _, err = q.AddMessage(ctx, SessionRef{"ns", "other"}, "3", "three", LaneRegular)
	check(t, err)
	check(t, q.MarkDelivered(ctx, one.ID, "turn-1"))
	var got []string
	for _, m := range must(q.Messages(ctx, s))(t) {
		got = append(got, m.Text+" "+string(m.State)+" "+m.TurnID)
	}
	if want := []string{"one delivered turn-1", "two pending "}; !slices.Equal(got, want) {
		t.Fatalf("messages %q, want %q", got, want)
	}
}
