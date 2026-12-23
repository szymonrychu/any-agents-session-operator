package queue

import (
	"testing"

	"github.com/jackc/pgx/v5"
)

// A database of 0.2.0 holds messages of the lane that was called regular.
func TestRegularMessagesBecomeNext(t *testing.T) {
	q, schema := newQueue(t)
	s := SessionRef{"ns", "s"}
	// Back to the schema of 0.2.0.
	_, err := q.db.Exec(t.Context(), `DELETE FROM migrations WHERE name = '0004_next_lane.sql';
		ALTER TABLE messages DROP CONSTRAINT messages_lane_check;
		ALTER TABLE messages ADD CONSTRAINT messages_lane_check CHECK (lane IN ('regular', 'interrupt'));
		INSERT INTO messages (session_ns, session_name, text, lane) VALUES ('ns', 's', 'a', 'regular'), ('ns', 's', 'b', 'interrupt')`,
		pgx.QueryExecModeSimpleProtocol)
	if err != nil {
		t.Fatal(err)
	}
	upgraded := open(t, schema)
	got, err := upgraded.Messages(t.Context(), s)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 || got[0].Lane != "next" || got[1].Lane != LaneInterrupt {
		t.Fatalf("%+v", got)
	}
}
