package channel

import (
	"fmt"
	"testing"

	"github.com/gnana997/pgcurrent/internal/change"
)

// TestMatchAgreesWithIndex checks that Set.Match gives each subscriber the
// same batch as Index.Match, for inserts, deletes, moves between
// subscribers, key changes and truncates.
func TestMatchAgreesWithIndex(t *testing.T) {
	t.Parallel()

	s, x := newIndex(t)
	reqs := map[uint64]Request{}
	for id, claims := range map[uint64]Claims{
		alice: {"sub": "alice"}, bob: {"sub": "bob"}, everyone: nil, aliceTeam: {"sub": "alice", "team": float64(1)},
	} {
		query := map[uint64]string{alice: "my_orders", bob: "my_orders", everyone: "orders", aliceTeam: "team_orders"}[id]
		req, err := s.Request(claims, map[string][]string{"channels": {query}})
		if err != nil {
			t.Fatal(err)
		}
		reqs[id] = req
	}
	for i, tx := range []*change.Transaction{
		tx(change.Event{Op: change.Insert, Table: "orders", New: map[string]any{"id": "1", "user_id": "alice", "team": int32(1), "status": "new"}}),
		tx(change.Event{Op: change.Delete, Table: "orders", Old: map[string]any{"id": "3", "user_id": "bob", "team": int32(1), "status": "new"}}),
		tx(change.Event{
			Op: change.Update, Table: "orders",
			Old:       map[string]any{"id": "1", "user_id": "alice", "team": int32(1), "status": "x"},
			New:       map[string]any{"id": "2", "user_id": "bob", "team": int32(1)},
			Unchanged: []string{"status"},
		}),
		tx(change.Event{Op: change.Truncate, Table: "orders"}, change.Event{Op: change.Insert, Table: "notes", New: map[string]any{"owner": "alice", "id": int32(1), "body": "b"}}),
	} {
		b := s.Route(tx)
		fromIndex := map[uint64]string{}
		x.Match(b, func(id uint64, b *Batch) { fromIndex[id] = fmt.Sprintf("%+v", *b) })
		for id, req := range reqs {
			got := ""
			if m := s.Match(b, req); m != nil {
				got = fmt.Sprintf("%+v", *m)
			}
			if got != fromIndex[id] {
				t.Errorf("transaction %d, subscriber %d: Match gives\n%s\nthe index\n%s", i, id, got, fromIndex[id])
			}
		}
	}
}

func TestFingerprint(t *testing.T) {
	t.Parallel()

	reqs := []Request{
		{},
		{"a": Allowed{}},
		{"b": Allowed{}},
		{"a": Allowed{}, "b": Allowed{}},
		{"a": Allowed{"x": {"1": true}}},
		{"a": Allowed{"x": {"2": true}}},
		{"a": Allowed{"x": {"1": true, "2": true}}},
		{"a": Allowed{"y": {"1": true}}},
		{"a": Allowed{"x": {"1": true}, "y": {"2": true}}},
		{"a": Allowed{"x": {"1": true, "y": true}}}, // values that read like a column
		{"a": Allowed{"x": {"1": true}, "y": {}}},
		{"a": Allowed{"x": {"12": true}}}, // values that run together
		{"a": Allowed{}, "b": Allowed{"x": {}}},
		{"a": Allowed{"b": {"x": true}}}, // a column that reads like a channel
		{"ab": Allowed{}},
	}
	seen := map[string]string{}
	for i, r := range reqs {
		fp := r.Fingerprint(0)
		// Nor may a request in another history share one.
		for _, epoch := range []uint64{0, 1, 1 << 63} {
			name := fmt.Sprintf("request %d in epoch %d", i, epoch)
			if other, ok := seen[r.Fingerprint(epoch)]; ok {
				t.Errorf("%s and %s share fingerprint %s", other, name, r.Fingerprint(epoch))
			}
			seen[r.Fingerprint(epoch)] = name
		}
		// Map order varies from run to run; the fingerprint must not.
		for range 20 {
			if again := r.Fingerprint(0); again != fp {
				t.Fatalf("request %d: fingerprint %s, then %s", i, fp, again)
			}
		}
	}
}
