package channel

import (
	"fmt"
	"maps"
	"net/url"
	"slices"
	"testing"
	"time"

	"github.com/gnana997/pgcurrent/internal/change"
)

const indexConfig = `
channels:
  orders:
    table: orders
    columns: [id, user_id, status]
  my_orders:
    table: orders
    columns: [id, status]
    filter:
      user_id: { claim: sub }
  team_orders:
    table: orders
    columns: [id]
    filter:
      user_id: { claim: sub }
      team: { claim: team }
  my_notes:
    table: notes
    columns: [owner, id, body]
    filter:
      owner: { claim: sub }
`

// indexSet is indexConfig with orders under REPLICA IDENTITY FULL, so its
// filter columns need not be in the key, and notes keyed by (owner, id).
func indexSet(t *testing.T) *Set {
	t.Helper()
	return mustWithTables(t, mustParse(t, indexConfig), map[string]Table{
		"public.orders": full(table([]string{"id"}, "id:int8", "user_id:text", "team:int4", "status:text")),
		"public.notes":  table([]string{"owner", "id"}, "owner:text", "id:int4", "body:text"),
	})
}

// subscribe adds a subscriber with claims and query to x.
func subscribe(t *testing.T, s *Set, x *Index, id uint64, claims Claims, query string) {
	t.Helper()
	q, err := url.ParseQuery(query)
	if err != nil {
		t.Fatal(err)
	}
	req, err := s.Request(claims, q)
	if err != nil {
		t.Fatalf("Request: %v", err)
	}
	x.Add(id, req)
}

// match routes tx and returns what each subscriber receives, each change
// described as "op channel pk row".
func match(t *testing.T, s *Set, x *Index, tx *change.Transaction) map[uint64][]string {
	t.Helper()
	got := make(map[uint64][]string)
	b := s.Route(tx)
	if b == nil {
		return got
	}
	x.Match(b, func(id uint64, b *Batch) {
		if _, dup := got[id]; dup {
			t.Errorf("subscriber %d sent two batches for one transaction", id)
		}
		if b.XID != tx.XID || b.LSN != tx.LSN || !b.CommitTime.Equal(tx.CommitTime) {
			t.Errorf("batch of transaction %d at %s, %v; want %d at %s, %v",
				b.XID, b.LSN, b.CommitTime, tx.XID, tx.LSN, tx.CommitTime)
		}
		for _, c := range b.Changes {
			got[id] = append(got[id], fmt.Sprintf("%s %s %v %v", c.Op, c.Channel, c.PK, c.Row))
		}
	})
	return got
}

func tx(events ...change.Event) *change.Transaction {
	for i := range events {
		events[i].Schema = "public"
	}
	return &change.Transaction{XID: 7, LSN: 0x100, CommitTime: time.Date(2026, 12, 23, 4, 5, 40, 0, time.UTC), Events: events}
}

func wantMatch(t *testing.T, got, want map[uint64][]string) {
	t.Helper()
	if !maps.EqualFunc(got, want, slices.Equal) {
		t.Errorf("got\n%v\nwant\n%v", got, want)
	}
}

const (
	alice uint64 = iota + 1
	bob
	everyone
	aliceTeam
)

// newIndex returns indexSet's index, with alice and bob on my_orders,
// everyone on orders, and aliceTeam on team_orders as alice in team 1.
func newIndex(t *testing.T) (*Set, *Index) {
	t.Helper()
	s := indexSet(t)
	x := NewIndex(s)
	subscribe(t, s, x, alice, Claims{"sub": "alice"}, "channels=my_orders")
	subscribe(t, s, x, bob, Claims{"sub": "bob"}, "channels=my_orders")
	subscribe(t, s, x, everyone, nil, "channels=orders")
	subscribe(t, s, x, aliceTeam, Claims{"sub": "alice", "team": float64(1)}, "channels=team_orders")
	return s, x
}

func TestIndexInsertAndDelete(t *testing.T) {
	t.Parallel()

	s, x := newIndex(t)
	got := match(t, s, x, tx(
		change.Event{Op: change.Insert, Table: "orders", New: map[string]any{"id": "1", "user_id": "alice", "team": int32(2), "status": "new"}},
		change.Event{Op: change.Insert, Table: "orders", New: map[string]any{"id": "2", "user_id": "carol", "team": int32(1), "status": "new"}},
		change.Event{Op: change.Delete, Table: "orders", Old: map[string]any{"id": "3", "user_id": "bob", "team": int32(1), "status": "new"}},
	))
	wantMatch(t, got, map[uint64][]string{
		alice: {"insert my_orders map[id:1] map[id:1 status:new]"},
		bob:   {"delete my_orders map[id:3] map[]"},
		everyone: {
			"insert orders map[id:1] map[id:1 status:new user_id:alice]",
			"insert orders map[id:2] map[id:2 status:new user_id:carol]",
			"delete orders map[id:3] map[]",
		},
		// team_orders needs both user_id alice and team 1: no row has both.
	})
}

func TestIndexMultipleFilterColumns(t *testing.T) {
	t.Parallel()

	s, x := newIndex(t)
	got := match(t, s, x, tx(
		change.Event{Op: change.Insert, Table: "orders", New: map[string]any{"id": "1", "user_id": "alice", "team": int32(1)}},
	))
	if want := []string{"insert team_orders map[id:1] map[id:1]"}; !slices.Equal(got[aliceTeam], want) {
		t.Errorf("aliceTeam got %v, want %v", got[aliceTeam], want)
	}
}

// TestIndexRowMovesBetweenSubscribers checks that an update changing a
// filter column is a delete for the subscriber who loses the row and an
// insert for the one who gains it.
func TestIndexRowMovesBetweenSubscribers(t *testing.T) {
	t.Parallel()

	s, x := newIndex(t)
	got := match(t, s, x, tx(change.Event{
		Op: change.Update, Table: "orders",
		Old: map[string]any{"id": "1", "user_id": "alice", "team": int32(1), "status": "new"},
		New: map[string]any{"id": "1", "user_id": "bob", "team": int32(1), "status": "new"},
	}))
	wantMatch(t, got, map[uint64][]string{
		alice:     {"delete my_orders map[id:1] map[]"},
		bob:       {"insert my_orders map[id:1] map[id:1 status:new]"},
		everyone:  {"update orders map[id:1] map[id:1 status:new user_id:bob]"},
		aliceTeam: {"delete team_orders map[id:1] map[]"},
	})
}

// TestIndexMovedRowUnchangedValues checks that a row moved to a
// subscriber carries the values PostgreSQL left out of the new row as
// unchanged, taken from the old row, while subscribers who had the row
// still get them as unchanged.
func TestIndexMovedRowUnchangedValues(t *testing.T) {
	t.Parallel()

	s, x := newIndex(t)
	b := s.Route(tx(change.Event{
		Op: change.Update, Table: "orders",
		Old:       map[string]any{"id": "1", "user_id": "alice", "team": int32(1), "status": "a long status"},
		New:       map[string]any{"id": "1", "user_id": "bob", "team": int32(1)},
		Unchanged: []string{"status"},
	}))
	got := make(map[uint64]Change)
	x.Match(b, func(id uint64, b *Batch) { got[id] = b.Changes[0] })
	if c := got[bob]; c.Op != change.Insert || c.Row["status"] != "a long status" || len(c.Unchanged) != 0 {
		t.Errorf("bob got %s %v unchanged %v, want an insert with the status", c.Op, c.Row, c.Unchanged)
	}
	if c := got[everyone]; c.Op != change.Update || c.Row["status"] != nil || !slices.Equal(c.Unchanged, []string{"status"}) {
		t.Errorf("everyone got %s %v unchanged %v, want an update with status unchanged", c.Op, c.Row, c.Unchanged)
	}
	if c := b.Changes[0]; c.Channel != "my_orders" || c.Row["status"] != nil {
		t.Errorf("routed change %s %v, want my_orders' unmodified", c.Channel, c.Row)
	}
}

func TestIndexUpdateWithinFilter(t *testing.T) {
	t.Parallel()

	s, x := newIndex(t)
	got := match(t, s, x, tx(change.Event{
		Op: change.Update, Table: "orders",
		Old: map[string]any{"id": "1", "user_id": "alice", "team": int32(2), "status": "new"},
		New: map[string]any{"id": "1", "user_id": "alice", "team": int32(2), "status": "paid"},
	}))
	if want := []string{"update my_orders map[id:1] map[id:1 status:paid]"}; !slices.Equal(got[alice], want) {
		t.Errorf("alice got %v, want %v", got[alice], want)
	}
	if _, ok := got[bob]; ok {
		t.Errorf("bob got %v, want nothing", got[bob])
	}
}

// TestIndexKeyChangeMovesRow checks a row that changes key and owner: the
// new owner gets an insert under the new key, the old owner a delete under
// the old one.
func TestIndexKeyChangeMovesRow(t *testing.T) {
	t.Parallel()

	s, x := newIndex(t)
	subscribe(t, s, x, 10, Claims{"sub": "alice"}, "channels=my_notes")
	subscribe(t, s, x, 11, Claims{"sub": "bob"}, "channels=my_notes")
	got := match(t, s, x, tx(change.Event{
		Op: change.Update, Table: "notes",
		Old: map[string]any{"owner": "alice", "id": int32(5)}, // the old key, as the default replica identity sends it
		New: map[string]any{"owner": "bob", "id": int32(5), "body": "hi"},
	}))
	wantMatch(t, got, map[uint64][]string{
		10: {"delete my_notes map[id:5 owner:alice] map[]"},
		11: {"insert my_notes map[id:5 owner:bob] map[body:hi id:5 owner:bob]"},
	})
}

// TestIndexUpdateWithoutOldRow checks an update under the default replica
// identity that left the key alone: PostgreSQL sends no old row, and the
// filter columns, part of the key, kept their values.
func TestIndexUpdateWithoutOldRow(t *testing.T) {
	t.Parallel()

	s, x := newIndex(t)
	subscribe(t, s, x, 10, Claims{"sub": "alice"}, "channels=my_notes")
	got := match(t, s, x, tx(change.Event{
		Op: change.Update, Table: "notes",
		New: map[string]any{"owner": "alice", "id": int32(5), "body": "edited"},
	}))
	wantMatch(t, got, map[uint64][]string{
		10: {"update my_notes map[id:5 owner:alice] map[body:edited id:5 owner:alice]"},
	})
}

// TestIndexFilterColumnUnchanged checks that a filter column missing from
// the new row as an unchanged value is taken from the old row.
func TestIndexFilterColumnUnchanged(t *testing.T) {
	t.Parallel()

	s, x := newIndex(t)
	got := match(t, s, x, tx(change.Event{
		Op: change.Update, Table: "orders",
		Old:       map[string]any{"id": "1", "user_id": "alice", "team": int32(1), "status": "new"},
		New:       map[string]any{"id": "1", "team": int32(1), "status": "paid"},
		Unchanged: []string{"user_id"},
	}))
	if want := []string{"update my_orders map[id:1] map[id:1 status:paid]"}; !slices.Equal(got[alice], want) {
		t.Errorf("alice got %v, want %v", got[alice], want)
	}
}

func TestIndexNullNeverMatches(t *testing.T) {
	t.Parallel()

	s, x := newIndex(t)
	// The empty string is not NULL. team_orders's filters are on team,
	// then user_id: a NULL is checked in the first column, where the index
	// looks subscribers up, and in later ones.
	subscribe(t, s, x, 20, Claims{"sub": ""}, "channels=my_orders")
	subscribe(t, s, x, 21, Claims{"sub": "", "team": float64(1)}, "channels=team_orders")
	got := match(t, s, x, tx(
		change.Event{Op: change.Insert, Table: "orders", New: map[string]any{"id": "1", "user_id": nil, "team": int32(1)}},
	))
	// Only the unfiltered channel's subscriber gets the row.
	wantMatch(t, got, map[uint64][]string{
		everyone: {"insert orders map[id:1] map[id:1 user_id:<nil>]"},
	})
}

func TestIndexTruncateResetsEveryone(t *testing.T) {
	t.Parallel()

	s, x := newIndex(t)
	got := match(t, s, x, tx(change.Event{Op: change.Truncate, Table: "orders"}))
	wantMatch(t, got, map[uint64][]string{
		alice:     {"truncate my_orders map[] map[]"},
		bob:       {"truncate my_orders map[] map[]"},
		everyone:  {"truncate orders map[] map[]"},
		aliceTeam: {"truncate team_orders map[] map[]"},
	})
}

func TestIndexKeepsOrder(t *testing.T) {
	t.Parallel()

	s, x := newIndex(t)
	var events []change.Event
	for i := range 20 {
		events = append(events, change.Event{Op: change.Insert, Table: "orders",
			New: map[string]any{"id": fmt.Sprint(i), "user_id": "alice"}})
	}
	got := match(t, s, x, tx(events...))
	for i, d := range got[alice] {
		if want := fmt.Sprintf("insert my_orders map[id:%d] map[id:%d]", i, i); d != want {
			t.Fatalf("alice change %d = %s, want %s", i, d, want)
		}
	}
}

func TestIndexRemove(t *testing.T) {
	t.Parallel()

	s, x := newIndex(t)
	x.Remove(alice)
	x.Remove(alice) // a second remove is harmless
	got := match(t, s, x, tx(change.Event{Op: change.Insert, Table: "orders", New: map[string]any{"id": "1", "user_id": "alice"}}))
	if _, ok := got[alice]; ok {
		t.Errorf("removed subscriber got %v", got[alice])
	}

	for _, id := range []uint64{bob, everyone, aliceTeam} {
		x.Remove(id)
	}
	if len(x.subs) != 0 || len(x.members) != 0 || len(x.byValue) != 0 {
		t.Errorf("index not empty after removing everyone: subs %v, members %v, byValue %v", x.subs, x.members, x.byValue)
	}
}

// TestIndexSharesNothingBetweenBatches checks that each subscriber's batch
// is its own, so the hub can hand them to different goroutines.
func TestIndexSharesNothingBetweenBatches(t *testing.T) {
	t.Parallel()

	s, x := newIndex(t)
	b := s.Route(tx(change.Event{Op: change.Insert, Table: "orders", New: map[string]any{"id": "1", "user_id": "alice"}}))
	var batches []*Batch
	x.Match(b, func(_ uint64, b *Batch) { batches = append(batches, b) })
	if len(batches) != 2 {
		t.Fatalf("got %d batches, want 2", len(batches))
	}
	batches[0].Changes[0].Channel = "changed"
	if batches[1].Changes[0].Channel == "changed" {
		t.Error("two subscribers share a batch's changes")
	}
}

// BenchmarkIndexMatch matches one change on a filtered channel with n
// subscribers, each allowed a different user. The time per match should not
// grow with n: only the row's own subscriber is looked at.
func BenchmarkIndexMatch(b *testing.B) {
	for _, n := range []int{10, 1000, 100000} {
		b.Run(fmt.Sprint(n), func(b *testing.B) {
			s := mustWithTables(b, mustParse(b, indexConfig), map[string]Table{
				"public.orders": full(table([]string{"id"}, "id:int8", "user_id:text", "team:int4", "status:text")),
				"public.notes":  table([]string{"owner", "id"}, "owner:text", "id:int4", "body:text"),
			})
			x := NewIndex(s)
			for i := range n {
				x.Add(uint64(i), Request{"my_orders": {"user_id": {fmt.Sprint("user", i): true}}})
			}
			batch := s.Route(tx(change.Event{Op: change.Update, Table: "orders",
				Old: map[string]any{"id": "1", "user_id": "user7", "status": "new"},
				New: map[string]any{"id": "1", "user_id": "user7", "status": "paid"}}))
			sent := 0
			b.ResetTimer()
			for b.Loop() {
				x.Match(batch, func(uint64, *Batch) { sent++ })
			}
			if sent == 0 {
				b.Fatal("nothing matched")
			}
		})
	}
}
