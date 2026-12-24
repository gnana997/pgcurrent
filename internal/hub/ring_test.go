package hub

import (
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/gnana997/pgcurrent/internal/change"
)

// mark returns a progress mark at pos.
func mark(pos int) *change.Transaction {
	return &change.Transaction{LSN: change.LSN(pos)}
}

// positions returns the positions of txs.
func positions(txs []*change.Transaction) []uint64 {
	var out []uint64
	for _, tx := range txs {
		out = append(out, tx.Position())
	}
	return out
}

// feed has h receive txs, as Run does, and returns once it has: unlike a
// send to Run, which returns once Run has taken a value.
func feed(h *Hub[*change.Transaction, struct{}], txs ...*change.Transaction) {
	h.mu.Lock()
	defer h.mu.Unlock()
	for _, tx := range txs {
		h.receive(tx)
	}
}

// newRetainingHub returns a broadcasting hub that keeps retain values, for
// at most retainFor, on a clock the test sets.
func newRetainingHub(retain int, retainFor time.Duration) (*Hub[*change.Transaction, struct{}], *time.Time) {
	h := New(newBroadcast[*change.Transaction](), Config{Buffer: 64, Retain: retain, RetainFor: retainFor})
	now := time.Date(2026, 12, 24, 10, 0, 0, 0, time.UTC)
	h.now = func() time.Time { return now }
	return h, &now
}

// TestPosition checks that a subscriber is given the hub's position only
// once it has taken every value sent to it.
func TestPosition(t *testing.T) {
	t.Parallel()

	h, _ := newRetainingHub(3, 0)
	s := h.Subscribe(struct{}{})
	position := func(want uint64, wantOK bool, when string) {
		t.Helper()
		if pos, ok := h.Position(s); pos != want || ok != wantOK {
			t.Errorf("%s: Position = %d, %t; want %d, %t", when, pos, ok, want, wantOK)
		}
	}
	position(0, false, "before any value")
	feed(h, mark(10))
	position(10, true, "after a mark")
	feed(h, txn(11), mark(20))
	position(0, false, "with a value waiting")
	<-s.C()
	position(20, true, "once it is taken")

	// A dropped subscriber may have taken every value it was sent, but
	// not those it was dropped for.
	for range 64 {
		feed(h, txn(21))
	}
	for range 64 {
		<-s.C()
	}
	position(21, true, "with a full channel taken")
	for range 65 { // one more than the channel holds
		feed(h, txn(22))
	}
	for range s.C() {
	}
	position(0, false, "once dropped")
}

// TestPositionAfterStop checks that once the hub stops, the subscribers it
// closed still learn its last position, once they have taken every value:
// each can tell its client where it got to.
func TestPositionAfterStop(t *testing.T) {
	t.Parallel()

	h, _ := newRetainingHub(3, 0)
	taken, waiting, gone := h.Subscribe(struct{}{}), h.Subscribe(struct{}{}), h.Subscribe(struct{}{})
	feed(h, txn(11))
	<-taken.C()
	<-gone.C()
	h.Unsubscribe(gone)
	feed(h, mark(20))
	stopped := make(chan *change.Transaction)
	close(stopped)
	h.Run(stopped)

	for _, tc := range []struct {
		name   string
		s      *Subscription[*change.Transaction]
		want   uint64
		wantOK bool
	}{
		{"taken every value", taken, 20, true},
		{"with a value waiting", waiting, 0, false},
		{"unsubscribed before", gone, 0, false},
	} {
		if pos, ok := h.Position(tc.s); pos != tc.want || ok != tc.wantOK {
			t.Errorf("%s: Position = %d, %t; want %d, %t", tc.name, pos, ok, tc.want, tc.wantOK)
		}
	}
	<-waiting.C()
	if pos, ok := h.Position(waiting); pos != 20 || !ok {
		t.Errorf("once the value is taken: Position = %d, %t; want 20, true", pos, ok)
	}
}

func TestReady(t *testing.T) {
	t.Parallel()

	ready := func(h *Hub[*change.Transaction, struct{}]) bool {
		select {
		case <-h.Ready():
			return true
		default:
			return false
		}
	}
	h, _ := newRetainingHub(3, 0)
	if ready(h) {
		t.Error("ready before any value")
	}
	feed(h, mark(10))
	if !ready(h) {
		t.Error("not ready after the first value")
	}
	feed(h, mark(20)) // the channel is closed once only

	// A hub that stops before any value is ready too: nothing will come.
	h, _ = newRetainingHub(3, 0)
	stopped := make(chan *change.Transaction)
	close(stopped)
	h.Run(stopped)
	if !ready(h) {
		t.Error("not ready once stopped")
	}
}

func TestSubscribeAfter(t *testing.T) {
	t.Parallel()

	h, _ := newRetainingHub(3, 0)
	if _, missed, covered := h.SubscribeAfter(struct{}{}, 0, 0); covered || missed != nil {
		t.Errorf("before any value: %v, covered %t; want nothing, not covered", missed, covered)
	}

	feed(h, mark(10)) // where the stream starts
	for pos := 11; pos <= 15; pos++ {
		feed(h, txn(pos)) // 11 and 12 are dropped: the ring holds 3
	}
	feed(h, mark(20)) // nothing after 15 up to 20

	for _, tc := range []struct {
		after   uint64
		want    []uint64
		covered bool
	}{
		{after: 0, want: []uint64{13, 14, 15}},
		{after: 11, want: []uint64{13, 14, 15}}, // 12 was dropped
		{after: 12, want: []uint64{13, 14, 15}, covered: true},
		{after: 14, want: []uint64{15}, covered: true},
		{after: 15, covered: true},
		{after: 18, covered: true}, // after the last value, within the mark
		{after: 20, covered: true},
		{after: 21}, // beyond the stream
	} {
		s, missed, covered := h.SubscribeAfter(struct{}{}, 0, tc.after)
		if got := positions(missed); !slices.Equal(got, tc.want) || covered != tc.covered {
			t.Errorf("after %d: %v, covered %t; want %v, covered %t", tc.after, got, covered, tc.want, tc.covered)
		}
		h.Unsubscribe(s)
	}
	in, done := start(h)
	stop(t, in, done)

	if s, missed, covered := h.SubscribeAfter(struct{}{}, 0, 15); covered || missed != nil {
		t.Errorf("after the hub stopped: %v, covered %t; want nothing, not covered", missed, covered)
	} else {
		wantClosed(t, "late subscriber", s.C())
	}
}

// TestSubscribeAfterStart checks that a hub whose first value is a
// transaction covers only positions from it on: it never saw earlier ones.
func TestSubscribeAfterStart(t *testing.T) {
	t.Parallel()

	h, _ := newRetainingHub(10, 0)
	feed(h, txn(7))
	for after, want := range map[uint64]bool{6: false, 7: true} {
		if _, _, covered := h.SubscribeAfter(struct{}{}, 0, after); covered != want {
			t.Errorf("after %d: covered %t, want %t", after, covered, want)
		}
	}
}

func TestProgressMarks(t *testing.T) {
	t.Parallel()

	h, _ := newRetainingHub(10, 0)
	s := h.Subscribe(struct{}{})
	in, done := start(h)
	send(t, in, mark(1))
	tx := txn(2)
	send(t, in, tx)
	send(t, in, mark(3))
	stop(t, in, done)

	wantTx(t, "subscriber", s.C(), tx) // marks are not delivered
	wantClosed(t, "subscriber", s.C())
	if got := positions(h.ring.after(0)); !slices.Equal(got, []uint64{2}) {
		t.Errorf("kept %v, want only the transaction", got)
	}
}

func TestRetainNothing(t *testing.T) {
	t.Parallel()

	h, _ := newRetainingHub(0, 0)
	feed(h, txn(5), txn(6), mark(9))
	for after, want := range map[uint64]bool{5: false, 6: true, 9: true} {
		if _, missed, covered := h.SubscribeAfter(struct{}{}, 0, after); covered != want || missed != nil {
			t.Errorf("after %d: %v, covered %t; want nothing, covered %t", after, missed, covered, want)
		}
	}
}

func TestRetainFor(t *testing.T) {
	t.Parallel()

	h, now := newRetainingHub(10, time.Minute)
	later := func(pos int, d time.Duration) {
		*now = now.Add(d)
		feed(h, txn(pos))
	}
	later(1, 0)
	later(2, 30*time.Second)
	later(3, 40*time.Second) // 1 is now 70s old
	later(4, 10*time.Minute) // all others are old, but the newest is kept

	_, missed, covered := h.SubscribeAfter(struct{}{}, 0, 3)
	if got := positions(missed); !slices.Equal(got, []uint64{4}) || !covered {
		t.Errorf("after 3: %v, covered %t; want [4], covered", got, covered)
	}
	if _, _, covered := h.SubscribeAfter(struct{}{}, 0, 2); covered {
		t.Error("after 2: covered, want not: 3 was dropped")
	}
}

// TestSubscribeAfterWhileRunning checks that what SubscribeAfter returns
// and what then arrives follow on without a gap or an overlap, however
// the subscription falls between values. Run with -race.
func TestSubscribeAfterWhileRunning(t *testing.T) {
	t.Parallel()

	const n = 2000
	h := New(newBroadcast[*change.Transaction](), Config{Buffer: n, Retain: n})
	in, done := start(h)

	var wg sync.WaitGroup
	for range 20 {
		wg.Go(func() {
			s, missed, _ := h.SubscribeAfter(struct{}{}, 0, 0)
			got := positions(missed)
			for tx := range s.C() {
				got = append(got, tx.Position())
			}
			for i, pos := range got {
				if pos != uint64(i+1) {
					t.Errorf("received %d at %d: want 1 to %d in order, once each", pos, i, n)
					return
				}
			}
			if len(got) != n {
				t.Errorf("received %d values, want %d", len(got), n)
			}
		})
	}
	for pos := 1; pos <= n; pos++ {
		send(t, in, txn(pos))
	}
	stop(t, in, done)
	wg.Wait()
}

// BenchmarkSubscribeAfter measures how long SubscribeAfter holds the hub's
// lock, during which Run waits: for a new client, which takes every value
// kept, and for one resuming near the latest.
func BenchmarkSubscribeAfter(b *testing.B) {
	const kept = 10000
	h, _ := newRetainingHub(kept, 0)
	for pos := 1; pos <= kept; pos++ {
		feed(h, txn(pos))
	}
	for _, bc := range []struct {
		name  string
		after uint64
	}{{"new", 0}, {"resume", kept - 10}} {
		b.Run(bc.name, func(b *testing.B) {
			for b.Loop() {
				s, _, _ := h.SubscribeAfter(struct{}{}, 0, bc.after)
				h.Unsubscribe(s)
			}
		})
	}
}

// BenchmarkReceive measures what keeping values adds to each delivery.
func BenchmarkReceive(b *testing.B) {
	for _, retain := range []int{0, 10000} {
		b.Run(fmt.Sprintf("retain=%d", retain), func(b *testing.B) {
			h, _ := newRetainingHub(retain, 5*time.Minute)
			h.Subscribe(struct{}{}) // never read: dropped at once, so sends are free
			tx := txn(1)
			b.ResetTimer()
			for i := 0; b.Loop(); i++ {
				tx.LSN = change.LSN(i + 1)
				feed(h, tx)
			}
		})
	}
}
