package hub

import (
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/gnana997/pgcurrent/internal/change"
)

// The tests carry transactions, the values the hub was first built for; the
// hub itself works with any type.

// broadcast is an Index that sends every value to every subscriber, and
// records the IDs it was told to remove.
type broadcast[T any] struct {
	ids     map[uint64]bool
	removed []uint64
}

func newBroadcast[T any]() *broadcast[T] {
	return &broadcast[T]{ids: make(map[uint64]bool)}
}

func (b *broadcast[T]) Add(id uint64, _ struct{}) { b.ids[id] = true }
func (b *broadcast[T]) Remove(id uint64) {
	delete(b.ids, id)
	b.removed = append(b.removed, id)
}
func (b *broadcast[T]) Match(v T, send func(uint64, T)) {
	for id := range b.ids {
		send(id, v)
	}
}

// txn returns a transaction with ID xid and one change, at position xid.
func txn(xid int) *change.Transaction {
	return &change.Transaction{XID: uint32(xid), LSN: change.LSN(xid), Events: []change.Event{{Op: change.Insert}}}
}

// newHub returns a hub of transactions that broadcasts them.
func newHub(buffer int) *Hub[*change.Transaction, struct{}] {
	return New(newBroadcast[*change.Transaction](), Config{Buffer: buffer})
}

// recv receives from c, failing the test instead of hanging if nothing
// arrives and c is not closed within a second.
func recv(t *testing.T, c <-chan *change.Transaction) (*change.Transaction, bool) {
	t.Helper()
	select {
	case tx, ok := <-c:
		return tx, ok
	case <-time.After(time.Second):
		t.Fatal("nothing received and channel not closed after 1s")
		return nil, false
	}
}

// send sends tx to the hub, failing the test instead of hanging if the hub
// does not take it within a second (as when it is stuck on a subscriber).
func send(t *testing.T, in chan<- *change.Transaction, tx *change.Transaction) {
	t.Helper()
	select {
	case in <- tx:
	case <-time.After(time.Second):
		t.Fatalf("hub did not take transaction %d within 1s", tx.XID)
	}
}

// stop closes in and waits for Run to return, failing the test if it has
// not returned within a second.
func stop(t *testing.T, in chan<- *change.Transaction, done <-chan struct{}) {
	t.Helper()
	close(in)
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("Run did not return within 1s of its input closing")
	}
}

// wantTx checks that the next value on c is tx itself (the same pointer).
func wantTx(t *testing.T, name string, c <-chan *change.Transaction, tx *change.Transaction) {
	t.Helper()
	got, ok := recv(t, c)
	if !ok {
		t.Fatalf("%s: channel closed, want transaction %d", name, tx.XID)
	}
	if got != tx {
		t.Fatalf("%s: received %+v, want transaction %d (the same pointer)", name, got, tx.XID)
	}
}

// wantClosed checks that c is closed, with nothing left in it.
func wantClosed(t *testing.T, name string, c <-chan *change.Transaction) {
	t.Helper()
	if got, ok := recv(t, c); ok {
		t.Fatalf("%s: received transaction %d, want the channel closed", name, got.XID)
	}
}

// start runs h until the returned input channel is closed. The returned
// channel is closed when Run has returned.
func start[W any](h *Hub[*change.Transaction, W]) (chan<- *change.Transaction, <-chan struct{}) {
	in := make(chan *change.Transaction)
	done := make(chan struct{})
	go func() {
		h.Run(in)
		close(done)
	}()
	return in, done
}

func TestSubscribersReceiveTheSameTransactionsInOrder(t *testing.T) {
	t.Parallel()

	h := newHub(4)
	a, b := h.Subscribe(struct{}{}), h.Subscribe(struct{}{})
	tx1, tx2 := txn(1), txn(2)

	in, done := start(h)
	send(t, in, tx1)
	send(t, in, tx2)
	stop(t, in, done)

	for name, s := range map[string]*Subscription[*change.Transaction]{"a": a, "b": b} {
		wantTx(t, name, s.C(), tx1)
		wantTx(t, name, s.C(), tx2)
		wantClosed(t, name, s.C()) // the hub stopped
	}
}

func TestSlowSubscriberIsDroppedWithoutAffectingOthers(t *testing.T) {
	t.Parallel()

	h := newHub(1)
	slow, fast := h.Subscribe(struct{}{}), h.Subscribe(struct{}{})
	tx1, tx2 := txn(1), txn(2)
	in, done := start(h)

	send(t, in, tx1)
	wantTx(t, "fast", fast.C(), tx1)

	// slow has not read tx1, so its one-slot buffer is full: tx2 drops it.
	send(t, in, tx2)
	wantTx(t, "fast", fast.C(), tx2)
	wantTx(t, "slow", slow.C(), tx1) // what was buffered is still delivered
	wantClosed(t, "slow", slow.C())
	if !slow.Dropped() {
		t.Error("slow subscriber not reported dropped")
	}

	// The drop is final: later transactions still reach the others only.
	tx3 := txn(3)
	send(t, in, tx3)
	wantTx(t, "fast", fast.C(), tx3)

	stop(t, in, done)
}

func TestUnsubscribe(t *testing.T) {
	t.Parallel()

	t.Run("closes the channel and stops deliveries", func(t *testing.T) {
		t.Parallel()

		h := newHub(4)
		gone, stays := h.Subscribe(struct{}{}), h.Subscribe(struct{}{})
		in, done := start(h)

		h.Unsubscribe(gone)
		wantClosed(t, "unsubscribed", gone.C())
		if gone.Dropped() {
			t.Error("unsubscribed subscriber reported dropped")
		}

		tx := txn(1)
		send(t, in, tx)
		wantTx(t, "other", stays.C(), tx)

		stop(t, in, done)
	})

	// A channel closed twice panics. These are the ways a subscription can
	// be ended more than once; none may panic.
	t.Run("twice", func(t *testing.T) {
		t.Parallel()

		h := newHub(4)
		s := h.Subscribe(struct{}{})
		h.Unsubscribe(s)
		h.Unsubscribe(s)
	})

	t.Run("after being dropped", func(t *testing.T) {
		t.Parallel()

		h := newHub(1)
		s := h.Subscribe(struct{}{})
		in, done := start(h)
		send(t, in, txn(1))
		send(t, in, txn(2)) // buffer full: s is dropped
		stop(t, in, done)

		h.Unsubscribe(s)
	})

	t.Run("after the hub stopped", func(t *testing.T) {
		t.Parallel()

		h := newHub(4)
		s := h.Subscribe(struct{}{})
		in, done := start(h)
		stop(t, in, done)
		if s.Dropped() {
			t.Error("subscriber of a stopped hub reported dropped")
		}

		h.Unsubscribe(s)
	})
}

func TestLen(t *testing.T) {
	t.Parallel()

	h := newHub(4)
	a := h.Subscribe(struct{}{})
	h.Subscribe(struct{}{})
	if got := h.Len(); got != 2 {
		t.Errorf("Len = %d after two subscribers, want 2", got)
	}
	h.Unsubscribe(a)
	if got := h.Len(); got != 1 {
		t.Errorf("Len = %d after one unsubscribed, want 1", got)
	}
	in, done := start(h)
	stop(t, in, done)
	if got := h.Len(); got != 0 {
		t.Errorf("Len = %d after the hub stopped, want 0", got)
	}
}

func TestStoppedHub(t *testing.T) {
	t.Parallel()

	h := newHub(4)
	s := h.Subscribe(struct{}{})
	in, done := start(h)
	stop(t, in, done)

	wantClosed(t, "existing subscriber", s.C())
	// A subscriber arriving after the hub stopped must not wait forever.
	wantClosed(t, "late subscriber", h.Subscribe(struct{}{}).C())
}

// TestConcurrentUse has subscribers come and go while transactions are
// broadcast. Run with -race: the race detector fails it if the hub's state
// is ever accessed without the lock.
func TestConcurrentUse(t *testing.T) {
	t.Parallel()

	h := newHub(8)
	in, done := start(h)

	var wg sync.WaitGroup
	for range 50 {
		wg.Go(func() {
			s := h.Subscribe(struct{}{})
			defer h.Unsubscribe(s)
			for range 10 {
				if _, ok := <-s.C(); !ok {
					return // dropped or the hub stopped
				}
			}
		})
	}

	for i := range 1000 {
		send(t, in, txn(i))
	}
	stop(t, in, done)
	// Every subscriber finishes: Run closed the channels still open.
	finished := make(chan struct{})
	go func() {
		wg.Wait()
		close(finished)
	}()
	select {
	case <-finished:
	case <-time.After(5 * time.Second):
		t.Fatal("subscribers still waiting 5s after the hub stopped")
	}
}

func TestNewPanicsOnInvalidConfig(t *testing.T) {
	t.Parallel()

	for _, cfg := range []Config{{}, {Buffer: 1, Retain: -1}, {Buffer: 1, RetainFor: -time.Second}} {
		func() {
			defer func() {
				if recover() == nil {
					t.Errorf("New with %+v did not panic", cfg)
				}
			}()
			New(newBroadcast[*change.Transaction](), cfg)
		}()
	}
}

// num is a number used as a hub value: its own position.
type num int

func (n num) Position() uint64 { return uint64(n) }
func (n num) Progress() bool   { return false }
func (n num) History() uint64  { return 0 }

// wantOdd is an Index whose subscribers want either odd or even numbers,
// and receive them multiplied by their own factor.
type wantOdd struct {
	odd    map[uint64]bool
	factor map[uint64]int
}

type oddWant struct {
	odd    bool
	factor int
}

func (x *wantOdd) Add(id uint64, w oddWant) { x.odd[id], x.factor[id] = w.odd, w.factor }
func (x *wantOdd) Remove(id uint64)         { delete(x.odd, id); delete(x.factor, id) }
func (x *wantOdd) Match(v num, send func(uint64, num)) {
	for id, odd := range x.odd {
		if (v%2 == 1) == odd {
			send(id, v*num(x.factor[id]))
		}
	}
}

func TestIndexDecidesDelivery(t *testing.T) {
	t.Parallel()

	h := New(&wantOdd{odd: map[uint64]bool{}, factor: map[uint64]int{}}, Config{Buffer: 4})
	odd := h.Subscribe(oddWant{odd: true, factor: 10})
	even := h.Subscribe(oddWant{odd: false, factor: 100})
	in := make(chan num)
	done := make(chan struct{})
	go func() { h.Run(in); close(done) }()

	for v := range 4 {
		in <- num(v)
	}
	close(in)
	<-done

	for name, c := range map[string]struct {
		got  <-chan num
		want []num
	}{
		"odd":  {odd.C(), []num{10, 30}},
		"even": {even.C(), []num{0, 200}},
	} {
		var got []num
		for v := range c.got { // closed when the hub stopped
			got = append(got, v)
		}
		if !slices.Equal(got, c.want) {
			t.Errorf("%s subscriber got %v, want %v", name, got, c.want)
		}
	}
}

// TestDroppedSubscriberLeavesIndex checks that the index is told about
// every subscriber that leaves, however it leaves.
func TestDroppedSubscriberLeavesIndex(t *testing.T) {
	t.Parallel()

	index := newBroadcast[*change.Transaction]()
	h := New(index, Config{Buffer: 1})
	slow := h.Subscribe(struct{}{})
	left := h.Subscribe(struct{}{})
	stays := h.Subscribe(struct{}{})
	h.Unsubscribe(left)

	in, done := start(h)
	send(t, in, txn(1))
	recv(t, stays.C())
	send(t, in, txn(2)) // slow's buffer is full: dropped
	recv(t, stays.C())

	// The hub calls the index with its lock held; read it the same way.
	h.mu.Lock()
	removed := slices.Clone(index.removed)
	h.mu.Unlock()
	if !slices.Equal(removed, []uint64{left.id, slow.id}) {
		t.Errorf("removed %v, want left (%d) then slow (%d)", removed, left.id, slow.id)
	}
	stop(t, in, done)
	if len(index.ids) != 0 {
		t.Errorf("index still has %v after the hub stopped", index.ids)
	}
}
