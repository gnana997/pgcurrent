package hub

import (
	"sync"
	"testing"
	"time"

	"github.com/gnana997/pgcurrent/internal/change"
)

// The tests carry transactions, the values the hub was first built for; the
// hub itself works with any type.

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
func start(h *Hub[*change.Transaction]) (chan<- *change.Transaction, <-chan struct{}) {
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

	h := New[*change.Transaction](4)
	a, b := h.Subscribe(), h.Subscribe()
	tx1, tx2 := &change.Transaction{XID: 1}, &change.Transaction{XID: 2}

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

	h := New[*change.Transaction](1)
	slow, fast := h.Subscribe(), h.Subscribe()
	tx1, tx2 := &change.Transaction{XID: 1}, &change.Transaction{XID: 2}
	in, done := start(h)

	send(t, in, tx1)
	wantTx(t, "fast", fast.C(), tx1)

	// slow has not read tx1, so its one-slot buffer is full: tx2 drops it.
	send(t, in, tx2)
	wantTx(t, "fast", fast.C(), tx2)
	wantTx(t, "slow", slow.C(), tx1) // what was buffered is still delivered
	wantClosed(t, "slow", slow.C())

	// The drop is final: later transactions still reach the others only.
	tx3 := &change.Transaction{XID: 3}
	send(t, in, tx3)
	wantTx(t, "fast", fast.C(), tx3)

	stop(t, in, done)
}

func TestUnsubscribe(t *testing.T) {
	t.Parallel()

	t.Run("closes the channel and stops deliveries", func(t *testing.T) {
		t.Parallel()

		h := New[*change.Transaction](4)
		gone, stays := h.Subscribe(), h.Subscribe()
		in, done := start(h)

		h.Unsubscribe(gone)
		wantClosed(t, "unsubscribed", gone.C())

		tx := &change.Transaction{XID: 1}
		send(t, in, tx)
		wantTx(t, "other", stays.C(), tx)

		stop(t, in, done)
	})

	// A channel closed twice panics. These are the ways a subscription can
	// be ended more than once; none may panic.
	t.Run("twice", func(t *testing.T) {
		t.Parallel()

		h := New[*change.Transaction](4)
		s := h.Subscribe()
		h.Unsubscribe(s)
		h.Unsubscribe(s)
	})

	t.Run("after being dropped", func(t *testing.T) {
		t.Parallel()

		h := New[*change.Transaction](1)
		s := h.Subscribe()
		in, done := start(h)
		send(t, in, &change.Transaction{XID: 1})
		send(t, in, &change.Transaction{XID: 2}) // buffer full: s is dropped
		stop(t, in, done)

		h.Unsubscribe(s)
	})

	t.Run("after the hub stopped", func(t *testing.T) {
		t.Parallel()

		h := New[*change.Transaction](4)
		s := h.Subscribe()
		in, done := start(h)
		stop(t, in, done)

		h.Unsubscribe(s)
	})
}

func TestLen(t *testing.T) {
	t.Parallel()

	h := New[*change.Transaction](4)
	a := h.Subscribe()
	h.Subscribe()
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

	h := New[*change.Transaction](4)
	s := h.Subscribe()
	in, done := start(h)
	stop(t, in, done)

	wantClosed(t, "existing subscriber", s.C())
	// A subscriber arriving after the hub stopped must not wait forever.
	wantClosed(t, "late subscriber", h.Subscribe().C())
}

// TestConcurrentUse has subscribers come and go while transactions are
// broadcast. Run with -race: the race detector fails it if the hub's state
// is ever accessed without the lock.
func TestConcurrentUse(t *testing.T) {
	t.Parallel()

	h := New[*change.Transaction](8)
	in, done := start(h)

	var wg sync.WaitGroup
	for range 50 {
		wg.Go(func() {
			s := h.Subscribe()
			defer h.Unsubscribe(s)
			for range 10 {
				if _, ok := <-s.C(); !ok {
					return // dropped or the hub stopped
				}
			}
		})
	}

	for i := range 1000 {
		send(t, in, &change.Transaction{XID: uint32(i)})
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

func TestNewPanicsWithoutBuffer(t *testing.T) {
	t.Parallel()

	defer func() {
		if recover() == nil {
			t.Error("New[*change.Transaction](0) did not panic")
		}
	}()
	New[*change.Transaction](0)
}
