package replication

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gnana997/pgcurrent/internal/change"
)

// The tests run inside synctest bubbles, where time is simulated: it only
// advances when every goroutine in the bubble is blocked. Waits of seconds
// take no real time, and timer-driven behavior is deterministic.

func TestDeliverWhenConsumerIsReady(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		out := make(chan *change.Transaction, 1) // a free slot: the send cannot wait
		tx := &change.Transaction{XID: 1}

		err := deliver(t.Context(), out, tx, 10*time.Second, func() error {
			t.Error("keepAlive called, but the consumer was ready")
			return nil
		})
		if err != nil {
			t.Fatalf("deliver: %v", err)
		}
		if got := <-out; got != tx {
			t.Errorf("received %p, want the same transaction %p", got, tx)
		}
	})
}

func TestDeliverKeepsAliveWhileConsumerIsBusy(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		out := make(chan *change.Transaction)
		tx := &change.Transaction{XID: 1}
		keepAlives := 0

		done := make(chan error, 1)
		go func() {
			done <- deliver(t.Context(), out, tx, 10*time.Second, func() error {
				keepAlives++
				return nil
			})
		}()

		// The consumer is busy for 25s: keepAlive runs at 10s and 20s.
		time.Sleep(25 * time.Second)
		if got := <-out; got != tx {
			t.Errorf("received %p, want the same transaction %p", got, tx)
		}
		if err := <-done; err != nil {
			t.Fatalf("deliver: %v", err)
		}
		// Reading keepAlives is safe: receiving from done orders it after
		// every write made by the deliver goroutine.
		if keepAlives != 2 {
			t.Errorf("keepAlive called %d times, want 2", keepAlives)
		}
	})
}

// TestDeliverStopsOnCancel uses real time: if deliver looped without
// blocking, a bubble's clock would never advance and the test would hang
// instead of failing.
func TestDeliverStopsOnCancel(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithCancel(t.Context())
	out := make(chan *change.Transaction) // nobody receives
	done := make(chan error, 1)
	go func() {
		done <- deliver(ctx, out, &change.Transaction{}, time.Hour, func() error {
			return errors.New("keepAlive called")
		})
	}()

	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Errorf("deliver error = %v, want context.Canceled", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("deliver did not return after cancel")
	}
}

func TestDeliverReturnsKeepAliveError(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		errKeepAlive := errors.New("connection lost")

		out := make(chan *change.Transaction)
		err := deliver(t.Context(), out, &change.Transaction{}, 10*time.Second, func() error {
			return errKeepAlive
		})
		if !errors.Is(err, errKeepAlive) {
			t.Errorf("deliver error = %v, want %v", err, errKeepAlive)
		}
	})
}
