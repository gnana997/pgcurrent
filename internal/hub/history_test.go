package hub

import (
	"slices"
	"testing"

	"github.com/gnana997/pgcurrent/internal/change"
)

// of returns tx, of history.
func of(history uint64, tx *change.Transaction) *change.Transaction {
	tx.Epoch = history
	return tx
}

// TestNewHistory checks that a value of a new history ends every
// subscription as broken, and that the hub then covers positions in the
// new history only, even behind those of the old.
func TestNewHistory(t *testing.T) {
	t.Parallel()

	h, _ := newRetainingHub(10, 0)
	feed(h, mark(10), txn(11), txn(12))
	s := h.Subscribe(struct{}{})
	if s.History() != 0 {
		t.Fatalf("subscription of history %d, want 0", s.History())
	}

	feed(h, of(1, mark(5)))
	wantClosed(t, "subscriber of the old history", s.C())
	if !s.Broken() || s.Dropped() {
		t.Errorf("Broken %t, Dropped %t; want broken, not dropped", s.Broken(), s.Dropped())
	}
	if h.Len() != 0 {
		t.Errorf("%d subscribers left, want none", h.Len())
	}
	if _, ok := h.Position(s); ok {
		t.Error("the broken subscription has a position")
	}
	if got := h.History(); got != 1 {
		t.Errorf("History = %d, want 1", got)
	}

	feed(h, of(1, txn(6)), of(1, txn(7)))
	for _, tc := range []struct {
		history, after uint64
		want           []uint64
		covered        bool
	}{
		{history: 1, after: 5, want: []uint64{6, 7}, covered: true},
		{history: 1, after: 6, want: []uint64{7}, covered: true},
		{history: 1, after: 4, want: []uint64{6, 7}},                 // before the history's start
		{history: 0, after: 5, want: []uint64{6, 7}},                 // of the old history
		{history: 0, after: 11, want: nil},                           // likewise, and beyond
		{history: 1, after: 0, want: []uint64{6, 7}, covered: false}, // as a client starting over
	} {
		sub, missed, covered := h.SubscribeAfter(struct{}{}, tc.history, tc.after)
		if got := positions(missed); !slices.Equal(got, tc.want) || covered != tc.covered {
			t.Errorf("history %d after %d: %v, covered %t; want %v, covered %t",
				tc.history, tc.after, got, covered, tc.want, tc.covered)
		}
		if sub.History() != 1 {
			t.Errorf("history %d after %d: subscription of history %d, want 1", tc.history, tc.after, sub.History())
		}
		h.Unsubscribe(sub)
	}

	// The same history again changes nothing; another one, even an
	// earlier, begins anew.
	s = h.Subscribe(struct{}{})
	feed(h, of(1, mark(8)))
	if _, ok := h.Position(s); !ok {
		t.Error("a mark of the same history ended the subscription")
	}
	feed(h, of(0, mark(9)))
	wantClosed(t, "subscriber of history 1", s.C())
	if !s.Broken() {
		t.Error("not broken by a return to history 0")
	}
}
