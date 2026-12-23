// Package hub fans committed transactions out to any number of subscribers.
package hub

import (
	"sync"

	"github.com/gnana997/pgcurrent/internal/change"
)

// Hub broadcasts transactions to subscribers. A subscriber that falls more
// than its buffer behind is dropped rather than slowing down the others.
type Hub struct {
	mu     sync.Mutex
	subs   map[*Subscription]struct{} // open subscriptions; a channel is closed only when its entry is removed
	buffer int                        // capacity of each subscriber's channel
	closed bool                       // set when Run returns; Subscribe then returns a closed subscription
}

// Subscription receives transactions from a Hub.
type Subscription struct {
	c chan *change.Transaction
}

// C returns the channel transactions arrive on. It is closed when the
// subscriber is dropped for being too slow, unsubscribes, or the hub stops.
func (s *Subscription) C() <-chan *change.Transaction {
	return s.c
}

// New returns a hub whose subscribers can each fall up to buffer
// transactions behind before they are dropped. It panics if buffer is less
// than 1: with no buffer, a subscriber not already waiting would be dropped
// on every transaction.
func New(buffer int) *Hub {
	if buffer < 1 {
		panic("hub: buffer must be at least 1")
	}
	return &Hub{
		subs:   make(map[*Subscription]struct{}),
		buffer: buffer,
	}
}

// Subscribe registers a new subscriber. If the hub has stopped, the returned
// subscription's channel is already closed.
func (h *Hub) Subscribe() *Subscription {
	h.mu.Lock()
	defer h.mu.Unlock()

	s := &Subscription{c: make(chan *change.Transaction, h.buffer)}
	if h.closed {
		close(s.c)
		return s
	}
	h.subs[s] = struct{}{}
	return s
}

// Unsubscribe stops deliveries to s and closes its channel. It is safe to
// call more than once, and after s was dropped or the hub stopped.
func (h *Hub) Unsubscribe(s *Subscription) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.remove(s)
}

// Len returns the number of subscribers.
func (h *Hub) Len() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return len(h.subs)
}

// Run broadcasts every transaction from in until in is closed, then closes
// all subscriptions. Transactions are shared, not copied: they must not be
// modified after they are sent on in.
func (h *Hub) Run(in <-chan *change.Transaction) {
	for tx := range in {
		h.broadcast(tx)
	}

	h.mu.Lock()
	defer h.mu.Unlock()
	h.closed = true
	for s := range h.subs {
		h.remove(s)
	}
}

// broadcast sends tx to every subscriber without waiting: a subscriber whose
// buffer is full is dropped. The sends never block, so holding the lock
// during them cannot stall anyone else.
func (h *Hub) broadcast(tx *change.Transaction) {
	h.mu.Lock()
	defer h.mu.Unlock()
	for s := range h.subs {
		select {
		case s.c <- tx:
		default:
			h.remove(s)
		}
	}
}

// remove closes s's channel if s is still subscribed. Every close goes
// through here, so a channel can never be closed twice. h.mu must be held.
func (h *Hub) remove(s *Subscription) {
	if _, ok := h.subs[s]; ok {
		delete(h.subs, s)
		close(s.c)
	}
}
