// Package hub fans values out to any number of subscribers.
package hub

import "sync"

// Hub broadcasts values of type T to subscribers. A subscriber that falls
// more than its buffer behind is dropped rather than slowing down the
// others.
type Hub[T any] struct {
	mu     sync.Mutex
	subs   map[*Subscription[T]]struct{} // open subscriptions; a channel is closed only when its entry is removed
	buffer int                           // capacity of each subscriber's channel
	closed bool                          // set when Run returns; Subscribe then returns a closed subscription
}

// Subscription receives values from a Hub.
type Subscription[T any] struct {
	c chan T
}

// C returns the channel values arrive on. It is closed when the subscriber
// is dropped for being too slow, unsubscribes, or the hub stops.
func (s *Subscription[T]) C() <-chan T {
	return s.c
}

// New returns a hub whose subscribers can each fall up to buffer values
// behind before they are dropped. It panics if buffer is less than 1: with
// no buffer, a subscriber not already waiting would be dropped on every
// value.
//
// T cannot be inferred from the argument, so it is given explicitly, as in
// New[*channel.Batch](64).
func New[T any](buffer int) *Hub[T] {
	if buffer < 1 {
		panic("hub: buffer must be at least 1")
	}
	return &Hub[T]{
		subs:   make(map[*Subscription[T]]struct{}),
		buffer: buffer,
	}
}

// Subscribe registers a new subscriber. If the hub has stopped, the returned
// subscription's channel is already closed.
func (h *Hub[T]) Subscribe() *Subscription[T] {
	h.mu.Lock()
	defer h.mu.Unlock()

	s := &Subscription[T]{c: make(chan T, h.buffer)}
	if h.closed {
		close(s.c)
		return s
	}
	h.subs[s] = struct{}{}
	return s
}

// Unsubscribe stops deliveries to s and closes its channel. It is safe to
// call more than once, and after s was dropped or the hub stopped.
func (h *Hub[T]) Unsubscribe(s *Subscription[T]) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.remove(s)
}

// Len returns the number of subscribers.
func (h *Hub[T]) Len() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return len(h.subs)
}

// Run broadcasts every value from in until in is closed, then closes all
// subscriptions. Values are shared, not copied: if T is a pointer, what it
// points to must not be modified after it is sent on in.
func (h *Hub[T]) Run(in <-chan T) {
	for v := range in {
		h.broadcast(v)
	}

	h.mu.Lock()
	defer h.mu.Unlock()
	h.closed = true
	for s := range h.subs {
		h.remove(s)
	}
}

// broadcast sends v to every subscriber without waiting: a subscriber whose
// buffer is full is dropped. The sends never block, so holding the lock
// during them cannot stall anyone else.
func (h *Hub[T]) broadcast(v T) {
	h.mu.Lock()
	defer h.mu.Unlock()
	for s := range h.subs {
		select {
		case s.c <- v:
		default:
			h.remove(s)
		}
	}
}

// remove closes s's channel if s is still subscribed. Every close goes
// through here, so a channel can never be closed twice. h.mu must be held.
func (h *Hub[T]) remove(s *Subscription[T]) {
	if _, ok := h.subs[s]; ok {
		delete(h.subs, s)
		close(s.c)
	}
}
