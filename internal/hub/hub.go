// Package hub delivers values to any number of subscribers, each receiving
// what an Index decides is for it.
package hub

import "sync"

// An Index decides which subscribers receive each value. Each subscriber is
// added with what it wants, of type W, under an ID the hub chooses.
//
// The hub calls an Index with its lock held, so never concurrently, and an
// Index needs no locking of its own.
type Index[T, W any] interface {
	// Add registers subscriber id, which wants want.
	Add(id uint64, want W)
	// Remove unregisters subscriber id.
	Remove(id uint64)
	// Match calls send for each subscriber v is for, with that subscriber's
	// version of v. send may call Remove, for a subscriber it drops.
	Match(v T, send func(id uint64, v T))
}

// Hub delivers values of type T to subscribers that each want something of
// type W. A subscriber that falls more than its buffer behind is dropped
// rather than slowing down the others.
type Hub[T, W any] struct {
	mu     sync.Mutex
	index  Index[T, W]
	subs   map[uint64]*Subscription[T] // open subscriptions; a channel is closed only when its entry is removed
	nextID uint64
	buffer int  // capacity of each subscriber's channel
	closed bool // set when Run returns; Subscribe then returns a closed subscription
}

// Subscription receives values from a Hub.
type Subscription[T any] struct {
	id uint64
	c  chan T
}

// C returns the channel values arrive on. It is closed when the subscriber
// is dropped for being too slow, unsubscribes, or the hub stops.
func (s *Subscription[T]) C() <-chan T {
	return s.c
}

// New returns a hub that delivers values as index decides, and whose
// subscribers can each fall up to buffer values behind before they are
// dropped. It panics if buffer is less than 1: with no buffer, a subscriber
// not already waiting would be dropped on every value.
//
// T and W are inferred from index's methods, so New(64, index) needs no
// type arguments.
func New[T, W any](buffer int, index Index[T, W]) *Hub[T, W] {
	if buffer < 1 {
		panic("hub: buffer must be at least 1")
	}
	return &Hub[T, W]{
		index:  index,
		subs:   make(map[uint64]*Subscription[T]),
		buffer: buffer,
	}
}

// Subscribe registers a new subscriber that wants want. If the hub has
// stopped, the returned subscription's channel is already closed.
func (h *Hub[T, W]) Subscribe(want W) *Subscription[T] {
	h.mu.Lock()
	defer h.mu.Unlock()

	h.nextID++
	s := &Subscription[T]{id: h.nextID, c: make(chan T, h.buffer)}
	if h.closed {
		close(s.c)
		return s
	}
	h.subs[s.id] = s
	h.index.Add(s.id, want)
	return s
}

// Unsubscribe stops deliveries to s and closes its channel. It is safe to
// call more than once, and after s was dropped or the hub stopped.
func (h *Hub[T, W]) Unsubscribe(s *Subscription[T]) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.remove(s.id)
}

// Len returns the number of subscribers.
func (h *Hub[T, W]) Len() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return len(h.subs)
}

// Run delivers every value from in until in is closed, then closes all
// subscriptions. Values are shared, not copied: if T is a pointer, what it
// points to must not be modified after it is sent on in, or by the index.
func (h *Hub[T, W]) Run(in <-chan T) {
	for v := range in {
		h.mu.Lock()
		h.index.Match(v, h.send)
		h.mu.Unlock()
	}

	h.mu.Lock()
	defer h.mu.Unlock()
	h.closed = true
	for id := range h.subs {
		h.remove(id)
	}
}

// send delivers v to subscriber id without waiting: a subscriber whose
// buffer is full is dropped. The sends never block, so holding the lock
// during them cannot stall anyone else. h.mu must be held.
func (h *Hub[T, W]) send(id uint64, v T) {
	s, ok := h.subs[id]
	if !ok {
		return // dropped earlier in this delivery
	}
	select {
	case s.c <- v:
	default:
		h.remove(id)
	}
}

// remove closes subscriber id's channel if it is still subscribed. Every
// close goes through here, so a channel can never be closed twice. h.mu
// must be held.
func (h *Hub[T, W]) remove(id uint64) {
	if s, ok := h.subs[id]; ok {
		delete(h.subs, id)
		h.index.Remove(id)
		close(s.c)
	}
}
