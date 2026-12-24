// Package hub delivers values to any number of subscribers, each receiving
// what an Index decides is for it, and keeps the latest values for those
// that join late or come back.
package hub

import (
	"fmt"
	"sync"
	"time"
)

// A Value is what a hub delivers: values of a stream, such as committed
// transactions, which reach the hub in increasing position order within
// a history.
type Value interface {
	// Position is the value's position in the stream.
	Position() uint64
	// History identifies the history the value is part of: positions
	// compare only within one. A value of another history than the one
	// before begins a new history, whose positions may even go back: the
	// hub then forgets the values it kept and ends every subscription (see
	// Broken), since what a subscriber received may not be part of it.
	History() uint64
	// Progress reports whether the value only marks progress: every value
	// at or before its position has been sent. A hub delivers and keeps
	// no such marks, but they move its position on.
	Progress() bool
}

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
//
// A hub also keeps the latest values, so that a subscriber can start from
// a position before the present (see SubscribeAfter).
type Hub[T Value, W any] struct {
	mu     sync.Mutex
	index  Index[T, W]
	subs   map[uint64]*Subscription[T] // open subscriptions; a channel is closed only when its entry is removed
	nextID uint64
	buffer int  // capacity of each subscriber's channel
	closed bool // set when Run returns; Subscribe then returns a closed subscription

	ring    *ring[T]
	now     func() time.Time
	started bool          // set by the first value
	ready   chan struct{} // closed by the first value, or when Run returns
	history uint64        // the latest value's
	start   uint64        // every value of history after this position is kept
	head    uint64        // the position of the latest value
}

// Config configures a hub.
type Config struct {
	// Buffer is how many values each subscriber may fall behind before it
	// is dropped. It must be at least 1: with no buffer, a subscriber not
	// already waiting would be dropped on every value.
	Buffer int
	// Retain is how many of the latest values to keep; 0 keeps none.
	Retain int
	// RetainFor also drops kept values older than this; 0 means no limit.
	RetainFor time.Duration
}

// Subscription receives values from a Hub.
type Subscription[T any] struct {
	id      uint64
	c       chan T
	history uint64
	dropped bool // set before c is closed, so read once it is
	broken  bool // likewise
	stopped bool // set when the hub stops, before c is closed
}

// C returns the channel values arrive on. It is closed when the subscriber
// is dropped for being too slow, unsubscribes, or the hub stops.
func (s *Subscription[T]) C() <-chan T {
	return s.c
}

// Dropped reports whether s was dropped for being too slow: a value for it
// did not fit on its channel. It may be called once C is closed.
func (s *Subscription[T]) Dropped() bool {
	return s.dropped
}

// Broken reports whether s ended because a value of a new history
// arrived: what it received may not be part of that history. It may be
// called once C is closed.
func (s *Subscription[T]) Broken() bool {
	return s.broken
}

// History returns the history of the values s receives: the hub's when s
// subscribed. A new history ends s.
func (s *Subscription[T]) History() uint64 {
	return s.history
}

// New returns a hub that delivers values as index decides, configured by
// cfg. It panics if cfg is invalid.
//
// T and W are inferred from index's methods, so New(index, cfg) needs no
// type arguments.
func New[T Value, W any](index Index[T, W], cfg Config) *Hub[T, W] {
	if cfg.Buffer < 1 || cfg.Retain < 0 || cfg.RetainFor < 0 {
		panic(fmt.Sprintf("hub: invalid configuration %+v", cfg))
	}
	return &Hub[T, W]{
		index:  index,
		subs:   make(map[uint64]*Subscription[T]),
		buffer: cfg.Buffer,
		ring:   newRing[T](cfg.Retain, cfg.RetainFor),
		now:    time.Now,
		ready:  make(chan struct{}),
	}
}

// Ready returns a channel that is closed once the hub has received its
// first value, and so has a position and a history, or once it has
// stopped. Until then, SubscribeAfter covers no position.
func (h *Hub[T, W]) Ready() <-chan struct{} {
	return h.ready
}

// History returns the history of the latest value the hub received.
func (h *Hub[T, W]) History() uint64 {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.history
}

// Subscribe registers a new subscriber that wants want. If the hub has
// stopped, the returned subscription's channel is already closed.
func (h *Hub[T, W]) Subscribe(want W) *Subscription[T] {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.subscribe(want)
}

// SubscribeAfter registers a new subscriber that wants want, as Subscribe
// does, and also returns the values kept with a position after after, as
// Run received them: not matched for the subscriber. Together with what
// arrives on the subscription, they follow on from after without a gap or
// an overlap.
//
// covered reports whether the values returned are all of those after
// after, a position in history: history is the hub's, the hub has kept
// every value since then, and after is not beyond its latest position. If
// not, the values returned are still every value kept after after.
func (h *Hub[T, W]) SubscribeAfter(want W, history, after uint64) (s *Subscription[T], missed []T, covered bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	s = h.subscribe(want)
	if h.closed {
		return s, nil, false
	}
	return s, h.ring.after(after), h.started && history == h.history && h.start <= after && after <= h.head
}

// Position returns the position of the latest value the hub received, if
// s has taken every value sent to it: s then has every value for it at or
// before that position. It returns false if the hub has received none, if
// values wait on s's channel, or if s was dropped or unsubscribed. Once the
// hub stops, it still answers for the subscriptions it closed, with the
// last position it received.
func (h *Hub[T, W]) Position(s *Subscription[T]) (uint64, bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	_, subscribed := h.subs[s.id]
	if !subscribed && !s.stopped || len(s.c) > 0 || !h.started {
		return 0, false
	}
	return h.head, true
}

// subscribe is Subscribe. h.mu must be held.
func (h *Hub[T, W]) subscribe(want W) *Subscription[T] {
	h.nextID++
	s := &Subscription[T]{id: h.nextID, c: make(chan T, h.buffer), history: h.history}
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

// Run delivers and keeps every value from in until in is closed, then
// closes all subscriptions. Values are shared, not copied: if T is a
// pointer, what it points to must not be modified after it is sent on in,
// or by the index.
func (h *Hub[T, W]) Run(in <-chan T) {
	for v := range in {
		h.mu.Lock()
		h.receive(v)
		h.mu.Unlock()
	}

	h.mu.Lock()
	defer h.mu.Unlock()
	h.closed = true
	if !h.started {
		close(h.ready)
	}
	for id, s := range h.subs {
		s.stopped = true
		h.remove(id)
	}
}

// receive keeps v and delivers it. h.mu must be held.
func (h *Hub[T, W]) receive(v T) {
	pos := v.Position()
	if !h.started || v.History() != h.history {
		if h.started {
			h.ring.clear()
			for id, s := range h.subs {
				s.broken = true
				h.remove(id)
			}
		} else {
			close(h.ready)
		}
		// Values before the history's first were never received.
		h.started, h.history, h.start = true, v.History(), pos
	}
	h.head = pos
	if v.Progress() {
		return
	}
	if dropped, ok := h.ring.push(v, h.now()); ok {
		h.start = dropped
	}
	h.index.Match(v, h.send)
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
		s.dropped = true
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
