package channel

import (
	"maps"

	"github.com/gnana997/pgcurrent/internal/change"
)

// Index is the matching index: it finds the subscribers each routed
// transaction is for, and gives each a batch of its own changes. It
// implements hub.Index[*Batch, Request].
//
// A change on a channel without a filter is for every subscriber to the
// channel. A change on a filtered channel is checked only against the
// subscribers allowed its row's value in the first filter column, found
// with one map lookup, however many subscribers there are.
//
// An Index is not safe for concurrent use; the hub serializes its calls.
type Index struct {
	set  *Set
	subs map[uint64]Request
	// members holds each channel's subscribers, by channel name.
	members map[string]map[uint64]bool
	// byValue holds a filtered channel's subscribers by each value they
	// are allowed in its first filter column, by channel name.
	byValue map[string]map[string]map[uint64]bool
}

// NewIndex returns an empty index of subscribers to the channels in s,
// which must be from WithTables.
func NewIndex(s *Set) *Index {
	return &Index{
		set:     s,
		subs:    make(map[uint64]Request),
		members: make(map[string]map[uint64]bool),
		byValue: make(map[string]map[string]map[uint64]bool),
	}
}

// Add registers subscriber id, which receives what req allows. req must be
// from the Request method of the index's set.
func (x *Index) Add(id uint64, req Request) {
	x.subs[id] = req
	for name, a := range req {
		addID(x.members, name, id)
		if c := x.set.byName[name]; len(c.Filters) > 0 {
			if x.byValue[name] == nil {
				x.byValue[name] = make(map[string]map[uint64]bool)
			}
			for k := range a[c.Filters[0].Column] {
				addID(x.byValue[name], k, id)
			}
		}
	}
}

// Remove unregisters subscriber id.
func (x *Index) Remove(id uint64) {
	req, ok := x.subs[id]
	if !ok {
		return
	}
	delete(x.subs, id)
	for name, a := range req {
		removeID(x.members, name, id)
		if c := x.set.byName[name]; len(c.Filters) > 0 {
			for k := range a[c.Filters[0].Column] {
				removeID(x.byValue[name], k, id)
			}
			if len(x.byValue[name]) == 0 {
				delete(x.byValue, name)
			}
		}
	}
}

// Match calls send with each subscriber b has changes for, and a new batch
// of those changes, in order. Each change is as the subscriber sees it: an
// update that moves a row into the values it is allowed is an insert, and
// one that moves the row out of them a delete.
func (x *Index) Match(b *Batch, send func(id uint64, b *Batch)) {
	per := make(map[uint64][]Change)
	for _, ch := range b.Changes {
		c := x.set.byName[ch.Channel]
		// A truncate removes every row, whatever the filter.
		if len(c.Filters) == 0 || ch.Op == change.Truncate {
			for id := range x.members[ch.Channel] {
				per[id] = append(per[id], ch)
			}
			continue
		}
		for id := range x.candidates(c, ch) {
			if out, ok := ch.forAllowed(c.Filters, x.subs[id][ch.Channel]); ok {
				per[id] = append(per[id], out)
			}
		}
	}
	// Sending last means send can remove subscribers without disturbing
	// the maps being read above.
	for id, changes := range per {
		send(id, &Batch{XID: b.XID, LSN: b.LSN, CommitTime: b.CommitTime, Changes: changes, Epoch: b.Epoch})
	}
}

// candidates returns the subscribers to c allowed ch's row's value in the
// first filter column, before or after the change.
func (x *Index) candidates(c *Channel, ch Change) map[uint64]bool {
	ids := make(map[uint64]bool)
	for _, vals := range [][]filterValue{ch.before, ch.after} {
		if len(vals) > 0 && vals[0].ok {
			for id := range x.byValue[c.Name][vals[0].key] {
				ids[id] = true
			}
		}
	}
	return ids
}

// forAllowed returns ch as a subscriber allowed a sees it, given the
// channel's filters, or false if the row is not for the subscriber before
// or after the change.
func (ch Change) forAllowed(filters []Filter, a Allowed) (Change, bool) {
	before, after := ch.in(ch.before, filters, a), ch.in(ch.after, filters, a)
	switch {
	case before && after:
		return ch, true
	case after: // inserted, or moved in
		ch.Op = change.Insert
		ch.OldPK = nil
		ch.before = nil
		if len(ch.Unchanged) > 0 {
			// The client has no previous values to keep: send them.
			// WithTables makes sure the old row has them.
			ch.Row = maps.Clone(ch.Row) // shared with other subscribers
			var missing []string
			for _, col := range ch.Unchanged {
				if v, ok := ch.previous[col]; ok {
					ch.Row[col] = v
				} else {
					missing = append(missing, col)
				}
			}
			ch.Unchanged = missing
		}
		return ch, true
	case before: // deleted, or moved out
		pk := ch.PK
		if ch.OldPK != nil {
			pk = ch.OldPK
		}
		return Change{Channel: ch.Channel, Index: ch.Index, Op: change.Delete, PK: pk, before: ch.before}, true
	}
	return Change{}, false
}

// in reports whether a row with filter values vals is allowed by a: in
// every filter column, its value is one of a's.
func (Change) in(vals []filterValue, filters []Filter, a Allowed) bool {
	if vals == nil {
		return false
	}
	for i, f := range filters {
		if !vals[i].ok || !a[f.Column][vals[i].key] {
			return false
		}
	}
	return true
}

func addID[K comparable](m map[K]map[uint64]bool, k K, id uint64) {
	if m[k] == nil {
		m[k] = make(map[uint64]bool)
	}
	m[k][id] = true
}

func removeID[K comparable](m map[K]map[uint64]bool, k K, id uint64) {
	delete(m[k], id)
	if len(m[k]) == 0 {
		delete(m, k)
	}
}
