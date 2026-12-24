package channel

import (
	"reflect"
	"time"

	"github.com/gnana997/pgcurrent/internal/change"
)

// Batch is a committed transaction's changes, matched to channels.
//
// A Batch without changes marks progress instead, as a change.Transaction
// without events does.
type Batch struct {
	XID        uint32     // the transaction's ID, as the replication stream reports it
	LSN        change.LSN // the commit record's position
	CommitTime time.Time
	Changes    []Change // in commit order
	Epoch      uint64   // the transaction's, see change.Transaction
}

// Position returns the position of the transaction's commit record.
func (b *Batch) Position() uint64 { return uint64(b.LSN) }

// Progress reports whether b only marks progress.
func (b *Batch) Progress() bool { return len(b.Changes) == 0 }

// History returns b's epoch.
func (b *Batch) History() uint64 { return b.Epoch }

// Change is one change as a channel delivers it to clients.
type Change struct {
	Channel string
	// Index is the change's position among all of the transaction's
	// changes, counted before matching. It identifies the change the same
	// way for every channel and client.
	Index int
	Op    change.Op
	// PK is the row's primary key: the new row's for an insert or update,
	// the removed row's for a delete. It is nil for a truncate.
	PK map[string]any
	// OldPK is the row's previous primary key, set only for an update that
	// changed it.
	OldPK map[string]any
	// Row is the inserted or updated row, with only the channel's columns.
	// It is nil for a delete or truncate.
	Row map[string]any
	// Unchanged lists the channel's columns that an update left unchanged
	// and PostgreSQL did not send (large, TOASTed values). They are
	// missing from Row.
	Unchanged []string
	// previous holds the values of Unchanged's columns that the old row
	// has, as with REPLICA IDENTITY FULL: a client the update moves the
	// row to has no values to keep.
	previous map[string]any

	// before and after hold the row's values in the channel's filter
	// columns, in the order of its Filters, before and after the change.
	// before is nil for an insert, and after for a delete. Index uses them
	// to find the clients the row is for.
	before, after []filterValue
}

// filterValue is a row's value in a filter column, in canonical form (see
// Filter.key). ok is false if the value cannot match: NULL, or missing.
type filterValue struct {
	key string
	ok  bool
}

// Route matches each of tx's changes to the channels on its table, and
// returns them as those channels deliver them. A change on a table with
// several channels appears once for each, in channel name order. Route
// returns nil if no change matches any channel. s must be from WithTables.
func (s *Set) Route(tx *change.Transaction) *Batch {
	var changes []Change
	for i, ev := range tx.Events {
		for _, c := range s.byTable[ev.Schema+"."+ev.Table] {
			changes = append(changes, c.change(i, ev))
		}
	}
	if len(changes) == 0 {
		return nil
	}
	return &Batch{XID: tx.XID, LSN: tx.LSN, CommitTime: tx.CommitTime, Changes: changes, Epoch: tx.Epoch}
}

// change returns ev, the transaction's change at index i, as the channel
// delivers it. The maps are new, so channels on the same table never share
// them.
func (c *Channel) change(i int, ev change.Event) Change {
	ch := Change{Channel: c.Name, Index: i, Op: ev.Op}
	switch ev.Op {
	case change.Insert:
		ch.PK = c.key(ev.New)
		ch.Row = c.project(ev.New)
		ch.after = c.filterValues(ev.New, nil)
	case change.Update:
		ch.PK = c.key(ev.New)
		ch.Row = c.project(ev.New)
		// The old row is sent only when the key changed, or with REPLICA
		// IDENTITY FULL on every update; compare to tell which.
		if old := c.key(ev.Old); old != nil && !reflect.DeepEqual(old, ch.PK) {
			ch.OldPK = old
		}
		for _, col := range ev.Unchanged {
			if c.columns[col] {
				ch.Unchanged = append(ch.Unchanged, col)
				if v, ok := ev.Old[col]; ok {
					if ch.previous == nil {
						ch.previous = make(map[string]any)
					}
					ch.previous[col] = v
				}
			}
		}
		// Without an old row, the replica identity did not change, and so
		// neither did the filter columns, which are part of it (WithTables
		// makes sure of this). A filter column can be missing from the new
		// row as unchanged: its value is then the old one.
		ch.after = c.filterValues(ev.New, ev.Old)
		if ev.Old != nil {
			ch.before = c.filterValues(ev.Old, ev.New)
		} else {
			ch.before = ch.after
		}
	case change.Delete:
		// The old row holds at least the key, and so the filter columns:
		// the replica identity is the primary key, or the whole row
		// (WithTables makes sure of this).
		ch.PK = c.key(ev.Old)
		ch.before = c.filterValues(ev.Old, nil)
	}
	return ch
}

// filterValues returns row's values in c's filter columns, taking a column
// missing from row from fallback, if given. It returns nil if c has no
// filter.
func (c *Channel) filterValues(row, fallback map[string]any) []filterValue {
	if len(c.Filters) == 0 {
		return nil
	}
	vals := make([]filterValue, len(c.Filters))
	for i := range c.Filters {
		f := &c.Filters[i]
		v, ok := row[f.Column]
		if !ok && fallback != nil {
			v, ok = fallback[f.Column]
		}
		if ok {
			vals[i].key, vals[i].ok = f.key(v)
		}
	}
	return vals
}

// project returns a new map with only row's values in the channel's
// columns.
func (c *Channel) project(row map[string]any) map[string]any {
	if row == nil {
		return nil
	}
	out := make(map[string]any, len(c.Columns))
	for _, col := range c.Columns {
		if v, ok := row[col]; ok {
			out[col] = v
		}
	}
	return out
}

// key returns a new map with row's primary key values, or nil if row is nil
// or lacks any key column.
func (c *Channel) key(row map[string]any) map[string]any {
	if row == nil || len(c.PK) == 0 {
		return nil
	}
	out := make(map[string]any, len(c.PK))
	for _, col := range c.PK {
		v, ok := row[col]
		if !ok {
			return nil
		}
		out[col] = v
	}
	return out
}
