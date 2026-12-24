// Package change defines the row change events that pgcurrent emits.
package change

import "time"

// Op is the kind of change an Event describes.
type Op string

// Kinds of change.
const (
	Insert   Op = "insert"
	Update   Op = "update"
	Delete   Op = "delete"
	Truncate Op = "truncate"
)

// Event is a change to one row, or the truncation of one table.
//
// New holds the row after an insert or update. Old holds the previous row's
// replica identity columns (every column with REPLICA IDENTITY FULL) when
// Postgres sends them: always for a delete, and for an update only when those
// columns changed or the table uses REPLICA IDENTITY FULL. Unchanged lists
// columns whose large (TOASTed) values were not modified by an update and
// therefore not sent; they are absent from New. A truncate carries only Op,
// Schema and Table.
//
// Values in New and Old are ready for encoding/json: int8 and numeric are
// strings, timestamptz values encode as RFC 3339 in UTC, date, time,
// timestamp and interval values are ISO 8601 strings, json and jsonb values
// are json.RawMessage holding the document as Postgres sent it, and types
// without a better JSON form are PostgreSQL's text.
type Event struct {
	Op        Op             `json:"op"`
	Schema    string         `json:"schema"`
	Table     string         `json:"table"`
	New       map[string]any `json:"new,omitempty"`
	Old       map[string]any `json:"old,omitempty"`
	Unchanged []string       `json:"unchanged,omitempty"`
}

// Transaction is the changes of one committed transaction, in the order they
// were made.
//
// A Transaction without events marks progress instead: every transaction
// whose commit record is at or before LSN has been sent. Only XID 0 and LSN
// are set.
type Transaction struct {
	XID        uint32    `json:"xid"`
	LSN        LSN       `json:"lsn"` // the commit record's position
	CommitTime time.Time `json:"commit_time"`
	Events     []Event   `json:"events"`
	// Epoch identifies the history of the database that the transaction is
	// part of, as streamed: positions compare only within an epoch. It
	// changes when the history may have, as after a failover.
	Epoch uint64 `json:"-"`
}

// Position returns the position of the transaction's commit record.
func (tx *Transaction) Position() uint64 { return uint64(tx.LSN) }

// Progress reports whether tx only marks progress.
func (tx *Transaction) Progress() bool { return len(tx.Events) == 0 }

// History returns tx's epoch.
func (tx *Transaction) History() uint64 { return tx.Epoch }
