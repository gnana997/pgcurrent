package replication

import (
	"errors"

	"github.com/gnana997/pgcurrent/internal/change"
	"github.com/jackc/pglogrepl"
)

// assembler groups change events into transactions. It sees every pgoutput
// message in order and returns a transaction when its COMMIT arrives.
type assembler struct {
	dec *decoder
	tx  *change.Transaction // the transaction in progress; nil between transactions
}

// add processes one message. It returns the completed transaction on COMMIT,
// and nil otherwise. Transactions without events are dropped: Postgres 14 and
// earlier send BEGIN and COMMIT even for transactions that changed no
// published table.
//
// The returned transaction is owned by the caller; the assembler keeps no
// reference to it.
func (a *assembler) add(msg pglogrepl.Message) (*change.Transaction, error) {
	switch m := msg.(type) {
	case *pglogrepl.BeginMessage:
		if a.tx != nil {
			return nil, errors.New("unexpected BEGIN inside a transaction")
		}
		a.tx = &change.Transaction{
			XID:        m.Xid,
			LSN:        change.LSN(m.FinalLSN),
			CommitTime: m.CommitTime.UTC(), // pglogrepl returns local time
		}
		return nil, nil

	case *pglogrepl.CommitMessage:
		if a.tx == nil {
			return nil, errors.New("unexpected COMMIT outside a transaction")
		}
		tx := a.tx
		a.tx = nil
		if len(tx.Events) == 0 {
			return nil, nil
		}
		return tx, nil

	default:
		events, err := a.dec.events(msg)
		if err != nil {
			return nil, err
		}
		if len(events) == 0 {
			return nil, nil
		}
		if a.tx == nil {
			return nil, errors.New("change outside a transaction")
		}
		a.tx.Events = append(a.tx.Events, events...)
		return nil, nil
	}
}

// inTransaction reports whether a BEGIN has been received whose COMMIT has
// not.
func (a *assembler) inTransaction() bool {
	return a.tx != nil
}
