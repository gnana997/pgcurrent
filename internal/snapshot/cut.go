package snapshot

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"

	"github.com/gnana997/pgcurrent/internal/change"
)

// A Cut divides the replication stream at a snapshot: it tells the
// transactions whose changes rows read with the snapshot already contain
// from those that come after.
//
// Comparing commit positions alone cannot draw that line: a transaction's
// commit record is written to the WAL before the transaction becomes
// visible, so a snapshot can miss a transaction that committed before any
// given position. Transaction IDs draw it exactly, using Snapshot.Sees.
// The position LSN, read after the snapshot was taken, bounds where that is
// needed: a transaction whose commit record is at or after LSN was
// committed after the snapshot was taken. That keeps the transaction IDs
// checked near the snapshot, where Snapshot.Widen is exact, however long
// the stream runs.
type Cut struct {
	Snapshot Snapshot
	LSN      change.LSN // the WAL insert position after the snapshot was taken
}

// Contains reports whether rows read with c's snapshot already contain the
// changes of the committed transaction with ID xid and commit record at
// commit, as the replication stream reports them.
func (c Cut) Contains(xid uint32, commit change.LSN) bool {
	if commit >= c.LSN {
		return false
	}
	return c.Snapshot.Sees(c.Snapshot.Widen(xid))
}

// Beginner starts transactions: a *pgx.Conn, or a pool.
type Beginner interface {
	BeginTx(ctx context.Context, opts pgx.TxOptions) (pgx.Tx, error)
}

// Begin starts a read-only REPEATABLE READ transaction and returns it with
// its cut. Every query in the transaction reads rows as of the cut's
// snapshot. The caller must end the transaction.
func Begin(ctx context.Context, db Beginner) (pgx.Tx, Cut, error) {
	tx, err := db.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		return nil, Cut{}, fmt.Errorf("begin snapshot: %w", err)
	}
	cut, err := take(ctx, tx)
	if err != nil {
		return nil, Cut{}, errors.Join(err, tx.Rollback(ctx))
	}
	return tx, cut, nil
}

// take reads tx's cut. The snapshot of a REPEATABLE READ transaction is
// taken by its first statement, so that must be the first; the position
// must be read after it. It is the insert position, not the write position
// of pg_current_wal_lsn(): a record can be reserved, and with
// synchronous_commit off its transaction visible, before it is written.
func take(ctx context.Context, tx pgx.Tx) (Cut, error) {
	var text, lsn string
	if err := tx.QueryRow(ctx, "SELECT pg_current_snapshot()::text").Scan(&text); err != nil {
		return Cut{}, fmt.Errorf("read snapshot: %w", err)
	}
	if err := tx.QueryRow(ctx, "SELECT pg_current_wal_insert_lsn()::text").Scan(&lsn); err != nil {
		return Cut{}, fmt.Errorf("read WAL position: %w", err)
	}
	s, err := Parse(text)
	if err != nil {
		return Cut{}, err
	}
	var c Cut
	if err := c.LSN.UnmarshalText([]byte(lsn)); err != nil {
		return Cut{}, err
	}
	c.Snapshot = s
	return c, nil
}
