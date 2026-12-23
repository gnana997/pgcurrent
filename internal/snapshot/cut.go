package snapshot

import (
	"context"
	"errors"
	"fmt"
	"strings"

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

// Begin starts a read-only REPEATABLE READ transaction that will read
// tables, and returns it with its cut. Every query in the transaction reads
// rows as of the cut's snapshot. The caller must end the transaction.
//
// TRUNCATE does not keep old rows for older snapshots: a snapshot taken
// before it, reading after it, sees an empty table. So before the snapshot
// is taken, tables are locked in ACCESS SHARE mode, the lock every read
// takes: a TRUNCATE then either commits before the snapshot, which sees
// it, or waits until the transaction ends. LOCK TABLE takes no snapshot.
func Begin(ctx context.Context, db Beginner, tables []pgx.Identifier) (pgx.Tx, Cut, error) {
	tx, err := db.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		return nil, Cut{}, fmt.Errorf("begin snapshot: %w", err)
	}
	cut, err := lockAndTake(ctx, tx, tables)
	if err != nil {
		return nil, Cut{}, errors.Join(err, tx.Rollback(ctx))
	}
	return tx, cut, nil
}

// lockAndTake locks tables, then reads tx's cut.
func lockAndTake(ctx context.Context, tx pgx.Tx, tables []pgx.Identifier) (Cut, error) {
	if len(tables) > 0 {
		names := make([]string, len(tables))
		for i, t := range tables {
			names[i] = t.Sanitize()
		}
		if _, err := tx.Exec(ctx, "LOCK TABLE "+strings.Join(names, ", ")+" IN ACCESS SHARE MODE"); err != nil {
			return Cut{}, fmt.Errorf("lock tables: %w", err)
		}
	}
	return take(ctx, tx)
}

// take reads tx's cut. The snapshot of a REPEATABLE READ transaction is
// taken by its first statement that needs one, so that must be the first;
// the position must be read after it. It is the insert position, not the write position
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
