package replication

import (
	"errors"
	"math/rand/v2"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
)

// transientError is an error that a new connection may not meet: the
// connection was lost, or the server was restarting or busy.
type transientError struct{ err error }

func (e *transientError) Error() string { return e.err.Error() }
func (e *transientError) Unwrap() error { return e.err }

// transient marks err as one that a new connection may not meet.
func transient(err error) error {
	if err == nil {
		return nil
	}
	return &transientError{err: err}
}

// isTransient reports whether err, or an error it wraps, was marked
// transient.
func isTransient(err error) bool {
	var t *transientError
	return errors.As(err, &t)
}

// classify marks err transient if it came from conn and a new connection
// may not meet it: the server reported a condition of the moment, or,
// short of a server error, the connection is gone.
func classify(conn *pgconn.PgConn, err error) error {
	if err == nil || isTransient(err) {
		return err
	}
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		if transientCode(pgErr.Code) {
			return transient(err)
		}
		return err
	}
	if conn != nil && conn.IsClosed() {
		return transient(err)
	}
	return err
}

// classifyConnect marks a connection error transient unless the server
// refused it for good, as for a wrong password or an unknown database.
func classifyConnect(err error) error {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && !transientCode(pgErr.Code) {
		return err
	}
	return transient(err)
}

// transientCode reports whether SQLSTATE code reports a condition of the
// moment rather than a mistake to fix.
func transientCode(code string) bool {
	switch code {
	case "57014": // query_canceled: a statement timeout, not the server
		return false
	case "55006": // object_in_use: a slot still held by the last connection
		return true
	}
	switch code[:min(2, len(code))] {
	case "08", // connection exception
		"53", // insufficient resources, as too many connections
		"57", // operator intervention: shutting down, restarting, not yet accepting
		"58": // system error, as an I/O error
		return true
	}
	return false
}

// backoff returns how long to wait before reconnecting after failures
// attempts in a row: from low, doubling up to high, each shortened by up
// to half at random, so that many processes that lost the same server do
// not all reconnect at once.
func backoff(failures int, low, high time.Duration) time.Duration {
	d := high
	if failures < 30 && low<<failures < high {
		d = low << failures
	}
	return d/2 + rand.N(d/2+1)
}
