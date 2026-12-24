package snapshot

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/gnana997/pgcurrent/internal/channel"
	"github.com/gnana997/pgcurrent/internal/replication"
)

// chunkRows is the most rows Reader.Read passes to emit at once.
const chunkRows = 500

// Row is one row of a channel: its primary key, and the channel's columns.
type Row struct {
	PK  map[string]any `json:"pk"`
	Row map[string]any `json:"row"`
}

// Rows are rows of one channel.
type Rows struct {
	Channel string
	Rows    []Row
}

// A Reader reads the rows subscriptions start from.
type Reader struct {
	db       Beginner
	channels *channel.Set
	maxRows  int
	// read, if set, is called after each channel's rows are read, while
	// the transaction is open.
	read func(channel string)
}

// NewReader returns a Reader of channels' rows, which reads with
// transactions from db. Its connections' session settings must be pinned
// with replication.PinSettings, as NewPool's are, for values to read as
// they do on the replication stream.
//
// A client's rows are held in memory until they are passed on, so a
// Reader reads at most maxRows rows of each channel for one client; 0
// means no limit.
func NewReader(db Beginner, channels *channel.Set, maxRows int) *Reader {
	return &Reader{db: db, channels: channels, maxRows: maxRows}
}

// TooManyRowsError is the error Read returns when a channel has more rows
// for a client than a Reader reads.
type TooManyRowsError struct {
	Channel string
	Limit   int
}

func (e *TooManyRowsError) Error() string {
	return fmt.Sprintf("channel %q has more than %d rows for the client", e.Channel, e.Limit)
}

// NewPool returns a pool of at most size connections to the database at
// url, for a Reader.
func NewPool(url string, size int32) (*pgxpool.Pool, error) {
	cfg, err := pgxpool.ParseConfig(url)
	if err != nil {
		return nil, fmt.Errorf("parse database url: %w", err) // the password is redacted
	}
	cfg.MaxConns = size
	replication.PinSettings(cfg.ConnConfig.RuntimeParams)
	return pgxpool.NewWithConfig(context.Background(), cfg)
}

// Read reads the rows each of req's channels holds for it, all as of one
// snapshot, and returns the snapshot's cut. It passes them to emit a
// channel at a time, by name, in chunks of rows ordered by primary key.
// Their values are as change events carry them.
//
// Every row is read before the first is passed on, and the transaction
// ended: emit may wait on a slow client, which must not keep the
// transaction open, and with it a connection and the lock that makes
// TRUNCATE and schema changes of its tables wait. If a channel has more
// rows than the Reader reads, Read returns a *TooManyRowsError, having
// passed on none.
func (r *Reader) Read(ctx context.Context, req channel.Request, emit func(Rows) error) (Cut, error) {
	names := slices.Sorted(maps.Keys(req))
	channels := make([]*channel.Channel, len(names))
	var tables []pgx.Identifier
	for i, name := range names {
		c, ok := r.channels.Lookup(name)
		if !ok {
			return Cut{}, fmt.Errorf("unknown channel %q", name)
		}
		channels[i] = c
		t := pgx.Identifier{c.Schema, c.Table}
		if !slices.ContainsFunc(tables, func(u pgx.Identifier) bool { return slices.Equal(t, u) }) {
			tables = append(tables, t)
		}
	}
	tx, cut, err := Begin(ctx, r.db, tables)
	if err != nil {
		return Cut{}, err
	}
	// The transaction only reads, so ending it either way is the same.
	defer func() { _ = tx.Rollback(context.WithoutCancel(ctx)) }()

	values := replication.NewValues()
	var chunks []Rows
	for i, c := range channels {
		read, err := readChannel(ctx, tx, values, c, req[names[i]], r.maxRows)
		var tooMany *TooManyRowsError
		switch {
		case errors.As(err, &tooMany):
			return Cut{}, err
		case err != nil:
			return Cut{}, fmt.Errorf("channel %q: %w", names[i], err)
		}
		chunks = append(chunks, read...)
		if r.read != nil {
			r.read(names[i])
		}
	}
	// What was read stands however the transaction ends: if it cannot be,
	// the connection is closed, which ends it too.
	_ = tx.Rollback(context.WithoutCancel(ctx))

	for _, rs := range chunks {
		if err := emit(rs); err != nil {
			return Cut{}, err
		}
	}
	return cut, nil
}

// readChannel reads c's rows for a client allowed allowed, at most
// maxRows of them (0 for no limit), in chunks.
func readChannel(ctx context.Context, tx pgx.Tx, values *replication.Values, c *channel.Channel,
	allowed channel.Allowed, maxRows int) ([]Rows, error) {
	sql, args := c.Query(allowed)
	if maxRows > 0 {
		// One more, to tell a channel with too many rows: the server
		// stops there, rather than sending them all.
		sql += fmt.Sprintf(" LIMIT %d", maxRows+1)
	}
	// Text results, as pgoutput sends values, for the stream's decoder.
	rows, err := tx.Query(ctx, sql, append([]any{pgx.QueryResultFormats{pgx.TextFormatCode}}, args...)...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var chunks []Rows
	n := 0

	fields := rows.FieldDescriptions()
	chunk := make([]Row, 0, chunkRows)
	for rows.Next() {
		if n++; maxRows > 0 && n > maxRows {
			return nil, &TooManyRowsError{Channel: c.Name, Limit: maxRows}
		}
		raw := rows.RawValues() // valid until the next call to Next
		row := make(map[string]any, len(fields))
		for i, f := range fields {
			v, err := values.Decode(f.DataTypeOID, raw[i])
			if err != nil {
				return nil, fmt.Errorf("column %q: %w", f.Name, err)
			}
			row[f.Name] = v
		}
		pk := make(map[string]any, len(c.PK))
		for _, k := range c.PK {
			pk[k] = row[k]
		}
		chunk = append(chunk, Row{PK: pk, Row: row})
		if len(chunk) == chunkRows {
			chunks = append(chunks, Rows{Channel: c.Name, Rows: chunk})
			chunk = make([]Row, 0, chunkRows)
		}
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if len(chunk) > 0 {
		chunks = append(chunks, Rows{Channel: c.Name, Rows: chunk})
	}
	return chunks, nil
}
