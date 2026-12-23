package snapshot

import (
	"context"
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
}

// NewReader returns a Reader of channels' rows, which reads with
// transactions from db. Its connections' session settings must be pinned
// with replication.PinSettings, as NewPool's are, for values to read as
// they do on the replication stream.
func NewReader(db Beginner, channels *channel.Set) *Reader {
	return &Reader{db: db, channels: channels}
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
	for i, c := range channels {
		if err := readChannel(ctx, tx, values, c, req[names[i]], emit); err != nil {
			return Cut{}, fmt.Errorf("channel %q: %w", names[i], err)
		}
	}
	return cut, nil
}

// readChannel reads c's rows for a client allowed allowed, and passes them
// to emit.
func readChannel(ctx context.Context, tx pgx.Tx, values *replication.Values, c *channel.Channel,
	allowed channel.Allowed, emit func(Rows) error) error {
	sql, args := c.Query(allowed)
	// Text results, as pgoutput sends values, for the stream's decoder.
	rows, err := tx.Query(ctx, sql, append([]any{pgx.QueryResultFormats{pgx.TextFormatCode}}, args...)...)
	if err != nil {
		return err
	}
	defer rows.Close()

	fields := rows.FieldDescriptions()
	chunk := make([]Row, 0, chunkRows)
	for rows.Next() {
		raw := rows.RawValues() // valid until the next call to Next
		row := make(map[string]any, len(fields))
		for i, f := range fields {
			v, err := values.Decode(f.DataTypeOID, raw[i])
			if err != nil {
				return fmt.Errorf("column %q: %w", f.Name, err)
			}
			row[f.Name] = v
		}
		pk := make(map[string]any, len(c.PK))
		for _, k := range c.PK {
			pk[k] = row[k]
		}
		chunk = append(chunk, Row{PK: pk, Row: row})
		if len(chunk) == chunkRows {
			if err := emit(Rows{Channel: c.Name, Rows: chunk}); err != nil {
				return err
			}
			chunk = make([]Row, 0, chunkRows) // emit may keep the last one
		}
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if len(chunk) > 0 {
		return emit(Rows{Channel: c.Name, Rows: chunk})
	}
	return nil
}
