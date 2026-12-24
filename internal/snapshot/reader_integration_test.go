package snapshot

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/gnana997/pgcurrent/internal/change"
	"github.com/gnana997/pgcurrent/internal/channel"
	"github.com/gnana997/pgcurrent/internal/replication"
)

// TestReaderMatchesStream checks that rows read by a Reader carry the same
// values, encoded the same, as the replication stream delivers for them,
// across types whose text forms depend on session settings or that the
// decoder converts.
func TestReaderMatchesStream(t *testing.T) {
	dsn := os.Getenv("PGCURRENT_TEST_DB")
	if dsn == "" {
		t.Skip("PGCURRENT_TEST_DB not set; skipping integration test")
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	name := fmt.Sprintf("reader_test_%d", time.Now().UnixNano())
	admin, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = admin.Close(context.Background()) })
	for _, stmt := range []string{
		"CREATE TABLE " + name + ` (
			id int8 PRIMARY KEY, owner text, amount numeric, ratio float8, at timestamptz,
			ts timestamp, day date, span interval, doc jsonb, tags text[], ref uuid,
			blob bytea, missing text)`,
		"ALTER TABLE " + name + " REPLICA IDENTITY FULL",
		"CREATE PUBLICATION " + name + " FOR TABLE " + name,
	} {
		if _, err := admin.Exec(ctx, stmt); err != nil {
			t.Fatalf("%s: %v", stmt, err)
		}
	}
	t.Cleanup(func() {
		for _, stmt := range []string{"DROP PUBLICATION " + name, "DROP TABLE " + name} {
			if _, err := admin.Exec(context.Background(), stmt); err != nil {
				t.Errorf("%s: %v", stmt, err)
			}
		}
	})

	channels, err := channel.Parse(strings.NewReader(`
channels:
  all:
    table: ` + name + `
    columns: [id, owner, amount, ratio, at, ts, day, span, doc, tags, ref, blob, missing]
  mine:
    table: ` + name + `
    columns: [amount, doc, id] # the key not first
    filter:
      owner: { claim: sub }
`))
	if err != nil {
		t.Fatal(err)
	}
	if channels, err = channel.Check(ctx, admin, name, channels); err != nil {
		t.Fatal(err)
	}

	// The stream, from when its slot exists.
	txs := make(chan *change.Transaction, 16)
	streamDone := make(chan error, 1)
	go func() {
		streamDone <- replication.Stream(ctx, slog.New(slog.DiscardHandler), replication.Config{
			DatabaseURL: dsn, SlotName: name, Publication: name, Temporary: true,
		}, txs)
	}()
	t.Cleanup(func() {
		cancel()
		if err := <-streamDone; !errors.Is(err, context.Canceled) {
			t.Errorf("stream: %v", err)
		}
	})
	insert := `INSERT INTO ` + name + ` VALUES
		($1, 'alice', 1.10, 0.1, '2026-12-23 10:00:00.123456+05:30', '2026-12-23 10:00:00.5', '2026-12-23',
		 '1 year 2 mons 3 days 04:05:06.5', '{"n": 9007199254740993, "b": 1.10, "a": [1]}',
		 ARRAY['x', NULL, 'z "q"'], 'A0EEBC99-9C0B-4EF8-BB6D-6BB9BD380A11', '\x00ff', NULL),
		($1 + 1, 'bob', 'NaN', '-Infinity', 'infinity', '-infinity', '0044-03-15 BC',
		 '0', 'null', '{}', NULL, '', NULL)`
	var streamed *change.Transaction
	for id, deadline := int64(1), time.After(15*time.Second); streamed == nil; id += 2 {
		if _, err := admin.Exec(ctx, insert, id); err != nil {
			t.Fatalf("insert: %v", err)
		}
		select {
		case tx := <-txs:
			if !tx.Progress() {
				streamed = tx
			}
		case <-time.After(300 * time.Millisecond): // the slot was not ready
		case <-deadline:
			t.Fatal("nothing streamed within 15s")
		}
	}

	// What a subscriber receives from the stream, by channel and key.
	req := channel.Request{"all": nil, "mine": channel.Allowed{"owner": {"alice": true}}}
	index := channel.NewIndex(channels)
	index.Add(1, req)
	fromStream := map[string]map[string]string{"all": {}, "mine": {}}
	index.Match(channels.Route(streamed), func(_ uint64, b *channel.Batch) {
		for _, c := range b.Changes {
			fromStream[c.Channel][encode(t, c.PK)] = encode(t, c.Row)
		}
	})

	// Session settings unlike the pinned ones in the URL, to show that
	// pinning overrides them.
	sep := "?"
	if strings.Contains(dsn, "?") {
		sep = "&"
	}
	pool, err := NewPool(dsn+sep+"DateStyle=SQL,DMY&IntervalStyle=sql_standard&TimeZone=Asia/Kolkata&extra_float_digits=0", 2)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()

	fromSnapshot := map[string]map[string]string{"all": {}, "mine": {}}
	if _, err := NewReader(pool, channels, 0).Read(ctx, req, func(rs Rows) error {
		for _, r := range rs.Rows {
			fromSnapshot[rs.Channel][encode(t, r.PK)] = encode(t, r.Row)
		}
		return nil
	}); err != nil {
		t.Fatalf("Read: %v", err)
	}

	for _, ch := range []string{"all", "mine"} {
		for pk, row := range fromStream[ch] {
			if got, ok := fromSnapshot[ch][pk]; !ok {
				t.Errorf("%s: row %s missing from the snapshot", ch, pk)
			} else if got != row {
				t.Errorf("%s: row %s\nsnapshot %s\nstream   %s", ch, pk, got, row)
			}
		}
	}
	if n := len(fromStream["mine"]); n != 1 {
		t.Errorf("mine: the stream delivered %d rows, want alice's 1", n)
	}
	for pk := range fromSnapshot["mine"] {
		if !strings.Contains(fromSnapshot["mine"][pk], `"amount":"1.10"`) {
			t.Errorf("mine: the snapshot has %s, which is not alice's", fromSnapshot["mine"][pk])
		}
	}
	t.Logf("first row: %s", fromSnapshot["all"][`{"id":"1"}`])
}

func encode(t *testing.T, v any) string {
	t.Helper()
	data, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return string(data)
}

// TestReaderChunks checks that a Reader passes many rows in chunks, in key
// order, each chunk its own, so that emit may keep it while reading goes on.
func TestReaderChunks(t *testing.T) {
	dsn := os.Getenv("PGCURRENT_TEST_DB")
	if dsn == "" {
		t.Skip("PGCURRENT_TEST_DB not set; skipping integration test")
	}
	ctx := t.Context()
	name := fmt.Sprintf("reader_chunks_%d", time.Now().UnixNano())
	admin, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if _, err := admin.Exec(context.Background(), "DROP TABLE "+name); err != nil {
			t.Errorf("drop table: %v", err)
		}
		_ = admin.Close(context.Background())
	})
	const n = 2*chunkRows + 234
	for _, stmt := range []string{
		"CREATE TABLE " + name + " (id int PRIMARY KEY)",
		// Inserted in reverse, so that key order is not insertion order.
		fmt.Sprintf("INSERT INTO %s SELECT g FROM generate_series(%d, 1, -1) g", name, n),
	} {
		if _, err := admin.Exec(ctx, stmt); err != nil {
			t.Fatalf("%s: %v", stmt, err)
		}
	}
	channels, err := channel.Parse(strings.NewReader("channels:\n  all:\n    table: " + name + "\n    columns: [id]\n"))
	if err != nil {
		t.Fatal(err)
	}
	channels, err = channels.WithTables(map[string]channel.Table{
		"public." + name: {PK: []string{"id"}, ReplicaIdentity: "default", Types: map[string]string{"id": "int4"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	pool, err := NewPool(dsn, 1)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()

	var chunks []Rows
	if _, err := NewReader(pool, channels, 0).Read(ctx, channel.Request{"all": nil}, func(rs Rows) error {
		chunks = append(chunks, rs) // kept, not copied
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	want := 1
	for i, rs := range chunks {
		if len(rs.Rows) > chunkRows || (i < len(chunks)-1 && len(rs.Rows) != chunkRows) {
			t.Errorf("chunk %d has %d rows, want full chunks of %d then the rest", i, len(rs.Rows), chunkRows)
		}
		for _, r := range rs.Rows {
			if got := r.Row["id"]; got != int32(want) || r.PK["id"] != got {
				t.Fatalf("row %d: id %v, key %v", want, got, r.PK["id"])
			}
			want++
		}
	}
	if want-1 != n {
		t.Errorf("read %d rows, want %d", want-1, n)
	}
}

// TestReaderTruncate checks that a TRUNCATE made while a snapshot is read
// does not empty the tables it has yet to read: TRUNCATE keeps no old rows
// for older snapshots, so it must wait for the read to end.
func TestReaderTruncate(t *testing.T) {
	dsn := os.Getenv("PGCURRENT_TEST_DB")
	if dsn == "" {
		t.Skip("PGCURRENT_TEST_DB not set; skipping integration test")
	}
	ctx := t.Context()
	stamp := time.Now().UnixNano()
	first, second := fmt.Sprintf("reader_truncate_a_%d", stamp), fmt.Sprintf("reader_truncate_b_%d", stamp)
	admin, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if _, err := admin.Exec(context.Background(), "DROP TABLE IF EXISTS "+first+", "+second); err != nil {
			t.Errorf("drop tables: %v", err)
		}
		_ = admin.Close(context.Background())
	})
	for _, name := range []string{first, second} {
		if _, err := admin.Exec(ctx, "CREATE TABLE "+name+" (id int PRIMARY KEY); INSERT INTO "+name+" VALUES (1), (2)"); err != nil {
			t.Fatal(err)
		}
	}
	channels, err := channel.Parse(strings.NewReader("channels:\n  a:\n    table: " + first + "\n    columns: [id]\n  b:\n    table: " + second + "\n    columns: [id]\n"))
	if err != nil {
		t.Fatal(err)
	}
	keyed := channel.Table{PK: []string{"id"}, ReplicaIdentity: "default", Types: map[string]string{"id": "int4"}}
	if channels, err = channels.WithTables(map[string]channel.Table{"public." + first: keyed, "public." + second: keyed}); err != nil {
		t.Fatal(err)
	}
	pool, err := NewPool(dsn, 1)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	watch, err := pgx.Connect(ctx, dsn) // the pool's connection is reading
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = watch.Close(context.Background()) }()

	// Once the first channel's rows are read, the snapshot is taken and the
	// second table not yet read: truncate it then, and wait until the
	// truncate has either committed or is waiting for a lock.
	truncated := make(chan error, 1)
	var waitErr error
	r := NewReader(pool, channels, 0)
	r.read = func(name string) {
		if name != "a" {
			return
		}
		go func() {
			_, err := admin.Exec(ctx, "TRUNCATE "+second)
			truncated <- err
		}()
		waitErr = errors.New("truncate neither committed nor waited within 5s")
		for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
			select {
			case err := <-truncated:
				truncated <- err
				waitErr = nil
				return
			default:
			}
			var waiting bool
			if waitErr = watch.QueryRow(ctx, `SELECT EXISTS (SELECT FROM pg_stat_activity
				WHERE query = $1 AND wait_event_type = 'Lock')`, "TRUNCATE "+second).Scan(&waiting); waitErr != nil || waiting {
				return
			}
		}
	}
	read := map[string]int{}
	_, err = r.Read(ctx, channel.Request{"a": nil, "b": nil}, func(rs Rows) error {
		read[rs.Channel] += len(rs.Rows)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if waitErr != nil {
		t.Fatal(waitErr)
	}
	if err := <-truncated; err != nil {
		t.Fatalf("truncate: %v", err)
	}
	if read["a"] != 2 || read["b"] != 2 {
		t.Errorf("read %v, want 2 rows of each table as of the snapshot", read)
	}
}

// readerFixture returns a pool of one connection, a connection of its
// own, and channels a and b of two new tables of n rows each, keyed by id.
func readerFixture(t *testing.T, n int) (*pgxpool.Pool, *pgx.Conn, *channel.Set, [2]string) {
	t.Helper()
	dsn := os.Getenv("PGCURRENT_TEST_DB")
	if dsn == "" {
		t.Skip("PGCURRENT_TEST_DB not set; skipping integration test")
	}
	stamp := time.Now().UnixNano()
	tables := [2]string{fmt.Sprintf("reader_a_%d", stamp), fmt.Sprintf("reader_b_%d", stamp)}
	admin, err := pgx.Connect(t.Context(), dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if _, err := admin.Exec(context.Background(), "DROP TABLE IF EXISTS "+tables[0]+", "+tables[1]); err != nil {
			t.Errorf("drop tables: %v", err)
		}
		_ = admin.Close(context.Background())
	})
	keyed := channel.Table{PK: []string{"id"}, ReplicaIdentity: "default", Types: map[string]string{"id": "int4"}}
	known := map[string]channel.Table{}
	for _, name := range tables {
		if _, err := admin.Exec(t.Context(), fmt.Sprintf(
			"CREATE TABLE %s (id int PRIMARY KEY); INSERT INTO %[1]s SELECT generate_series(1, %d)", name, n)); err != nil {
			t.Fatal(err)
		}
		known["public."+name] = keyed
	}
	channels, err := channel.Parse(strings.NewReader("channels:\n  a:\n    table: " + tables[0] + "\n    columns: [id]\n  b:\n    table: " + tables[1] + "\n    columns: [id]\n"))
	if err != nil {
		t.Fatal(err)
	}
	if channels, err = channels.WithTables(known); err != nil {
		t.Fatal(err)
	}
	pool, err := NewPool(dsn, 1)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	return pool, admin, channels, tables
}

// TestReaderEndsBeforeEmit checks that a Reader passes rows on only once
// its transaction has ended: a client that takes them slowly holds neither
// a connection nor a lock on the tables.
func TestReaderEndsBeforeEmit(t *testing.T) {
	pool, admin, channels, tables := readerFixture(t, chunkRows+1)
	ctx := t.Context()

	emitted := 0
	_, err := NewReader(pool, channels, 0).Read(ctx, channel.Request{"a": nil, "b": nil}, func(rs Rows) error {
		emitted += len(rs.Rows)
		if emitted > len(rs.Rows) {
			return nil // checked once, at the first chunk
		}
		acquireCtx, cancel := context.WithTimeout(ctx, time.Second)
		defer cancel()
		conn, err := pool.Acquire(acquireCtx) // its only connection
		if err != nil {
			return fmt.Errorf("the pool's connection is still in use: %w", err)
		}
		conn.Release()
		tx, err := admin.Begin(ctx)
		if err != nil {
			return err
		}
		defer func() { _ = tx.Rollback(context.Background()) }()
		if _, err := tx.Exec(ctx, "LOCK TABLE "+tables[0]+", "+tables[1]+" IN ACCESS EXCLUSIVE MODE NOWAIT"); err != nil {
			return fmt.Errorf("the tables are still locked: %w", err)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if want := 2 * (chunkRows + 1); emitted != want {
		t.Errorf("passed on %d rows, want %d", emitted, want)
	}
}

// TestReaderMaxRows checks that a Reader reads up to its limit of rows of
// each channel, and for a channel with more, passes on none and says
// which.
func TestReaderMaxRows(t *testing.T) {
	pool, _, channels, _ := readerFixture(t, 5)
	ctx := t.Context()
	req := channel.Request{"a": nil, "b": nil}

	emitted := 0
	count := func(rs Rows) error { emitted += len(rs.Rows); return nil }
	if _, err := NewReader(pool, channels, 5).Read(ctx, req, count); err != nil {
		t.Fatalf("at the limit: %v", err)
	}
	if emitted != 10 {
		t.Errorf("at the limit: passed on %d rows, want 10", emitted)
	}

	emitted = 0
	_, err := NewReader(pool, channels, 4).Read(ctx, req, count)
	var tooMany *TooManyRowsError
	if !errors.As(err, &tooMany) || tooMany.Channel != "a" || tooMany.Limit != 4 {
		t.Fatalf("over the limit: err %v, want too many rows of channel a, limit 4", err)
	}
	if emitted != 0 {
		t.Errorf("over the limit: passed on %d rows, want none", emitted)
	}
	// The connection went back to the pool.
	acquireCtx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	conn, err := pool.Acquire(acquireCtx)
	if err != nil {
		t.Fatalf("the pool's connection is still in use: %v", err)
	}
	conn.Release()
}
