package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"math"
	"net"
	"net/http"
	"net/http/httptrace"
	"net/url"
	"os"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"pgregory.net/rapid"

	"github.com/gnana997/pgcurrent/internal/channel"
)

// TestHandoffProperty checks, for random histories, that every client ends
// up with exactly the rows it may see, and that no event ever repeats or
// skips a change: while writers commit, hold transactions open across
// snapshots and roll them back, move rows between users, change keys and
// truncate, clients connect, and reconnect as browsers do, and pgcurrent
// stops, cleanly or as if it crashed, and starts again from its slot, and
// its replication connection is lost, and reconnects.
//
// Each run of the property works on rows of its own run number, which
// every channel filters by, so runs share one server. make handoff-test
// runs it over many more histories than go test does.
func TestHandoffProperty(t *testing.T) {
	dsn := os.Getenv("PGCURRENT_TEST_DB")
	if dsn == "" {
		t.Skip("PGCURRENT_TEST_DB not set; skipping integration test")
	}
	env := startHandoff(t, dsn)
	rapid.Check(t, env.check)
	t.Logf("reconnections with an ID: %d resumed, %d started over",
		env.reconnected.resumed.Load(), env.reconnected.startedOver.Load())
	t.Logf("pgcurrent stopped %d times (%d closing connections still open) and crashed %d times; reconnections after: %d resumed, %d started over",
		env.stops.Load(), env.log.closedLate.Load(), env.crashes.Load(), env.afterRestart.resumed.Load(), env.afterRestart.startedOver.Load())
	t.Logf("replication connection lost %d times, and resumed %d times; the history changed %d times, and clients started over %d times",
		env.log.lost.Load(), env.log.resumed.Load(), env.log.broken.Load(), env.log.restarted.Load())
	t.Logf("clients that fell behind: %d caught up, %d started over, %d had their stream ended",
		env.log.caughtUp.Load(), env.log.startedOver.Load(), env.ended.Load())
}

var owners = []string{"alice", "bob", "carol"}

// bigValue is a value large enough to be stored out of line (TOASTed), so
// that updates that do not change it leave it out.
const bigValue = "(SELECT string_agg(md5(random()::text), '') FROM generate_series(1, 200))"

// handoff is the server, and the table it serves, that the property runs
// against.
type handoff struct {
	dsn, table string
	opts       options
	writer     *pgx.Conn    // commits transactions at once
	holders    [2]*pgx.Conn // hold transactions open
	runs       atomic.Int64
	ids        atomic.Int64

	// The server, while it runs. Only the history's goroutine starts and
	// stops it.
	addr, url string         // kept across restarts
	ln        *gatedListener // the server's, to pause its writes to a client
	cancel    context.CancelFunc
	served    chan error // nil while the server is stopped

	// Times the server stopped cleanly, and crashed. Clients compare
	// their sum to tell whether a restart ended their stream.
	stops, crashes atomic.Int64
	// Connections made with a Last-Event-ID, to the server that sent it,
	// or to one started since.
	reconnected, afterRestart resumes
	// Streams the server ended, and that the client reopened, other than
	// by stopping.
	ended atomic.Int64
	log   logBuffer // the server's log, for failure messages
	steps []string  // what the current run did, for failure messages
}

// resumes counts connections made with a Last-Event-ID: those that
// resumed, and those that started over with a snapshot.
type resumes struct {
	resumed, startedOver atomic.Int64
}

// restarts returns how many times the server has stopped.
func (h *handoff) restarts() int64 {
	return h.stops.Load() + h.crashes.Load()
}

// logBuffer collects log lines.
type logBuffer struct {
	mu    sync.Mutex
	lines []string
	// Clients that fell behind, and caught up or started over, and that
	// started over in a new history.
	caughtUp, startedOver, restarted atomic.Int64
	// Times replication started, and stops that closed connections still
	// open.
	streaming, closedLate atomic.Int64
	// Times the replication connection was lost, streaming resumed, and
	// the history changed.
	lost, resumed, broken atomic.Int64
}

func (b *logBuffer) Write(p []byte) (int, error) {
	if bytes.Contains(p, []byte("replication connection lost")) {
		b.lost.Add(1)
	}
	if bytes.Contains(p, []byte("streaming resumed")) {
		b.resumed.Add(1)
	}
	if bytes.Contains(p, []byte("history may have changed")) {
		b.broken.Add(1)
	}
	if bytes.Contains(p, []byte("streaming started")) {
		b.streaming.Add(1)
	}
	if bytes.Contains(p, []byte("closing connections still open")) {
		b.closedLate.Add(1)
	}
	if bytes.Contains(p, []byte("fell behind: catching up")) {
		b.caughtUp.Add(1)
	}
	if bytes.Contains(p, []byte("starting over")) {
		b.startedOver.Add(1)
	}
	if bytes.Contains(p, []byte("history changed: the client starts over")) {
		b.restarted.Add(1)
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	b.lines = append(b.lines, strings.TrimSuffix(string(p), "\n"))
	return len(p), nil
}

// take returns the lines written since the last take, and forgets them.
func (b *logBuffer) take() []string {
	b.mu.Lock()
	defer b.mu.Unlock()
	lines := b.lines
	b.lines = nil
	return lines
}

// step records what the run does.
func (h *handoff) step(format string, args ...any) {
	h.steps = append(h.steps, fmt.Sprintf(format, args...))
}

func startHandoff(t *testing.T, dsn string) *handoff {
	ctx := t.Context()
	h := &handoff{dsn: dsn, table: fmt.Sprintf("handoff_test_%d", time.Now().UnixNano())}
	connect := func() *pgx.Conn {
		conn, err := pgx.Connect(ctx, dsn)
		if err != nil {
			t.Fatalf("connect: %v", err)
		}
		t.Cleanup(func() { _ = conn.Close(context.Background()) })
		return conn
	}
	h.writer = connect()
	h.holders = [2]*pgx.Conn{connect(), connect()}

	for _, stmt := range []string{
		"CREATE TABLE " + h.table + " (run int, id int, owner text NOT NULL, val int8 NOT NULL, big text, PRIMARY KEY (run, id))",
		"ALTER TABLE " + h.table + " REPLICA IDENTITY FULL",
		"CREATE PUBLICATION " + h.table + " FOR TABLE " + h.table,
	} {
		if _, err := h.writer.Exec(ctx, stmt); err != nil {
			t.Fatalf("%s: %v", stmt, err)
		}
	}
	t.Cleanup(func() {
		for _, stmt := range []string{"DROP PUBLICATION " + h.table, "DROP TABLE " + h.table} {
			if _, err := h.writer.Exec(context.Background(), stmt); err != nil {
				t.Errorf("%s: %v", stmt, err)
			}
		}
	})

	channels, err := channel.Parse(strings.NewReader(`
channels:
  mine:
    table: ` + h.table + `
    columns: [run, id, owner, val, big]
    filter:
      run: { claim: run }
      owner: { claim: sub }
  all:
    table: ` + h.table + `
    columns: [run, id, val]
    filter:
      run: { claim: run }
`))
	if err != nil {
		t.Fatal(err)
	}
	if channels, err = checkChannels(ctx, dsn, h.table, channels); err != nil {
		t.Fatal(err)
	}

	h.opts = options{
		dbURL:       dsn,
		publication: h.table,
		slot:        h.table, // permanent, so that a restarted server resumes
		// Few, so that clients that reconnect both resume and, once
		// what they missed is no longer kept, start over.
		resumeTransactions: 2,
		subscriberBuffer:   1,
		// Short, as a client that does not read holds up a clean stop
		// until then.
		shutdownTimeout: 200 * time.Millisecond,
		// Short, as the rows each client should hold are checked once it
		// has reconnected.
		reconnectMin: 10 * time.Millisecond,
		reconnectMax: 50 * time.Millisecond,
		channels:     channels,
		authenticate: claimsFromHeaders,
	}
	h.addr = "127.0.0.1:0"
	h.start(t)
	t.Cleanup(func() {
		if h.served != nil {
			if err := h.stop(false); err != nil {
				t.Error(err)
			}
		}
		h.dropSlot(t)
	})

	// Rows committed before the replication slot exists are never
	// streamed: wait until a change arrives.
	probe := h.connect(t, 0, "alice", []string{"all"})
	defer probe.close()
	for start := time.Now(); !probe.sawChange(); time.Sleep(100 * time.Millisecond) {
		if _, err := h.writer.Exec(ctx, "INSERT INTO "+h.table+" VALUES (0, $1, 'alice', 0)", h.ids.Add(1)); err != nil {
			t.Fatal(err)
		}
		if time.Since(start) > 15*time.Second {
			t.Fatal("no change streamed within 15s")
		}
	}
	return h
}

// start starts the server, on the address it had before, if any, and
// waits until it streams changes.
func (h *handoff) start(t tb) {
	t.Helper()
	// The port is free once the server before has stopped, but a client
	// may for a moment hold it as it connects to itself, which Dial then
	// retries.
	var ln net.Listener
	var err error
	for start := time.Now(); ; time.Sleep(10 * time.Millisecond) {
		if ln, err = net.Listen("tcp", h.addr); err == nil || time.Since(start) > 5*time.Second {
			break
		}
	}
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	if h.url == "" { // clients read it
		h.addr = ln.Addr().String()
		h.url = "http://" + h.addr + "/events"
	}
	h.ln = &gatedListener{Listener: ln, conns: map[string]*gatedConn{}}

	streaming := h.log.streaming.Load()
	ctx, cancel := context.WithCancel(context.Background())
	served := make(chan error, 1)
	logger := slog.New(slog.NewTextHandler(&h.log, &slog.HandlerOptions{Level: slog.LevelDebug}))
	go func() { served <- serve(ctx, logger, h.ln, nil, h.opts) }()
	for start := time.Now(); h.log.streaming.Load() == streaming; {
		select {
		case err := <-served:
			cancel()
			t.Fatalf("serve: %v", err)
		case <-time.After(10 * time.Millisecond):
		}
		if time.Since(start) > 15*time.Second {
			cancel()
			<-served
			t.Fatalf("not streaming within 15s")
		}
	}
	h.cancel, h.served = cancel, served
}

// stop stops the server. If crash, it stops as if its process had died:
// every client's connection is cut, without the events a server sends as
// it stops, and so is its replication connection, before it reports the
// position it has reached.
func (h *handoff) stop(crash bool) error {
	served := h.served
	h.served = nil
	defer h.cancel()
	if !crash {
		h.stops.Add(1)
		h.cancel()
		if err := <-served; !errors.Is(err, context.Canceled) {
			return fmt.Errorf("serve: %v", err)
		}
		return nil
	}

	h.crashes.Add(1)
	h.ln.cut()
	// Stopped while it waits to reconnect, it has no connection to report
	// its position on. (If it reconnects first, it stops cleanly instead:
	// the history is no less valid.)
	lost := h.log.lost.Load()
	if err := h.endReplication(); err != nil {
		return err
	}
	for start := time.Now(); h.log.lost.Load() == lost; time.Sleep(time.Millisecond) {
		if time.Since(start) > 15*time.Second {
			return errors.New("the replication connection was not lost within 15s of its server process ending")
		}
	}
	h.cancel()
	if err := <-served; !errors.Is(err, context.Canceled) {
		return fmt.Errorf("serve: %v", err)
	}
	return nil
}

// endReplication ends the server process streaming from the server's slot,
// and so its replication connection, once there is one: the server may
// still be reconnecting after the last time.
func (h *handoff) endReplication() error {
	for start := time.Now(); ; time.Sleep(10 * time.Millisecond) {
		var ended bool
		err := h.writer.QueryRow(context.Background(),
			"SELECT pg_terminate_backend(active_pid) FROM pg_replication_slots WHERE slot_name = $1 AND active",
			h.table).Scan(&ended)
		switch {
		case err == nil && ended:
			return nil
		case err != nil && !errors.Is(err, pgx.ErrNoRows):
			return fmt.Errorf("end the slot's server process: %v", err)
		case time.Since(start) > 15*time.Second:
			return errors.New("no server process streams from the slot")
		}
	}
}

// breakHistory ends the server's replication connection and drops its
// slot before it reconnects, as a failover to a server without the slot
// would: what is committed until it has a new one is lost to the stream.
// It returns once the server streams again, with a new slot, so that one
// started later need not create it. Creating a slot waits for every
// transaction in progress, so it does nothing if holding, or unless the
// server is streaming, and reports whether it broke the history.
func (h *handoff) breakHistory(holding bool) (bool, error) {
	if holding {
		return false, nil
	}
	broken, resumed := h.log.broken.Load(), h.log.resumed.Load()
	dropped, err := h.dropStreamingSlot()
	if !dropped || err != nil {
		return false, err
	}
	for start := time.Now(); h.log.broken.Load() == broken || h.log.resumed.Load() == resumed; time.Sleep(time.Millisecond) {
		if time.Since(start) > 15*time.Second {
			return false, errors.New("not streaming again within 15s after the slot was lost")
		}
	}
	return true, nil
}

// dropStreamingSlot ends the server's replication connection and drops
// its slot, if the server is streaming from it, and reports whether it
// did.
func (h *handoff) dropStreamingSlot() (bool, error) {
	for start, ended := time.Now(), false; ; time.Sleep(time.Millisecond) {
		var active, streaming bool
		var pid int
		err := h.writer.QueryRow(context.Background(), `
			SELECT s.active, coalesce(s.active_pid, 0), coalesce(r.state IN ('streaming', 'catchup'), false)
			FROM pg_replication_slots s LEFT JOIN pg_stat_replication r ON r.pid = s.active_pid
			WHERE s.slot_name = $1`, h.table).Scan(&active, &pid, &streaming)
		switch {
		case errors.Is(err, pgx.ErrNoRows):
			return ended, nil // dropped, or not there to begin with
		case err != nil:
			return false, fmt.Errorf("look up the slot: %v", err)
		case !ended && !streaming:
			return false, nil
		case time.Since(start) > 15*time.Second:
			return false, errors.New("the slot could not be dropped within 15s")
		case active:
			// Once more if the server reconnected first.
			if _, err := h.writer.Exec(context.Background(), "SELECT pg_terminate_backend($1)", pid); err != nil {
				return false, fmt.Errorf("end the slot's server process: %v", err)
			}
			ended = true
		default:
			_, err := h.writer.Exec(context.Background(), "SELECT pg_drop_replication_slot($1)", h.table)
			if err != nil && !isObjectInUse(err) {
				return false, fmt.Errorf("drop the slot: %v", err)
			}
		}
	}
}

// isObjectInUse reports whether err is Postgres refusing to drop a slot a
// server process still streams from.
func isObjectInUse(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == "55006"
}

// dropSlot drops the server's slot, once its server process has let it go.
func (h *handoff) dropSlot(t *testing.T) {
	ctx := context.Background()
	for start := time.Now(); time.Since(start) < 10*time.Second; time.Sleep(100 * time.Millisecond) {
		var n int
		if err := h.writer.QueryRow(ctx, "SELECT count(*) FROM pg_replication_slots WHERE slot_name = $1", h.table).Scan(&n); err == nil && n == 0 {
			return
		}
		_, _ = h.writer.Exec(ctx, "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name = $1 AND NOT active", h.table)
	}
	t.Errorf("cannot drop slot %q", h.table)
}

// claimsFromHeaders authenticates test clients by the claims they state.
func claimsFromHeaders(r *http.Request) (channel.Claims, time.Time, error) {
	run, err := strconv.Atoi(r.Header.Get("X-Test-Run"))
	if err != nil {
		return nil, time.Time{}, err
	}
	return channel.Claims{"sub": r.Header.Get("X-Test-Sub"), "run": run}, time.Time{}, nil
}

// held is a transaction held open, and the rows it has inserted, by ID,
// with their owners.
type held struct {
	tx   pgx.Tx
	rows map[int]string
}

// check runs one random history, then checks every client's rows.
func (h *handoff) check(rt *rapid.T) {
	ctx := context.Background()
	run := int(h.runs.Add(1))
	h.steps = nil
	h.log.take()
	rows := map[int]string{} // the run's committed rows: ID → owner
	var clients []*client
	var holds [2]*held
	defer func() {
		for _, c := range clients {
			c.close()
		}
		for _, hd := range holds {
			if hd != nil {
				_ = hd.tx.Rollback(ctx)
			}
		}
		if _, err := h.writer.Exec(ctx, "DELETE FROM "+h.table+" WHERE run = $1", run); err != nil {
			rt.Errorf("delete the run's rows: %v", err)
		}
		if h.served == nil { // the run failed while the server was stopped
			h.start(rt)
		}
	}()

	exec := func(q pgx.Tx, sql string, args ...any) {
		if _, err := q.Exec(ctx, sql, args...); err != nil {
			rt.Fatalf("%s: %v", sql, err)
		}
	}
	insertSQL := func(big bool) string {
		value := "NULL"
		if big {
			value = bigValue
		}
		return "INSERT INTO " + h.table + " VALUES ($1, $2, $3, $4, " + value + ")"
	}
	ids := func(m map[int]string) []int { return slices.Sorted(maps.Keys(m)) }
	xid := func(q pgx.Tx) string {
		var id string
		if err := q.QueryRow(ctx, "SELECT txid_current()::text").Scan(&id); err != nil {
			rt.Fatal(err)
		}
		return id
	}

	for range rapid.IntRange(0, 5).Draw(rt, "initial rows") {
		id := int(h.ids.Add(1))
		owner := rapid.SampledFrom(owners).Draw(rt, "owner")
		if _, err := h.writer.Exec(ctx, insertSQL(rapid.Bool().Draw(rt, "big")), run, id, owner, 1); err != nil {
			rt.Fatal(err)
		}
		rows[id] = owner
		h.step("insert %d for %s, committed", id, owner)
	}

	steps := rapid.IntRange(1, 30).Draw(rt, "steps")
	for range steps {
		switch rapid.IntRange(0, 12).Draw(rt, "action") {
		case 0, 1: // a client connects
			if len(clients) < 4 {
				chans := rapid.SliceOfNDistinct(rapid.SampledFrom([]string{"mine", "all"}), 1, 2, rapid.ID[string]).Draw(rt, "channels")
				clients = append(clients, h.connect(rt, run, rapid.SampledFrom(owners).Draw(rt, "sub"), chans))
				h.step("client %d connects", len(clients)-1)
			}
		case 2: // a client's connection drops, and it reconnects
			if len(clients) > 0 {
				i := rapid.IntRange(0, len(clients)-1).Draw(rt, "client")
				clients[i].reconnect(rt)
				h.step("client %d reconnects", i)
			}
		case 3, 4, 5: // a transaction commits at once
			tx, err := h.writer.Begin(ctx)
			if err != nil {
				rt.Fatal(err)
			}
			// After a failure, the next run needs the connection back.
			// Once committed, this does nothing.
			defer func() { _ = tx.Rollback(ctx) }()
			after := maps.Clone(rows)
			for range rapid.IntRange(1, 3).Draw(rt, "changes") {
				op := rapid.IntRange(0, 4).Draw(rt, "op")
				if len(after) == 0 {
					op = 0
				}
				switch op {
				case 0: // with room for the increments below
					id := int(h.ids.Add(1))
					owner := rapid.SampledFrom(owners).Draw(rt, "owner")
					exec(tx, insertSQL(rapid.Bool().Draw(rt, "big")), run, id, owner, rapid.Int64Range(math.MinInt64, math.MaxInt64-100).Draw(rt, "val"))
					after[id] = owner
				case 1: // leaves big unchanged
					id := rapid.SampledFrom(ids(after)).Draw(rt, "id")
					exec(tx, "UPDATE "+h.table+" SET val = val + 1 WHERE run = $1 AND id = $2", run, id)
				case 2: // moves the row to another user
					id := rapid.SampledFrom(ids(after)).Draw(rt, "id")
					owner := rapid.SampledFrom(owners).Draw(rt, "owner")
					exec(tx, "UPDATE "+h.table+" SET owner = $3 WHERE run = $1 AND id = $2", run, id, owner)
					after[id] = owner
				case 3: // changes the key
					id := rapid.SampledFrom(ids(after)).Draw(rt, "id")
					to := int(h.ids.Add(1))
					exec(tx, "UPDATE "+h.table+" SET id = $3 WHERE run = $1 AND id = $2", run, id, to)
					after[to] = after[id]
					delete(after, id)
				case 4:
					id := rapid.SampledFrom(ids(after)).Draw(rt, "id")
					exec(tx, "DELETE FROM "+h.table+" WHERE run = $1 AND id = $2", run, id)
					delete(after, id)
				}
			}
			h.step("transaction %s: %v", xid(tx), ids(after))
			if err := tx.Commit(ctx); err != nil {
				rt.Fatal(err)
			}
			h.step("committed")
			rows = after
		case 6, 7: // a transaction is held open, across what follows
			w := rapid.IntRange(0, 1).Draw(rt, "holder")
			if holds[w] == nil {
				tx, err := h.holders[w].Begin(ctx)
				if err != nil {
					rt.Fatal(err)
				}
				holds[w] = &held{tx: tx, rows: map[int]string{}}
				h.step("holder %d begins", w)
			}
			hd := holds[w]
			// Only its own rows: rows others write would block them.
			if len(hd.rows) > 0 && rapid.Bool().Draw(rt, "update own row") {
				id := rapid.SampledFrom(ids(hd.rows)).Draw(rt, "id")
				owner := rapid.SampledFrom(owners).Draw(rt, "owner")
				exec(hd.tx, "UPDATE "+h.table+" SET owner = $3, val = val + 1 WHERE run = $1 AND id = $2", run, id, owner)
				hd.rows[id] = owner
				h.step("holder %d (%s) updates %d", w, xid(hd.tx), id)
			} else {
				id := int(h.ids.Add(1))
				owner := rapid.SampledFrom(owners).Draw(rt, "owner")
				exec(hd.tx, insertSQL(rapid.Bool().Draw(rt, "big")), run, id, owner, 1)
				hd.rows[id] = owner
				h.step("holder %d (%s) inserts %d", w, xid(hd.tx), id)
			}
		case 8: // a held transaction ends
			w := rapid.IntRange(0, 1).Draw(rt, "holder")
			if hd := holds[w]; hd != nil {
				holds[w] = nil
				if rapid.Bool().Draw(rt, "commit") {
					if err := hd.tx.Commit(ctx); err != nil {
						rt.Fatal(err)
					}
					maps.Copy(rows, hd.rows)
					h.step("holder %d commits", w)
				} else if err := hd.tx.Rollback(ctx); err != nil {
					rt.Fatal(err)
				} else {
					h.step("holder %d rolls back", w)
				}
			}
		case 9: // the table is truncated; it waits for no held transaction
			if holds[0] == nil && holds[1] == nil && rapid.IntRange(0, 3).Draw(rt, "truncate") == 0 {
				// Nor for a client that does not read its snapshot, which
				// holds the snapshot's lock until its write times out.
				for _, c := range clients {
					c.pause(false)
				}
				if _, err := h.writer.Exec(ctx, "TRUNCATE "+h.table); err != nil {
					rt.Fatal(err)
				}
				rows = map[int]string{}
				h.step("truncate")
			}
		case 10: // time passes
			time.Sleep(time.Duration(rapid.IntRange(0, 20).Draw(rt, "ms")) * time.Millisecond)
		case 11: // a client stops reading, and may fall behind, or reads again
			if len(clients) > 0 {
				i := rapid.IntRange(0, len(clients)-1).Draw(rt, "client")
				clients[i].pause(clients[i].paused == nil)
				h.step("client %d paused: %t", i, clients[i].paused != nil)
			}
		case 12: // pgcurrent stops, or loses its replication connection, while what follows goes on, or starts again
			if h.served == nil {
				h.start(rt)
				h.step("pgcurrent starts")
			} else if rapid.IntRange(0, 2).Draw(rt, "stop") == 0 {
				switch rapid.IntRange(0, 3).Draw(rt, "interruption") {
				case 0:
					// pgcurrent keeps running, and reconnects, while
					// what follows goes on.
					if err := h.endReplication(); err != nil {
						rt.Fatal(err)
					}
					h.step("the replication connection is lost")
					continue
				case 1:
					// Likewise, but every client starts over. Not while a
					// transaction is held: a new slot waits for it.
					broke, err := h.breakHistory(holds != [2]*held{})
					if err != nil {
						rt.Fatal(err)
					}
					h.step("the slot is lost with the replication connection: %t", broke)
					continue
				}
				crash := rapid.Bool().Draw(rt, "crash")
				if err := h.stop(crash); err != nil {
					rt.Fatal(err)
				}
				h.step("pgcurrent stops, crashing: %t", crash)
			}
		}
	}
	if h.served == nil {
		h.start(rt)
		h.step("pgcurrent starts")
	}
	for w, hd := range holds {
		if hd != nil {
			holds[w] = nil
			if err := hd.tx.Commit(ctx); err != nil {
				rt.Fatal(err)
			}
			maps.Copy(rows, hd.rows)
			h.step("holder %d commits", w)
		}
	}

	for _, c := range clients {
		c.pause(false)
	}
	for i, c := range clients {
		want := h.expected(rt, c)
		if err := c.converge(want, 10*time.Second); err != nil {
			var logs []string
			for _, line := range h.log.take() {
				if strings.Contains(line, "remote=") {
					logs = append(logs, line)
				}
			}
			rt.Fatalf("client %d (%s, %v): %v\n  steps:\n    %s\n  server:\n    %s", i, c.sub, c.channels, err,
				strings.Join(h.steps, "\n    "), strings.Join(logs, "\n    "))
		}
	}
}

// expected returns the rows c may see now, as it keeps them.
func (h *handoff) expected(rt *rapid.T, c *client) map[string]map[string]map[string]any {
	want := map[string]map[string]map[string]any{}
	for _, ch := range c.channels {
		sql := "SELECT run, id, val::text, owner, big FROM " + h.table + " WHERE run = $1"
		args := []any{c.run}
		if ch == "mine" {
			sql += " AND owner = $2"
			args = append(args, c.sub)
		}
		rows, err := h.writer.Query(context.Background(), sql, args...)
		if err != nil {
			rt.Fatal(err)
		}
		want[ch] = map[string]map[string]any{}
		for rows.Next() {
			var run, id int
			var val, owner string
			var big *string
			if err := rows.Scan(&run, &id, &val, &owner, &big); err != nil {
				rt.Fatal(err)
			}
			row := map[string]any{"run": strconv.Itoa(run), "id": strconv.Itoa(id), "val": val}
			if ch == "mine" {
				row["owner"] = owner
				row["big"] = nil
				if big != nil {
					row["big"] = *big
				}
			}
			want[ch][fmt.Sprintf(`{"id":%d,"run":%d}`, id, run)] = row
		}
		if err := rows.Err(); err != nil {
			rt.Fatal(err)
		}
	}
	return want
}

// client is a subscriber that keeps the rows of its channels as events
// arrive, as a browser application would, and records every event that
// does not fit them: one that repeats a change it has, or follows one it
// never received.
type client struct {
	h        *handoff
	sub      string
	run      int
	channels []string

	// paused is the server's connection to the client while the client
	// does not read. Only the history's goroutine pauses and resumes it.
	paused *gatedConn
	local  string // the address of the client's connection
	// The server's restarts when the client last connected.
	restarts int64
	// Its own, as a browser's: connections it keeps open between streams
	// are never another client's, which pausing this one would block.
	http *http.Client

	mu         sync.Mutex
	rows       map[string]map[string]map[string]any // by channel, then key
	lastID     string                               // as EventSource keeps it
	changes    int                                  // insert, update and delete events received
	violations []string
	history    []string // every event, for failure messages
	cancel     context.CancelFunc
	done       chan struct{}
}

type tb interface {
	Helper()
	Fatalf(format string, args ...any)
}

func (h *handoff) connect(t tb, run int, sub string, channels []string) *client {
	c := &client{h: h, sub: sub, run: run, channels: channels, rows: map[string]map[string]map[string]any{},
		http: &http.Client{Transport: &http.Transport{}}}
	c.open(t)
	return c
}

// open opens a stream, sending the ID of the last event received, as
// EventSource does when it reconnects. While the server is stopped, it
// keeps trying, as EventSource does.
func (c *client) open(t tb) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	resp, resumes, err := c.dial(ctx)
	if err != nil && c.h.served != nil {
		cancel()
		t.Fatalf("%v", err)
	}
	c.cancel = cancel
	c.done = make(chan struct{})
	go func() {
		defer close(c.done)
		for {
			if err == nil {
				c.read(bufio.NewReader(resp.Body), resumes)
				_ = resp.Body.Close()
				if ctx.Err() != nil {
					return
				}
				// The server ended the stream: reconnect, as EventSource
				// does.
				c.mu.Lock()
				restarted := c.restarts != c.h.restarts()
				c.mu.Unlock()
				if !restarted {
					c.h.ended.Add(1)
				}
			} else if ctx.Err() != nil {
				return
			}
			time.Sleep(10 * time.Millisecond)
			resp, resumes, err = c.dial(ctx)
		}
	}()
}

// dial opens a stream. If it sent an ID to resume from, it returns where
// to count whether the stream resumed.
func (c *client) dial(ctx context.Context) (*http.Response, *resumes, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.h.url+"?channels="+url.QueryEscape(strings.Join(c.channels, ",")), nil)
	if err != nil {
		return nil, nil, err
	}
	req.Header.Set("X-Test-Sub", c.sub)
	req.Header.Set("X-Test-Run", strconv.Itoa(c.run))
	lastID := c.lastEventID()
	if lastID != "" {
		req.Header.Set("Last-Event-ID", lastID)
	}
	var local string
	req = req.WithContext(httptrace.WithClientTrace(ctx, &httptrace.ClientTrace{
		GotConn: func(info httptrace.GotConnInfo) { local = info.Conn.LocalAddr().String() },
	}))
	restarts := c.h.restarts()
	resp, err := c.http.Do(req)
	if err != nil {
		return nil, nil, fmt.Errorf("GET: %w", err)
	}
	if resp.StatusCode != http.StatusOK {
		_ = resp.Body.Close()
		return nil, nil, fmt.Errorf("GET: %s", resp.Status)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	var counts *resumes
	switch {
	case lastID == "":
	case restarts != c.restarts:
		counts = &c.h.afterRestart
	default:
		counts = &c.h.reconnected
	}
	c.local, c.restarts = local, restarts
	c.history = append(c.history, "connected from "+local+", Last-Event-ID "+lastID)
	return resp, counts, nil
}

// pause stops the client reading, as a busy browser does, or has it read
// again. A client that does not read blocks the server's writes to it once
// the socket buffers are full; the server's writes block at once instead.
func (c *client) pause(stop bool) {
	if !stop && c.paused != nil {
		c.paused.gate(false)
		c.paused = nil
	}
	if stop && c.paused == nil {
		c.mu.Lock()
		local := c.local
		c.mu.Unlock()
		if conn := c.h.ln.conn(local); conn != nil {
			conn.gate(true)
			c.paused = conn
		}
	}
}

func (c *client) close() {
	c.pause(false) // or its reading goroutine never ends
	c.cancel()
	<-c.done
	c.http.CloseIdleConnections()
}

// reconnect drops the connection and opens a new one.
func (c *client) reconnect(t tb) {
	t.Helper()
	c.close()
	c.open(t)
}

func (c *client) sawChange() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.changes > 0
}

// read applies the stream's events until it ends. It keeps the last event
// ID as EventSource does: an id field sets it, even to empty, for the event
// and every later one without an id field, and it takes effect once the
// event is complete, even an event without data.
// If the client sent an ID, counts counts whether the stream resumed.
func (c *client) read(r *bufio.Reader, counts *resumes) {
	id := c.lastEventID()
	var name, data string
	var hasID, hasData bool
	for {
		line, err := r.ReadString('\n')
		if err != nil {
			return
		}
		line = strings.TrimSuffix(line, "\n")
		field, value, _ := strings.Cut(line, ":")
		value = strings.TrimPrefix(value, " ")
		switch {
		case line == "":
			if counts != nil {
				if name == "reset" && hasID && id == "" {
					counts.startedOver.Add(1)
				} else {
					counts.resumed.Add(1)
				}
				counts = nil
			}
			c.mu.Lock()
			c.lastID = id
			if !hasData && hasID {
				c.history = append(c.history, "id "+id)
			}
			c.mu.Unlock()
			if hasData {
				c.apply(id, hasID, name, data)
			}
			name, data, hasID, hasData = "", "", false, false
		case field == "": // a comment
		case field == "id":
			id, hasID = value, true
		case field == "event":
			name = value
		case field == "data":
			data, hasData = value, true
		}
	}
}

func (c *client) lastEventID() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.lastID
}

// event is the data of any event.
type event struct {
	Channel   string `json:"channel"`
	PK        map[string]any
	OldPK     map[string]any `json:"old_pk"`
	Row       map[string]any
	Unchanged []string
	Rows      []struct{ PK, Row map[string]any }
}

// apply applies one event. id is the client's last event ID once it is
// received, and hasID reports whether the event set it.
func (c *client) apply(id string, hasID bool, name, data string) {
	dec := json.NewDecoder(strings.NewReader(data))
	dec.UseNumber() // numbers compare as the text the server sent
	var ev event
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := dec.Decode(&ev); err != nil {
		c.violations = append(c.violations, fmt.Sprintf("%s event: %v", name, err))
		return
	}
	if !hasID {
		id = "-"
	} else if id == "" {
		id = "(cleared)"
	}
	if name == "insert" || name == "update" || name == "delete" {
		c.changes++
	}
	switch {
	case name == "snapshot":
		var keys []string
		for _, r := range ev.Rows {
			keys = append(keys, key(r.PK))
		}
		c.history = append(c.history, fmt.Sprintf("%s %s %v", name, ev.Channel, keys))
	case ev.PK != nil:
		c.history = append(c.history, fmt.Sprintf("%s %s %s %s old %s", id, name, ev.Channel, key(ev.PK), key(ev.OldPK)))
	default:
		c.history = append(c.history, fmt.Sprintf("%s %s %s", id, name, ev.Channel))
	}
	rows := c.rows[ev.Channel]
	if rows == nil {
		rows = map[string]map[string]any{}
		c.rows[ev.Channel] = rows
	}
	fail := func(format string, args ...any) {
		c.violations = append(c.violations, fmt.Sprintf("%s %s on %s: ", name, id, ev.Channel)+fmt.Sprintf(format, args...))
	}
	switch name {
	case "reset":
		clear(rows)
	case "snapshot":
		for _, r := range ev.Rows {
			k := key(r.PK)
			if _, ok := rows[k]; ok {
				fail("row %s already present", k)
			}
			rows[k] = text(r.Row)
		}
	case "snapshot-end":
	case "insert":
		k := key(ev.PK)
		if _, ok := rows[k]; ok {
			fail("row %s already present", k)
		}
		if len(ev.Unchanged) > 0 {
			fail("row %s inserted without columns %v", k, ev.Unchanged)
		}
		rows[k] = text(ev.Row)
	case "update":
		before := key(ev.PK)
		if ev.OldPK != nil {
			before = key(ev.OldPK)
		}
		old, ok := rows[before]
		if !ok {
			fail("row %s is not present", before)
		}
		delete(rows, before)
		row := text(ev.Row)
		for _, col := range ev.Unchanged {
			row[col] = old[col]
		}
		if _, ok := rows[key(ev.PK)]; ok {
			fail("row %s already present", key(ev.PK))
		}
		rows[key(ev.PK)] = row
	case "delete":
		k := key(ev.PK)
		if _, ok := rows[k]; !ok {
			fail("row %s is not present", k)
		}
		delete(rows, k)
	default:
		fail("unknown event")
	}
}

// converge waits until c holds want, and reports any violation.
func (c *client) converge(want map[string]map[string]map[string]any, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	for {
		c.mu.Lock()
		violations := slices.Clone(c.violations)
		got := map[string]map[string]map[string]any{}
		for _, ch := range c.channels {
			got[ch] = maps.Clone(c.rows[ch])
			if got[ch] == nil {
				got[ch] = map[string]map[string]any{}
			}
		}
		c.mu.Unlock()
		if len(violations) > 0 {
			c.mu.Lock()
			history := strings.Join(c.history, "\n    ")
			c.mu.Unlock()
			return fmt.Errorf("events that do not fit the rows received:\n  %s\n  events:\n    %s", strings.Join(violations, "\n  "), history)
		}
		if reflect.DeepEqual(got, want) {
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("rows after %v:\n  got  %v\n  want %v", timeout, short(got), short(want))
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// key returns a primary key as text, the same for equal keys.
func key(pk map[string]any) string {
	data, _ := json.Marshal(pk) // map keys are sorted
	return string(data)
}

// text returns row with numbers as their text.
func text(row map[string]any) map[string]any {
	out := make(map[string]any, len(row))
	for k, v := range row {
		if n, ok := v.(json.Number); ok {
			v = n.String()
		}
		out[k] = v
	}
	return out
}

// short returns rows for a message, with long values cut.
func short(rows map[string]map[string]map[string]any) string {
	var b strings.Builder
	for _, ch := range slices.Sorted(maps.Keys(rows)) {
		fmt.Fprintf(&b, "%s:", ch)
		for _, k := range slices.Sorted(maps.Keys(rows[ch])) {
			r := maps.Clone(rows[ch][k])
			if s, ok := r["big"].(string); ok && len(s) > 8 {
				r["big"] = s[:8] + "…"
			}
			fmt.Fprintf(&b, " %s=%v", k, r)
		}
		b.WriteString("; ")
	}
	return b.String()
}

// gatedListener is a listener whose connections' writes can be blocked,
// as those to a client that does not read are, and cut, as those of a
// server that crashes are.
type gatedListener struct {
	net.Listener
	mu    sync.Mutex
	conns map[string]*gatedConn // by remote address
	cuts  bool                  // whether it cuts every connection
}

func (l *gatedListener) Accept() (net.Conn, error) {
	for {
		conn, err := l.Listener.Accept()
		if err != nil {
			return nil, err
		}
		l.mu.Lock()
		if l.cuts {
			l.mu.Unlock()
			_ = conn.Close()
			continue
		}
		g := &gatedConn{Conn: conn, l: l}
		l.conns[conn.RemoteAddr().String()] = g
		l.mu.Unlock()
		return g, nil
	}
}

// cut closes every connection, and every one accepted from now on, so that
// nothing more reaches the clients.
func (l *gatedListener) cut() {
	l.mu.Lock()
	l.cuts = true
	conns := slices.Collect(maps.Values(l.conns))
	l.mu.Unlock()
	for _, c := range conns {
		_ = c.Conn.Close()
		c.gate(false) // a blocked write then fails
	}
}

// conn returns the connection from addr, or nil if it is closed.
func (l *gatedListener) conn(addr string) *gatedConn {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.conns[addr]
}

// gatedConn is a connection whose writes block while its gate is shut, or
// until their deadline, as a socket's writes do while its buffers are full.
type gatedConn struct {
	net.Conn
	l        *gatedListener
	mu       sync.Mutex
	opened   chan struct{} // nil while the gate is open
	deadline time.Time
}

func (c *gatedConn) Write(p []byte) (int, error) {
	c.mu.Lock()
	opened, deadline := c.opened, c.deadline
	c.mu.Unlock()
	if opened != nil {
		var expired <-chan time.Time
		if !deadline.IsZero() {
			timer := time.NewTimer(time.Until(deadline))
			defer timer.Stop()
			expired = timer.C
		}
		select {
		case <-opened:
		case <-expired:
			return 0, os.ErrDeadlineExceeded
		}
	}
	return c.Conn.Write(p)
}

func (c *gatedConn) SetWriteDeadline(t time.Time) error {
	c.mu.Lock()
	c.deadline = t
	c.mu.Unlock()
	return c.Conn.SetWriteDeadline(t)
}

func (c *gatedConn) SetDeadline(t time.Time) error {
	c.mu.Lock()
	c.deadline = t
	c.mu.Unlock()
	return c.Conn.SetDeadline(t)
}

// Close opens the gate, so that no write waits on a closed connection.
func (c *gatedConn) Close() error {
	c.gate(false)
	c.l.mu.Lock()
	delete(c.l.conns, c.Conn.RemoteAddr().String())
	c.l.mu.Unlock()
	return c.Conn.Close()
}

func (c *gatedConn) gate(shut bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	switch {
	case shut && c.opened == nil:
		c.opened = make(chan struct{})
	case !shut && c.opened != nil:
		close(c.opened)
		c.opened = nil
	}
}
