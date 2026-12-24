package sse

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/gnana997/pgcurrent/internal/change"
	"github.com/gnana997/pgcurrent/internal/channel"
	"github.com/gnana997/pgcurrent/internal/snapshot"
)

// fakeSnapshot is a Snapshotter whose timing a test controls: it emits its
// rows, then waits until release is closed to return its cut and err.
type fakeSnapshot struct {
	rows     []snapshot.Rows
	cut      snapshot.Cut
	err      error
	release  chan struct{}
	reqs     chan channel.Request // each request, as reading starts
	canceled chan error           // the context's error, if canceled while waiting
}

func newFakeSnapshot(cut snapshot.Cut, rows ...snapshot.Rows) *fakeSnapshot {
	return &fakeSnapshot{
		rows:     rows,
		cut:      cut,
		release:  make(chan struct{}),
		reqs:     make(chan channel.Request, 16),
		canceled: make(chan error, 4),
	}
}

func (f *fakeSnapshot) read(ctx context.Context, req channel.Request, emit func(snapshot.Rows) error) (snapshot.Cut, error) {
	f.reqs <- req
	for _, rs := range f.rows {
		if err := emit(rs); err != nil {
			return snapshot.Cut{}, err
		}
	}
	select {
	case <-f.release:
		return f.cut, f.err
	case <-ctx.Done():
		f.canceled <- ctx.Err()
		return snapshot.Cut{}, ctx.Err()
	}
}

// testCut is a cut whose snapshot sees transactions below 110 but 105, and
// which ends at 0/1000.
var testCut = snapshot.Cut{Snapshot: snapshot.Snapshot{Xmin: 100, Xmax: 110, Xip: []uint64{105}}, LSN: 0x1000}

// orderRows are rows of the orders channel.
var orderRows = snapshot.Rows{Channel: "orders", Rows: []snapshot.Row{
	{PK: map[string]any{"id": "1"}, Row: map[string]any{"id": "1", "status": "paid"}},
	{PK: map[string]any{"id": "2"}, Row: map[string]any{"id": "2", "status": "new"}},
}}

// insertBy returns a transaction with ID xid at lsn with one insert into
// table.
func insertBy(xid uint32, lsn change.LSN, table string) *change.Transaction {
	tx := insert(lsn.String(), table)
	tx.XID = xid
	tx.Events[0].New["id"] = lsn.String() // to tell the inserts apart
	return tx
}

// TestHandlerSnapshotThenChanges checks that a stream starts with the
// snapshot's rows, then sends the transactions received meanwhile that the
// snapshot does not contain, in order, then later ones.
func TestHandlerSnapshotThenChanges(t *testing.T) {
	t.Parallel()

	snap := newFakeSnapshot(testCut, orderRows)
	f := newFixtureWith(t, fixtureConfig{heartbeat: time.Minute, snapshots: snap.read})
	s := f.openChannels(t, "orders")
	s.resets(t, "orders")

	ev := s.nextEvent(t)
	if ev.id != "" || ev.name != "snapshot" || ev.data.Channel != "orders" || !reflect.DeepEqual(ev.data.Rows, orderRows.Rows) {
		t.Fatalf("first event %+v, want the snapshot's rows without an ID", ev)
	}
	if req := <-snap.reqs; !reflect.DeepEqual(slices.Collect(maps.Keys(req)), []string{"orders"}) {
		t.Errorf("snapshot of %v, want orders", req)
	}

	// While the snapshot is read (no more than the hub holds for a client,
	// so that it never drops this one however slowly the handler runs;
	// TestHandlerSnapshotBacklog checks they are taken from the hub
	// meanwhile): even ones are in the snapshot, odd ones are not, nor is
	// the one still running when it was taken.
	var want []string
	for i := range 6 {
		lsn := change.LSN(0x100 + i*0x10)
		xid := uint32(90 + i) // seen: below Xmax, and not 105
		if i%2 == 1 {
			xid = uint32(200 + i) // not seen: at or above Xmax
			want = append(want, lsn.String()+":0")
		}
		f.send(t, insertBy(xid, lsn, "orders"))
	}
	f.send(t, insertBy(105, 0x400, "orders")) // running when the snapshot was taken
	want = append(want, "0/400:0")
	close(snap.release)

	if ev := s.nextEvent(t); ev.id != "" || ev.name != "snapshot-end" || ev.data.Channel != "orders" {
		t.Fatalf("event %+v, want snapshot-end for orders", ev)
	}
	// Until the client is past the cut, its rows are not those of any
	// position, so events carry no ID to resume from.
	var got []string
	for range want {
		ev := s.nextEvent(t)
		if ev.hasID {
			t.Errorf("event %+v before the cut has an ID", ev)
		}
		got = append(got, ev.data.PK["id"].(string)+":0")
	}
	if !slices.Equal(got, want) {
		t.Errorf("events after the snapshot %v, want %v", got, want)
	}

	// Past the cut, every transaction is new, whatever its ID: 95 would
	// read as seen, as an ID from 2^32 transactions later would. From
	// there, events have IDs.
	f.send(t, insertBy(95, 0x2000, "orders"))
	if ev := s.nextEvent(t); ev.id != "0/2000:0" {
		t.Errorf("event %+v, want the transaction past the cut, with its ID", ev)
	}
}

// TestHandlerSnapshotBacklog checks that a client that receives more
// transactions than its backlog while its snapshot is read is disconnected,
// and one that receives no more is not.
func TestHandlerSnapshotBacklog(t *testing.T) {
	t.Parallel()

	for _, n := range []int{3, 4} {
		snap := newFakeSnapshot(testCut, orderRows)
		f := newFixtureWith(t, fixtureConfig{heartbeat: time.Minute, snapshots: snap.read, limits: limits{backlog: 3}})
		s := f.openChannels(t, "orders")
		s.resets(t, "orders")
		s.nextEvent(t) // the rows: the snapshot is being read
		for i := range n {
			f.send(t, insertBy(200, change.LSN(0x100+i), "orders"))
		}
		if n > 3 {
			s.wantEnd(t)
			continue
		}
		close(snap.release)
		if ev := s.nextEvent(t); ev.name != "snapshot-end" {
			t.Fatalf("backlog of %d: event %s, want snapshot-end", n, ev.name)
		}
		for range n {
			if ev := s.nextEvent(t); ev.name != "insert" {
				t.Errorf("backlog of %d: event %s, want the inserts", n, ev.name)
			}
		}
	}
}

// TestHandlerSnapshotError checks that a stream ends, without snapshot-end,
// when its snapshot cannot be read.
func TestHandlerSnapshotError(t *testing.T) {
	t.Parallel()

	snap := newFakeSnapshot(testCut, orderRows)
	snap.err = errors.New("connection lost")
	close(snap.release)
	f := newFixtureWith(t, fixtureConfig{heartbeat: time.Minute, snapshots: snap.read})
	s := f.openChannels(t, "orders")
	s.resets(t, "orders")
	s.nextEvent(t) // the rows
	deadline := time.After(2 * time.Second)
	for {
		select {
		case line, ok := <-s.lines:
			if !ok {
				return
			}
			if line != "" {
				t.Errorf("line %q after a failed snapshot, want the stream to end", line)
			}
		case <-deadline:
			t.Fatal("stream still open 2s after its snapshot failed")
		}
	}
}

// TestHandlerSnapshotRowsBeforeEnd checks that every chunk of a snapshot's
// rows is sent, before snapshot-end, however quickly reading it ends.
func TestHandlerSnapshotRowsBeforeEnd(t *testing.T) {
	t.Parallel()

	var chunks []snapshot.Rows
	for i := range 30 {
		chunks = append(chunks, snapshot.Rows{Channel: "orders", Rows: []snapshot.Row{
			{PK: map[string]any{"id": fmt.Sprint(i)}, Row: map[string]any{"id": fmt.Sprint(i)}},
		}})
	}
	snap := newFakeSnapshot(testCut, chunks...)
	close(snap.release)
	f := newFixtureWith(t, fixtureConfig{heartbeat: time.Minute, snapshots: snap.read})
	s := f.openChannels(t, "orders")
	s.resets(t, "orders")
	for i := range chunks {
		ev := s.nextEvent(t)
		if ev.name != "snapshot" || len(ev.data.Rows) != 1 || ev.data.Rows[0].PK["id"] != fmt.Sprint(i) {
			t.Fatalf("event %d: %+v, want the snapshot's chunk %d", i, ev, i)
		}
	}
	if ev := s.nextEvent(t); ev.name != "snapshot-end" {
		t.Errorf("event %s after the rows, want snapshot-end", ev.name)
	}
}

// TestHandlerStopsSnapshot checks that a client that disconnects stops the
// reading of its snapshot.
func TestHandlerStopsSnapshot(t *testing.T) {
	t.Parallel()

	snap := newFakeSnapshot(testCut, orderRows)
	f := newFixtureWith(t, fixtureConfig{heartbeat: time.Minute, snapshots: snap.read})
	s := f.openChannels(t, "orders")
	s.resets(t, "orders")
	s.nextEvent(t)
	s.cancel()
	select {
	case err := <-snap.canceled:
		if !errors.Is(err, context.Canceled) {
			t.Errorf("snapshot stopped with %v, want context.Canceled", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("snapshot still being read 2s after the client left")
	}
}

// TestHandlerResets checks that every stream tells the client to discard
// each channel's rows before its snapshot, whether or not it reconnects
// with the ID of an event it received: one whose earlier stream ended
// before any ID, partway through its snapshot, holds rows too. It also
// checks that the snapshot is of what the client's claims allow.
func TestHandlerResets(t *testing.T) {
	t.Parallel()

	for _, lastID := range []string{"", "0/100:0"} {
		snap := newFakeSnapshot(testCut, orderRows)
		close(snap.release)
		f := newFixtureWith(t, fixtureConfig{heartbeat: time.Minute, snapshots: snap.read})
		header := http.Header{"Authorization": {"Org a"}}
		if lastID != "" {
			header.Set("Last-Event-ID", lastID)
		}
		s := f.openWith(t, f.url+"?channels=org_users,orders", header)
		var got []string
		for range 5 {
			ev := s.nextEvent(t)
			got = append(got, ev.name+" "+ev.data.Channel)
		}
		want := []string{"reset orders", "reset org_users", "snapshot orders", "snapshot-end orders", "snapshot-end org_users"}
		if !slices.Equal(got, want) {
			t.Errorf("Last-Event-ID %q: events %q, want %q", lastID, got, want)
		}
		want2 := channel.Request{"orders": channel.Allowed{}, "org_users": channel.Allowed{"org": {"a": true}}}
		if req := <-snap.reqs; fmt.Sprint(req) != fmt.Sprint(want2) {
			t.Errorf("snapshot of %v, want %v", req, want2)
		}
	}
}

// resets reads the reset events that start a stream with a snapshot, one
// for each of channels, in order.
func (s *clientStream) resets(t *testing.T, channels ...string) {
	t.Helper()
	for _, name := range channels {
		// The empty ID clears the client's: it must not resume from an
		// ID received before the snapshot's rows replace its own.
		if ev := s.nextEvent(t); ev.name != "reset" || !ev.hasID || ev.id != "" || ev.data.Channel != name || ev.data.CommitTime != "" {
			t.Fatalf("event %+v, want a reset of %s with an empty ID and no commit time", ev, name)
		}
	}
}

func TestWriteSnapshot(t *testing.T) {
	t.Parallel()

	var buf bytes.Buffer
	if err := writeSnapshot(&buf, orderRows); err != nil {
		t.Fatal(err)
	}
	if err := writeChannelEvents(&buf, "snapshot-end", []string{"orders", "users"}, false); err != nil {
		t.Fatal(err)
	}
	want := `event: snapshot
data: {"channel":"orders","rows":[{"pk":{"id":"1"},"row":{"id":"1","status":"paid"}},{"pk":{"id":"2"},"row":{"id":"2","status":"new"}}]}

event: snapshot-end
data: {"channel":"orders"}

event: snapshot-end
data: {"channel":"users"}

`
	if buf.String() != want {
		t.Errorf("wrote\n%s\nwant\n%s", buf.String(), want)
	}

	bad := snapshot.Rows{Channel: "orders", Rows: []snapshot.Row{{Row: map[string]any{"x": func() {}}}}}
	if err := writeSnapshot(&buf, bad); !errors.Is(err, errEncode) {
		t.Errorf("writeSnapshot of an unencodable value: %v, want errEncode", err)
	}
}

// TestHandlerTooManyRows checks that a client with more rows than a
// snapshot reads is told which channel, and how many it may have, and
// that its stream then ends.
func TestHandlerTooManyRows(t *testing.T) {
	t.Parallel()

	snap := newFakeSnapshot(seesAll)
	snap.err = &snapshot.TooManyRowsError{Channel: "orders", Limit: 100}
	close(snap.release)
	f := newFixtureWith(t, fixtureConfig{heartbeat: time.Minute, snapshots: snap.read})
	f.mark(t, 0x10)
	s := f.openChannels(t, "orders")
	s.resets(t, "orders")
	ev := s.nextEvent(t)
	if ev.name != "too-many-rows" || ev.hasID || ev.data.Channel != "orders" || ev.data.Limit != 100 {
		t.Fatalf("event %+v, want too-many-rows of orders, limit 100, without an ID", ev)
	}
	s.wantEnd(t)
}
