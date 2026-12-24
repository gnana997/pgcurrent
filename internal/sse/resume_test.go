package sse

import (
	"fmt"
	"net/http"
	"slices"
	"testing"
	"time"

	"github.com/gnana997/pgcurrent/internal/change"
	"github.com/gnana997/pgcurrent/internal/snapshot"
)

// seesAll is a cut whose snapshot sees every transaction below 1000, and
// which ends at 0/10.
var seesAll = snapshot.Cut{Snapshot: snapshot.Snapshot{Xmin: 1000, Xmax: 1000}, LSN: 0x10}

// summary returns what a test checks of ev: its ID, if any, then its
// name and the ID of the row it is about.
func (ev received) summary() string {
	s := ev.id
	if !ev.hasID {
		s = "-"
	}
	if ev.name != "" {
		s += fmt.Sprintf(" %s %s/%v", ev.name, ev.data.Channel, ev.data.PK["id"])
	}
	return s
}

// events reads n events and returns their summaries.
func (s *clientStream) events(t *testing.T, n int) []string {
	t.Helper()
	var got []string
	for range n {
		got = append(got, s.nextEvent(t).summary())
	}
	return got
}

// insertID returns a transaction at lsn with one insert into table, of the
// row with ID id.
func insertID(lsn change.LSN, table, id string) *change.Transaction {
	tx := insert(lsn.String(), table)
	tx.Events[0].New["id"] = id
	return tx
}

// openFrom opens the stream for channels as a client that reconnects with
// lastID.
func (f *fixture) openFrom(t *testing.T, channels, lastID string) *clientStream {
	t.Helper()
	return f.openWith(t, f.url+"?channels="+channels, http.Header{"Last-Event-ID": {lastID}})
}

// TestHandlerResume checks that a client that reconnects with the ID of
// the last event it received gets exactly the changes it missed, without
// a snapshot, and then the ID of the hub's position.
func TestHandlerResume(t *testing.T) {
	t.Parallel()

	snap := newFakeSnapshot(seesAll, orderRows)
	close(snap.release)
	f := newFixtureWith(t, fixtureConfig{heartbeat: time.Minute, snapshots: snap.read, retain: 100})
	f.mark(t, 0x10)

	s := f.openChannels(t, "orders,users")
	s.resets(t, "orders", "users")
	// Once its snapshot is read, the client is at the hub's position.
	if got, want := s.events(t, 4), []string{"- snapshot orders/<nil>", "- snapshot-end orders/<nil>", "- snapshot-end users/<nil>", "0/10"}; !slices.Equal(got, want) {
		t.Fatalf("events %q, want %q", got, want)
	}
	f.send(t, insertID(0x100, "orders", "1"))
	f.send(t, insertID(0x200, "users", "2"))
	if got, want := s.events(t, 2), []string{"0/100:0 insert orders/1", "0/200:0 insert users/2"}; !slices.Equal(got, want) {
		t.Fatalf("events %q, want %q", got, want)
	}
	s.cancel()

	// What the client misses: a change it receives, one on a table with
	// no channel it chose, and one on another of its channels.
	f.send(t, insertID(0x300, "orders", "3"))
	f.mark(t, 0x350)
	f.send(t, insertID(0x400, "users", "4"))
	f.mark(t, 0x500)

	s = f.openFrom(t, "orders,users", "0/200:0."+fingerprintOf(t, f, "orders,users"))
	if got, want := s.events(t, 3), []string{"0/300:0 insert orders/3", "0/400:0 insert users/4", "0/500"}; !slices.Equal(got, want) {
		t.Fatalf("resumed with events %q, want %q", got, want)
	}
	f.send(t, insertID(0x600, "orders", "6"))
	if got, want := s.events(t, 1), []string{"0/600:0 insert orders/6"}; !slices.Equal(got, want) {
		t.Fatalf("then events %q, want %q", got, want)
	}

	// From an ID-only event too.
	s.cancel()
	f.send(t, insertID(0x700, "orders", "7"))
	s = f.openFrom(t, "orders,users", "0/500."+fingerprintOf(t, f, "orders,users"))
	// The last change is at the hub's position: no ID-only event follows.
	if got, want := s.events(t, 2), []string{"0/600:0 insert orders/6", "0/700:0 insert orders/7"}; !slices.Equal(got, want) {
		t.Fatalf("resumed from a position with events %q, want %q", got, want)
	}

	if n := len(snap.reqs); n != 1 {
		t.Errorf("read %d snapshots, want only the first stream's", n)
	}
}

// fingerprintOf returns the fingerprint of the request for channels.
func fingerprintOf(t *testing.T, f *fixture, channels string) string {
	t.Helper()
	req, err := f.channels.Request(nil, map[string][]string{"channels": {channels}})
	if err != nil {
		t.Fatal(err)
	}
	return req.Fingerprint(0)
}

// TestHandlerResumesWhenHubStarts checks that a client that reconnects to a
// hub without a position yet, as when the server has just started, waits
// for it, and resumes if it can.
func TestHandlerResumesWhenHubStarts(t *testing.T) {
	t.Parallel()

	f := newFixtureWith(t, fixtureConfig{heartbeat: time.Minute, retain: 100, unstarted: true})
	fp := fingerprintOf(t, f, "orders")
	opened := make(chan *clientStream)
	go func() { opened <- f.openFrom(t, "orders", "0/100."+fp) }()
	select {
	case <-opened:
		t.Fatal("stream opened before the hub had a position")
	case <-time.After(100 * time.Millisecond):
	}
	f.mark(t, 0x100) // where the new server starts: after the client's position
	s := <-opened
	f.send(t, insertID(0x200, "orders", "1"))
	if got, want := s.events(t, 1), []string{"0/200:0 insert orders/1"}; !slices.Equal(got, want) {
		t.Fatalf("events %q, want %q, without resets", got, want)
	}
}

// TestHandlerResumePartial checks that a client that received only part
// of a transaction gets the rest of it.
func TestHandlerResumePartial(t *testing.T) {
	t.Parallel()

	f := newFixtureWith(t, fixtureConfig{heartbeat: time.Minute, retain: 100})
	f.mark(t, 0x10)
	tx := insertID(0x100, "orders", "1")
	for _, id := range []string{"2", "3"} {
		ev := tx.Events[0]
		ev.New = map[string]any{"id": id, "status": "paid"}
		tx.Events = append(tx.Events, ev)
	}
	f.send(t, tx)
	f.send(t, insertID(0x200, "orders", "4"))

	s := f.openFrom(t, "orders", "0/100:1."+fingerprintOf(t, f, "orders"))
	if got, want := s.events(t, 2), []string{"0/100:2 insert orders/3", "0/200:0 insert orders/4"}; !slices.Equal(got, want) {
		t.Fatalf("events %q, want %q", got, want)
	}
}

// TestHandlerResumeBetweenChannels checks that a client cut off between
// the events of one change on two channels resumes with the second.
func TestHandlerResumeBetweenChannels(t *testing.T) {
	t.Parallel()

	f := newFixtureWith(t, fixtureConfig{heartbeat: time.Minute, retain: 100})
	f.mark(t, 0x10)
	f.send(t, insertID(0x100, "orders", "1"))

	s := f.openFrom(t, "orders,order_ids", "0/100:0."+fingerprintOf(t, f, "orders,order_ids"))
	if got, want := s.events(t, 1), []string{"0/100:1 insert orders/1"}; !slices.Equal(got, want) {
		t.Fatalf("events %q, want %q", got, want)
	}
}

// TestHandlerResumeFiltered checks that the changes a client missed are
// those its claims allow, and that a resume needs the same request.
func TestHandlerResumeFiltered(t *testing.T) {
	t.Parallel()

	f := newFixtureWith(t, fixtureConfig{heartbeat: time.Minute, retain: 100})
	f.mark(t, 0x10)
	f.send(t, insertOrg("0/100", "users", "b"))
	f.send(t, insertOrg("0/200", "users", "a"))
	f.mark(t, 0x300)

	req, err := f.channels.Request(map[string]any{"org": "a"}, map[string][]string{"channels": {"org_users"}})
	if err != nil {
		t.Fatal(err)
	}
	header := http.Header{"Authorization": {"Org a"}, "Last-Event-ID": {"0/10." + req.Fingerprint(0)}}
	s := f.openWith(t, f.url+"?channels=org_users", header)
	if got, want := s.events(t, 2), []string{"0/200:0 insert org_users/7", "0/300"}; !slices.Equal(got, want) {
		t.Fatalf("events %q, want %q", got, want)
	}

	// Organization b's client cannot resume from organization a's ID.
	header.Set("Authorization", "Org b")
	s = f.openWith(t, f.url+"?channels=org_users", header)
	if got, want := s.events(t, 1), []string{" reset org_users/<nil>"}; !slices.Equal(got, want) {
		t.Fatalf("events %q, want %q", got, want)
	}
}

// TestHandlerCannotResume checks that a client whose ID it cannot resume
// from starts over, with resets and a snapshot.
func TestHandlerCannotResume(t *testing.T) {
	t.Parallel()

	snap := newFakeSnapshot(seesAll, orderRows)
	close(snap.release)
	f := newFixtureWith(t, fixtureConfig{heartbeat: time.Minute, snapshots: snap.read, retain: 2})
	f.mark(t, 0x10)
	for _, lsn := range []change.LSN{0x100, 0x200, 0x300} {
		f.send(t, insertID(lsn, "orders", "1"))
	}
	fp := fingerprintOf(t, f, "orders")

	for _, lastID := range []string{
		"0/100:0." + fp,       // the hub no longer has 0/100
		"0/400." + fp,         // beyond the hub's position
		"0/200:0." + fp + "0", // another request
		"0/200:0",             // without a fingerprint
		"0/200:x." + fp,
		"x/200:0." + fp,
		"0/0." + fp, // before the hub's first position
		"." + fp,
	} {
		s := f.openFrom(t, "orders", lastID)
		s.resets(t, "orders")
		if ev := s.nextEvent(t); ev.name != "snapshot" {
			t.Errorf("Last-Event-ID %q: event %+v, want the snapshot", lastID, ev)
		}
		s.cancel()
	}

	// The oldest positions it can resume from: every transaction after
	// them is kept.
	for lastID, want := range map[string][]string{
		"0/100." + fp:   {"0/200:0 insert orders/1", "0/300:0 insert orders/1"},
		"0/200:0." + fp: {"0/300:0 insert orders/1"},
	} {
		s := f.openFrom(t, "orders", lastID)
		if got := s.events(t, len(want)); !slices.Equal(got, want) {
			t.Errorf("Last-Event-ID %q: events %q, want %q", lastID, got, want)
		}
		s.cancel()
	}
}

// TestHandlerKeptNotInSnapshot checks that a client starting over receives
// the transactions the hub had kept that its snapshot does not see:
// Postgres can stream a transaction before snapshots see it.
func TestHandlerKeptNotInSnapshot(t *testing.T) {
	t.Parallel()

	snap := newFakeSnapshot(testCut)
	close(snap.release)
	f := newFixtureWith(t, fixtureConfig{heartbeat: time.Minute, snapshots: snap.read, retain: 100})
	f.send(t, insertBy(101, 0x400, "orders")) // in the snapshot
	f.send(t, insertBy(105, 0x500, "orders")) // running when it was taken

	s := f.openChannels(t, "orders")
	s.resets(t, "orders")
	if got, want := s.events(t, 2), []string{"- snapshot-end orders/<nil>", "- insert orders/0/500"}; !slices.Equal(got, want) {
		t.Fatalf("events %q, want %q", got, want)
	}
}

// TestHandlerIDsFromCut checks that a client's events have IDs once it is
// past its snapshot's cut, and that the hub's position reaches it as an
// ID-only event while it receives no change.
func TestHandlerIDsFromCut(t *testing.T) {
	t.Parallel()

	snap := newFakeSnapshot(testCut) // ends at 0/1000
	close(snap.release)
	f := newFixtureWith(t, fixtureConfig{heartbeat: 20 * time.Millisecond, snapshots: snap.read, retain: 100})
	f.mark(t, 0x10)

	s := f.openChannels(t, "orders")
	s.resets(t, "orders")
	if got, want := s.nextEvent(t).summary(), "- snapshot-end orders/<nil>"; got != want {
		t.Fatalf("event %q, want %q", got, want)
	}
	f.send(t, insertBy(105, 0x800, "orders"))
	if got, want := s.nextEvent(t).summary(), "- insert orders/0/800"; got != want {
		t.Fatalf("event %q, want %q, without an ID: transactions before the cut may follow", got, want)
	}
	// Until every transaction before the cut has been sent, no ID, however
	// many heartbeats pass.
	f.mark(t, 0xFFE)
	time.Sleep(100 * time.Millisecond)
	f.mark(t, 0xFFF)
	if got, want := s.nextEvent(t).summary(), "0/FFF"; got != want {
		t.Fatalf("event %q, want %q", got, want)
	}
	// A position the client is at already is not sent again, nor that of
	// a change it received.
	time.Sleep(100 * time.Millisecond)
	f.send(t, insertBy(1, 0x2000, "orders"))
	time.Sleep(100 * time.Millisecond)
	f.send(t, insertBy(1, 0x3000, "orders"))
	if got, want := s.events(t, 2), []string{"0/2000:0 insert orders/0/2000", "0/3000:0 insert orders/0/3000"}; !slices.Equal(got, want) {
		t.Fatalf("events %q, want %q", got, want)
	}
}
