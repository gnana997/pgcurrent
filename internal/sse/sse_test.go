package sse

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"maps"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gnana997/pgcurrent/internal/change"
	"github.com/gnana997/pgcurrent/internal/channel"
	"github.com/gnana997/pgcurrent/internal/hub"
	"github.com/gnana997/pgcurrent/internal/snapshot"
)

// testChannels has two channels on one table, and two on another, one of
// them filtered by organization.
const testChannels = `
channels:
  orders:
    table: public.orders
    columns: [id, status]
  order_ids:
    table: public.orders
    columns: [id]
  users:
    table: public.users
    columns: [id, name]
  org_users:
    table: public.users
    columns: [id, name]
    filter:
      org: { claim: org }
`

func parseChannels(t *testing.T) *channel.Set {
	t.Helper()
	set, err := channel.Parse(strings.NewReader(testChannels))
	if err != nil {
		t.Fatalf("parse channels: %v", err)
	}
	set, err = set.WithTables(map[string]channel.Table{
		"public.orders": {PK: []string{"id"}, ReplicaIdentity: "default", Types: map[string]string{"id": "int8", "status": "text"}},
		"public.users":  {PK: []string{"id"}, ReplicaIdentity: "full", Types: map[string]string{"id": "int8", "name": "text", "org": "text"}},
	})
	if err != nil {
		t.Fatalf("add tables: %v", err)
	}
	return set
}

// authenticate accepts requests with "Authorization: Org <org>", whose
// client has the claim org, and requests without the header, whose client
// has no claims. It refuses any other Authorization. The claims expire
// after the duration in an Expires-In header, if any.
func authenticate(r *http.Request) (channel.Claims, time.Time, error) {
	var expires time.Time
	if d, err := time.ParseDuration(r.Header.Get("Expires-In")); err == nil {
		expires = time.Now().Add(d)
	}
	auth := r.Header.Get("Authorization")
	if auth == "" {
		return nil, expires, nil
	}
	org, ok := strings.CutPrefix(auth, "Org ")
	if !ok {
		return nil, time.Time{}, errors.New("bad credentials")
	}
	return channel.Claims{"org": org}, expires, nil
}

// insert returns a transaction at lsn with one insert into table.
func insert(lsn, table string) *change.Transaction {
	return insertOrg(lsn, table, "a")
}

// parseLSN returns the LSN Postgres writes as text.
func parseLSN(text string) change.LSN {
	var l change.LSN
	if err := l.UnmarshalText([]byte(text)); err != nil {
		panic(err)
	}
	return l
}

// insertOrg returns a transaction at lsn with one insert into table, of a
// row in organization org.
func insertOrg(lsn, table, org string) *change.Transaction {
	return &change.Transaction{
		XID: 1, LSN: parseLSN(lsn), CommitTime: time.Date(2026, 12, 23, 4, 5, 40, 0, time.UTC),
		Events: []change.Event{{
			Op: change.Insert, Schema: "public", Table: table,
			New: map[string]any{"id": "7", "status": "paid", "name": "x", "org": org},
		}},
	}
}

func TestWriteEvents(t *testing.T) {
	t.Parallel()

	batch := &channel.Batch{
		LSN:        0x1A2B3C8,
		CommitTime: time.Date(2026, 12, 23, 4, 5, 40, 0, time.UTC),
		Changes: []channel.Change{
			{Channel: "orders", Index: 0, Op: change.Insert,
				PK: map[string]any{"id": "7"}, Row: map[string]any{"id": "7", "status": "two\nlines"}},
			{Channel: "orders", Index: 2, Op: change.Update,
				PK: map[string]any{"id": "8"}, OldPK: map[string]any{"id": "7"},
				Row: map[string]any{"id": "8"}, Unchanged: []string{"notes"}},
			{Channel: "orders", Index: 3, Op: change.Delete, PK: map[string]any{"id": "8"}},
			{Channel: "orders", Index: 4, Op: change.Truncate},
		},
	}

	var buf bytes.Buffer
	if err := writeEvents(&buf, batch, -1, "5f3e9a01"); err != nil {
		t.Fatalf("writeEvents: %v", err)
	}
	// The newline inside the status is escaped by JSON, so the data stays
	// on one line.
	const at = `"commit_time":"2026-12-23T04:05:40Z"`
	// IDs number the changes as the client receives them, not as they
	// were in the transaction: change 1 was for another channel.
	const want = "id: 0/1A2B3C8:0.5f3e9a01\nevent: insert\n" +
		`data: {"channel":"orders","pk":{"id":"7"},"row":{"id":"7","status":"two\nlines"},` + at + "}\n\n" +
		"id: 0/1A2B3C8:1.5f3e9a01\nevent: update\n" +
		`data: {"channel":"orders","pk":{"id":"8"},"old_pk":{"id":"7"},"row":{"id":"8"},"unchanged":["notes"],` + at + "}\n\n" +
		"id: 0/1A2B3C8:2.5f3e9a01\nevent: delete\n" +
		`data: {"channel":"orders","pk":{"id":"8"},` + at + "}\n\n" +
		"id: 0/1A2B3C8:3.5f3e9a01\nevent: reset\n" +
		`data: {"channel":"orders",` + at + "}\n\n"
	if got := buf.String(); got != want {
		t.Errorf("events =\n%s\nwant\n%s", got, want)
	}

	// The rest of the transaction after change 1, without IDs.
	buf.Reset()
	if err := writeEvents(&buf, batch, 1, ""); err != nil {
		t.Fatalf("writeEvents: %v", err)
	}
	const rest = "event: delete\n" +
		`data: {"channel":"orders","pk":{"id":"8"},` + at + "}\n\n" +
		"event: reset\n" +
		`data: {"channel":"orders",` + at + "}\n\n"
	if got := buf.String(); got != rest {
		t.Errorf("events after change 1 =\n%s\nwant\n%s", got, rest)
	}
}

func TestWriteEventsEncodeError(t *testing.T) {
	t.Parallel()

	good := channel.Change{Channel: "orders", Op: change.Insert, Row: map[string]any{"id": "1"}}
	for name, bad := range map[string]channel.Change{
		"value":     {Channel: "orders", Op: change.Insert, Row: map[string]any{"bad": make(chan int)}},
		"operation": {Channel: "orders", Op: "merge"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			// The good change comes first: nothing may be written, not
			// even it, when a later change cannot be encoded.
			batch := &channel.Batch{LSN: 1, Changes: []channel.Change{good, bad}}
			var buf bytes.Buffer
			err := writeEvents(&buf, batch, -1, "5f3e9a01")
			if !errors.Is(err, errEncode) {
				t.Fatalf("error = %v, want errEncode", err)
			}
			if buf.Len() != 0 {
				t.Errorf("wrote %q for a transaction that cannot be encoded, want nothing", buf.String())
			}
		})
	}
}

// fixture is a running hub served over HTTP at /events, the way the
// command serves it.
type fixture struct {
	events   http.Handler // the handler, for tests that call it directly
	hub      *hub.Hub[*channel.Batch, channel.Request]
	channels *channel.Set
	in       chan *channel.Batch
	stopOnce sync.Once
	addr     string // host:port of the server
	url      string
	client   *http.Client
	handled  chan struct{} // closed when the first request's handler returns
}

// fixtureConfig configures newFixtureWith.
type fixtureConfig struct {
	heartbeat time.Duration
	limits    limits
	snapshots Snapshotter // nil: streams start with the next change
	retain    int         // transactions the hub keeps for clients that resume
	http2     bool        // serve over TLS with HTTP/2 instead of plain HTTP/1.1
	// unstarted leaves the hub without a position, as when the server has
	// just started; otherwise it starts at 0/0, so clients can connect.
	unstarted bool
}

func newFixture(t *testing.T, heartbeat time.Duration) *fixture {
	t.Helper()
	return newFixtureWith(t, fixtureConfig{heartbeat: heartbeat})
}

func newFixtureWith(t *testing.T, cfg fixtureConfig) *fixture {
	t.Helper()
	if cfg.limits.writeTimeout == 0 {
		cfg.limits.writeTimeout = clientWriteTimeout
	}
	if cfg.limits.backlog == 0 {
		cfg.limits.backlog = snapshotBacklog
	}

	channels := parseChannels(t)
	f := &fixture{
		hub:      hub.New(channel.NewIndex(channels), hub.Config{Buffer: 8, Retain: cfg.retain}),
		channels: channels,
		in:       make(chan *channel.Batch),
		handled:  make(chan struct{}),
	}
	hubDone := make(chan struct{})
	go func() {
		f.hub.Run(f.in)
		close(hubDone)
	}()

	events := handler(slog.New(slog.DiscardHandler), f.hub, f.channels, authenticate, cfg.snapshots, cfg.heartbeat, cfg.limits)
	f.events = events
	var handledOnce sync.Once
	mux := http.NewServeMux()
	mux.Handle("GET /events", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		events.ServeHTTP(w, r)
		handledOnce.Do(func() { close(f.handled) })
	}))
	srv := httptest.NewUnstartedServer(mux)
	if cfg.http2 {
		srv.EnableHTTP2 = true
		srv.StartTLS()
	} else {
		srv.Start()
	}
	f.client = srv.Client() // trusts the server's certificate when TLS is on
	f.addr = srv.Listener.Addr().String()
	f.url = srv.URL + "/events"

	// Cleanups run in reverse order: the hub stops first, which ends every
	// stream, so the server can then close without waiting on them.
	t.Cleanup(srv.Close)
	t.Cleanup(func() {
		f.stopHub()
		<-hubDone
	})
	if !cfg.unstarted {
		f.feed(t, &channel.Batch{})
	}
	return f
}

// stopHub closes the hub's input. It may be called more than once.
func (f *fixture) stopHub() {
	f.stopOnce.Do(func() { close(f.in) })
}

// send routes tx to the channels, as the command does, and hands the
// result to the hub, returning once the hub has delivered it.
func (f *fixture) send(t *testing.T, tx *change.Transaction) {
	t.Helper()
	batch := f.channels.Route(tx)
	if batch == nil {
		t.Fatalf("transaction %s matches no channel", tx.LSN)
	}
	f.feed(t, batch)
}

// feed hands batch to the hub, failing the test if the hub does not take
// it, and returns once the hub has received it: when it takes a mark at the
// same position, which changes nothing, it is done with batch.
func (f *fixture) feed(t *testing.T, batch *channel.Batch) {
	t.Helper()
	for _, b := range []*channel.Batch{batch, {LSN: batch.LSN, Epoch: batch.Epoch}} {
		select {
		case f.in <- b:
		case <-time.After(2 * time.Second):
			t.Fatalf("hub did not take the value at %s within 2s", batch.LSN)
		}
	}
}

// mark sends the hub a progress mark: every transaction up to lsn has
// been sent.
func (f *fixture) mark(t *testing.T, lsn change.LSN) {
	t.Helper()
	f.feed(t, &channel.Batch{LSN: lsn})
}

// stream is an open /events response, read line by line in the background
// so that every read in a test can have a deadline.
type clientStream struct {
	resp   *http.Response
	lines  chan string // closed at the end of the response
	cancel context.CancelFunc
}

func (f *fixture) open(t *testing.T) *clientStream {
	t.Helper()
	return f.openURL(t, f.url)
}

// openChannels opens the stream for the given channels query parameter.
func (f *fixture) openChannels(t *testing.T, channels string) *clientStream {
	t.Helper()
	return f.openURL(t, f.url+"?channels="+url.QueryEscape(channels))
}

func (f *fixture) openURL(t *testing.T, target string) *clientStream {
	t.Helper()
	return f.openAs(t, target, "")
}

// openAs opens target with the given Authorization header, if not empty.
func (f *fixture) openAs(t *testing.T, target, authorization string) *clientStream {
	t.Helper()
	header := http.Header{}
	if authorization != "" {
		header.Set("Authorization", authorization)
	}
	return f.openWith(t, target, header)
}

// openWith opens target with the given request headers.
func (f *fixture) openWith(t *testing.T, target string, header http.Header) *clientStream {
	t.Helper()

	ctx, cancel := context.WithCancel(t.Context())
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, target, nil)
	if err != nil {
		t.Fatalf("new request: %v", err)
	}
	req.Header = header

	// The handler flushes its headers at once, so Do returns before any
	// event is sent; without that flush, this would time out.
	type result struct {
		resp *http.Response
		err  error
	}
	got := make(chan result, 1)
	go func() {
		resp, err := f.client.Do(req)
		got <- result{resp, err}
	}()
	var resp *http.Response
	select {
	case r := <-got:
		if r.err != nil {
			t.Fatalf("GET /events: %v", r.err)
		}
		resp = r.resp
	case <-time.After(2 * time.Second):
		cancel()
		t.Fatal("no response headers within 2s")
	}

	s := &clientStream{resp: resp, lines: make(chan string), cancel: cancel}
	go func() {
		defer close(s.lines)
		r := bufio.NewReader(resp.Body)
		for {
			line, err := r.ReadString('\n')
			if err != nil {
				return
			}
			s.lines <- strings.TrimSuffix(line, "\n")
		}
	}()
	t.Cleanup(func() {
		cancel()
		_ = resp.Body.Close()
	})
	return s
}

// next returns the next line of the stream, failing the test if none
// arrives within a second or the stream has ended.
func (s *clientStream) next(t *testing.T) string {
	t.Helper()
	select {
	case line, ok := <-s.lines:
		if !ok {
			t.Fatal("stream ended, want another line")
		}
		return line
	case <-time.After(time.Second):
		t.Fatal("no line within 1s")
		return ""
	}
}

// wantEnd checks that the stream ends within a second.
func (s *clientStream) wantEnd(t *testing.T) {
	t.Helper()
	deadline := time.After(time.Second)
	for {
		select {
		case _, ok := <-s.lines:
			if !ok {
				return
			}
		case <-deadline:
			t.Fatal("stream still open after 1s")
		}
	}
}

func TestHandlerHeaders(t *testing.T) {
	t.Parallel()

	s := newFixture(t, time.Minute).open(t)

	if s.resp.StatusCode != http.StatusOK {
		t.Errorf("status = %d, want 200", s.resp.StatusCode)
	}
	for name, want := range map[string]string{
		"Content-Type":      "text/event-stream",
		"Cache-Control":     "no-cache",
		"X-Accel-Buffering": "no",
	} {
		if got := s.resp.Header.Get(name); got != want {
			t.Errorf("%s = %q, want %q", name, got, want)
		}
	}
}

func TestHandlerStreamsTransactions(t *testing.T) {
	t.Parallel()

	f := newFixture(t, time.Minute)
	s := f.open(t)

	// The client already has its headers, so it is subscribed: transactions
	// sent from now on must arrive, in order.
	for _, lsn := range []string{"0/100", "0/200"} {
		f.send(t, insert(lsn, "users"))
		if got := s.next(t); !strings.HasPrefix(got, "id: "+lsn+":0.") {
			t.Fatalf("line = %q, want the ID of change 0 at %s, with the request's fingerprint", got, lsn)
		}
		for _, want := range []string{
			"event: insert",
			`data: {"channel":"users","pk":{"id":"7"},"row":{"id":"7","name":"x"},"commit_time":"2026-12-23T04:05:40Z"}`,
			"", // the blank line that ends the event
		} {
			if got := s.next(t); got != want {
				t.Fatalf("line = %q, want %q", got, want)
			}
		}
	}
}

// received is one event as a client receives it.
type received struct {
	// id is the event's ID without the fingerprint of the request; hasID
	// reports whether the event has an ID line, even an empty one.
	id, fingerprint string
	hasID           bool
	name            string
	data            struct {
		Channel string         `json:"channel"`
		PK      map[string]any `json:"pk"`
		Row     map[string]any `json:"row"`
		Rows    []snapshot.Row `json:"rows"`
		Limit   int            `json:"limit"` // of too-many-rows
		// CommitTime is set for changes, not for snapshot events or the
		// resets that start a stream.
		CommitTime string `json:"commit_time"`
	}
}

// nextEvent reads one event.
func (s *clientStream) nextEvent(t *testing.T) received {
	t.Helper()
	var ev received
	line := s.next(t)
	for deadline := time.Now().Add(time.Second); strings.HasPrefix(line, ":"); line = s.next(t) {
		// A ping, then the blank line after it.
		if time.Now().After(deadline) {
			t.Fatal("only pings for 1s, want an event")
		}
		s.next(t)
	}
	if id, ok := strings.CutPrefix(line, "id:"); ok {
		ev.hasID = true
		ev.id, ev.fingerprint, _ = cutLast(strings.TrimPrefix(id, " "), ".")
		line = s.next(t)
		if line == "" {
			return ev // only an ID
		}
	}
	var ok bool
	if ev.name, ok = strings.CutPrefix(line, "event: "); !ok {
		t.Fatalf("line = %q, want an event's id or event line", line)
	}
	data, ok := strings.CutPrefix(s.next(t), "data: ")
	if !ok {
		t.Fatal("want an event's data line")
	}
	if err := json.Unmarshal([]byte(data), &ev.data); err != nil {
		t.Fatalf("decode %s: %v", data, err)
	}
	if blank := s.next(t); blank != "" {
		t.Fatalf("line = %q, want the blank line that ends the event", blank)
	}
	return ev
}

func TestHandlerSendsAllChannelsByDefault(t *testing.T) {
	t.Parallel()

	f := newFixture(t, time.Minute)
	s := f.open(t)
	f.send(t, insert("0/100", "orders"))

	// Both channels on orders, each with only its own columns. One change
	// is two events, which need IDs of their own: a client that received
	// only the first resumes with the second.
	for _, want := range []struct {
		id, channel string
		row         map[string]any
	}{
		{"0/100:0", "order_ids", map[string]any{"id": "7"}},
		{"0/100:1", "orders", map[string]any{"id": "7", "status": "paid"}},
	} {
		ev := s.nextEvent(t)
		if ev.id != want.id || ev.data.Channel != want.channel || !maps.Equal(ev.data.Row, want.row) {
			t.Errorf("event %s on %s with row %v, want %s on %s with row %v",
				ev.id, ev.data.Channel, ev.data.Row, want.id, want.channel, want.row)
		}
	}
}

func TestHandlerSendsOnlyRequestedChannels(t *testing.T) {
	t.Parallel()

	f := newFixture(t, time.Minute)
	// Names may be repeated, spaced, or split across parameters.
	s := f.openURL(t, f.url+"?channels="+url.QueryEscape("users, users")+"&channels=order_ids")

	f.send(t, insert("0/100", "orders"))
	if ev := s.nextEvent(t); ev.data.Channel != "order_ids" {
		t.Errorf("channel = %s, want order_ids", ev.data.Channel)
	}
	f.send(t, insert("0/200", "users"))
	// The orders channel's event for 0/100 would come first.
	if ev := s.nextEvent(t); ev.id != "0/200:0" || ev.data.Channel != "users" {
		t.Errorf("event %s on %s, want 0/200:0 on users", ev.id, ev.data.Channel)
	}
}

func TestHandlerSkipsTransactionsOnOtherChannels(t *testing.T) {
	t.Parallel()

	f := newFixture(t, time.Minute)
	s := f.openChannels(t, "users")
	f.send(t, insert("0/100", "orders")) // not for this client
	f.send(t, insert("0/200", "users"))

	if ev := s.nextEvent(t); ev.id != "0/200:0" {
		t.Errorf("first event id = %s, want 0/200:0: nothing is sent for other channels", ev.id)
	}
}

// TestHandlerFiltersRowsPerClient checks that each client on a filtered
// channel receives only the rows its claims allow.
func TestHandlerFiltersRowsPerClient(t *testing.T) {
	t.Parallel()

	f := newFixture(t, time.Minute)
	a := f.openAs(t, f.url+"?channels=org_users", "Org a")
	b := f.openAs(t, f.url+"?channels=org_users", "Org b")

	f.send(t, insertOrg("0/100", "users", "a"))
	f.send(t, insertOrg("0/200", "users", "b"))
	f.send(t, insertOrg("0/300", "users", "a"))

	for _, want := range []string{"0/100:0", "0/300:0"} {
		if ev := a.nextEvent(t); ev.id != want || ev.data.Channel != "org_users" {
			t.Errorf("org a: event %s on %s, want %s on org_users", ev.id, ev.data.Channel, want)
		}
	}
	if ev := b.nextEvent(t); ev.id != "0/200:0" {
		t.Errorf("org b: first event %s, want 0/200:0", ev.id)
	}
}

// TestHandlerDefaultLeavesOutUnavailableChannels checks that a client
// asking for no channel in particular gets those its claims allow.
func TestHandlerDefaultLeavesOutUnavailableChannels(t *testing.T) {
	t.Parallel()

	f := newFixture(t, time.Minute)
	s := f.open(t) // no claims: org_users is not available
	f.send(t, insertOrg("0/100", "users", "a"))
	f.send(t, insert("0/200", "orders"))

	if ev := s.nextEvent(t); ev.id != "0/100:0" || ev.data.Channel != "users" {
		t.Errorf("event %s on %s, want 0/100:0 on users", ev.id, ev.data.Channel)
	}
	// An org_users event for 0/100 would come next.
	if ev := s.nextEvent(t); ev.id != "0/200:0" {
		t.Errorf("event %s on %s, want 0/200:0", ev.id, ev.data.Channel)
	}
}

// TestHandlerEndsWhenTokenExpires checks that a stream ends when the
// client's claims expire, after delivering what came before.
func TestHandlerEndsWhenTokenExpires(t *testing.T) {
	t.Parallel()

	f := newFixture(t, time.Minute)
	s := f.openWith(t, f.url+"?channels=users", http.Header{"Expires-In": {"300ms"}})
	f.send(t, insert("0/100", "users"))
	if ev := s.nextEvent(t); ev.id != "0/100:0" {
		t.Fatalf("event %s, want 0/100:0", ev.id)
	}
	s.wantEnd(t)
	select {
	case <-f.handled:
	case <-time.After(time.Second):
		t.Fatal("handler still running after the token expired")
	}
}

// TestHandlerWithoutExpiry checks that claims without an expiry keep the
// stream open.
func TestHandlerWithoutExpiry(t *testing.T) {
	t.Parallel()

	f := newFixture(t, 50*time.Millisecond)
	s := f.openAs(t, f.url+"?channels=org_users", "Org a")
	for range 6 { // three heartbeats, 150ms: well past any accidental expiry
		if line := s.next(t); line != ": ping" && line != "" {
			t.Fatalf("line = %q, want pings", line)
		}
	}
}

func TestHandlerRefusesRequests(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name, query, authorization string
		status                     int
		body                       string
	}{
		{"unknown channel", "?channels=orders,nope", "", http.StatusBadRequest, `unknown channel "nope"`},
		{"bad credentials", "", "Basic x", http.StatusUnauthorized, "not authenticated"},
		{"channel not allowed", "?channels=org_users", "", http.StatusForbidden, `channel "org_users": not allowed`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			f := newFixture(t, time.Minute)
			req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, f.url+tc.query, nil)
			if err != nil {
				t.Fatal(err)
			}
			if tc.authorization != "" {
				req.Header.Set("Authorization", tc.authorization)
			}
			// The timeout covers reading the body, which would never end
			// if the request were accepted as a stream.
			resp, err := (&http.Client{Timeout: 2 * time.Second}).Do(req)
			if err != nil {
				t.Fatalf("GET: %v", err)
			}
			body, _ := io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			if resp.StatusCode != tc.status || !strings.Contains(string(body), tc.body) {
				t.Errorf("response %d %q, want %d containing %q", resp.StatusCode, body, tc.status, tc.body)
			}
			if got := resp.Header.Get("WWW-Authenticate"); (tc.status == http.StatusUnauthorized) != (got == "Bearer") {
				t.Errorf("WWW-Authenticate = %q on a %d response", got, resp.StatusCode)
			}
			select {
			case <-f.handled:
			case <-time.After(time.Second):
				t.Fatal("handler still running after refusing the request")
			}
			if got := f.hub.Len(); got != 0 {
				t.Errorf("hub has %d subscribers after a refused request, want 0", got)
			}
		})
	}
}

// TestHandlerOverHTTP2 checks that a stream outlives its write deadlines.
// On HTTP/2 a deadline is a timer that resets the stream when it fires, so
// one left in place after a write would end the stream before the next.
func TestHandlerOverHTTP2(t *testing.T) {
	t.Parallel()

	f := newFixtureWith(t, fixtureConfig{
		heartbeat: 50 * time.Millisecond,
		limits:    limits{writeTimeout: 20 * time.Millisecond}, // expires long before the next write
		http2:     true,
	})
	s := f.open(t)
	if s.resp.ProtoMajor != 2 {
		t.Fatalf("protocol = %s, want HTTP/2", s.resp.Proto)
	}

	for range 4 {
		if got := s.next(t); got != ": ping" {
			t.Fatalf("line = %q, want %q", got, ": ping")
		}
		if got := s.next(t); got != "" {
			t.Fatalf("line = %q, want a blank line after the ping", got)
		}
	}
	f.send(t, insert("0/100", "orders"))
	deadline := time.Now().Add(time.Second)
	for line := s.next(t); !strings.HasPrefix(line, "id: 0/100:0."); line = s.next(t) {
		if line != ": ping" && line != "" {
			t.Fatalf("line = %q, want pings until the event", line)
		}
		if time.Now().After(deadline) {
			t.Fatal("only pings for 1s after sending the event")
		}
	}
}

func TestHandlerHeartbeat(t *testing.T) {
	t.Parallel()

	s := newFixture(t, 20*time.Millisecond).open(t)
	if got := s.next(t); got != ": ping" {
		t.Fatalf("line = %q, want %q", got, ": ping")
	}
	if got := s.next(t); got != "" {
		t.Fatalf("line = %q, want a blank line after the ping", got)
	}
}

func TestHandlerEndsWhenHubStops(t *testing.T) {
	t.Parallel()

	f := newFixture(t, time.Minute)
	s := f.open(t)
	f.send(t, insert("0/100", "users"))
	if ev := s.nextEvent(t); ev.id != "0/100:0" {
		t.Fatalf("event %q, want the change at 0/100", ev.id)
	}
	f.mark(t, 0x200)
	f.stopHub()
	// Its last position, from which it can resume on the next server.
	if ev := s.nextEvent(t); ev.id != "0/200" || ev.name != "" {
		t.Errorf("event %q with ID %q, want only the ID 0/200", ev.name, ev.id)
	}
	s.wantEnd(t)
}

func TestHandlerStopsWhenClientDisconnects(t *testing.T) {
	t.Parallel()

	f := newFixture(t, time.Minute)
	s := f.open(t)
	if got := f.hub.Len(); got != 1 {
		t.Fatalf("hub has %d subscribers with one client connected, want 1", got)
	}

	s.cancel()
	select {
	case <-f.handled:
	case <-time.After(time.Second):
		t.Fatal("handler still running 1s after the client disconnected")
	}
	if got := f.hub.Len(); got != 0 {
		t.Errorf("hub has %d subscribers after the client left, want 0", got)
	}
}

func TestHandlerHead(t *testing.T) {
	t.Parallel()

	f := newFixture(t, time.Minute)

	// Send the request over a raw connection and keep it open, as a client
	// reusing connections would; Go's client closes it after this response.
	conn, err := net.Dial("tcp", f.addr)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	if _, err := io.WriteString(conn, "HEAD /events HTTP/1.1\r\nHost: pgcurrent\r\n\r\n"); err != nil {
		t.Fatalf("write request: %v", err)
	}
	_ = conn.SetReadDeadline(time.Now().Add(time.Second))
	resp, err := http.ReadResponse(bufio.NewReader(conn), &http.Request{Method: http.MethodHead})
	if err != nil {
		t.Fatalf("read response: %v", err)
	}
	_ = resp.Body.Close()
	if got := resp.Header.Get("Content-Type"); got != "text/event-stream" {
		t.Errorf("Content-Type = %q, want text/event-stream", got)
	}

	select {
	case <-f.handled:
	case <-time.After(time.Second):
		t.Fatal("handler still running 1s after answering HEAD")
	}
	if got := f.hub.Len(); got != 0 {
		t.Errorf("hub has %d subscribers after HEAD, want 0", got)
	}
}

func TestHandlerRejectsOtherMethods(t *testing.T) {
	t.Parallel()

	f := newFixture(t, time.Minute)
	resp, err := http.Post(f.url, "text/plain", strings.NewReader("x"))
	if err != nil {
		t.Fatalf("POST: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	_, _ = io.Copy(io.Discard, resp.Body)

	if resp.StatusCode != http.StatusMethodNotAllowed {
		t.Errorf("status = %d, want 405", resp.StatusCode)
	}
	if got := resp.Header.Get("Allow"); !strings.Contains(got, "GET") {
		t.Errorf("Allow = %q, want it to list GET", got)
	}
}

// TestHandlerHeadersTimeOut checks that a client that takes nothing, not
// even the response's headers, does not hold its handler: the first write
// has the write timeout too.
func TestHandlerHeadersTimeOut(t *testing.T) {
	t.Parallel()
	f := newFixtureWith(t, fixtureConfig{limits: limits{writeTimeout: 50 * time.Millisecond}})
	w := &stuckWriter{header: http.Header{}}
	done := make(chan struct{})
	go func() {
		defer close(done)
		f.events.ServeHTTP(w, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/events?channels=orders", nil))
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("the handler still waits on a client that takes nothing after 5s")
	}
}

// stuckWriter is a ResponseWriter to a client that takes nothing: a flush
// blocks until its write deadline, if one is set.
type stuckWriter struct {
	header   http.Header
	mu       sync.Mutex
	deadline time.Time
}

func (w *stuckWriter) Header() http.Header         { return w.header }
func (w *stuckWriter) WriteHeader(int)             {}
func (w *stuckWriter) Write(p []byte) (int, error) { return len(p), nil }

func (w *stuckWriter) SetWriteDeadline(t time.Time) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.deadline = t
	return nil
}

func (w *stuckWriter) FlushError() error {
	w.mu.Lock()
	deadline := w.deadline
	w.mu.Unlock()
	if deadline.IsZero() {
		select {} // as long as the client takes nothing
	}
	time.Sleep(time.Until(deadline))
	return os.ErrDeadlineExceeded
}
