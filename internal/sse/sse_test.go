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
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gnana997/pgcurrent/internal/change"
	"github.com/gnana997/pgcurrent/internal/channel"
	"github.com/gnana997/pgcurrent/internal/hub"
)

// testChannels has two channels on one table and one on another.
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
`

func parseChannels(t *testing.T) *channel.Set {
	t.Helper()
	set, err := channel.Parse(strings.NewReader(testChannels))
	if err != nil {
		t.Fatalf("parse channels: %v", err)
	}
	return set
}

// insert returns a transaction at lsn with one insert into table.
func insert(lsn, table string) *change.Transaction {
	return &change.Transaction{
		XID: 1, LSN: lsn, CommitTime: time.Date(2026, 12, 23, 4, 5, 40, 0, time.UTC),
		Events: []change.Event{{
			Op: change.Insert, Schema: "public", Table: table,
			New: map[string]any{"id": "7", "status": "paid", "name": "x"},
		}},
	}
}

func TestWriteEvent(t *testing.T) {
	t.Parallel()

	batch := &channel.Batch{
		LSN:        "0/1A2B3C8",
		CommitTime: time.Date(2026, 12, 23, 4, 5, 40, 0, time.UTC),
		Changes: []channel.Change{{
			Channel: "orders",
			Event: change.Event{
				Op: change.Insert, Schema: "public", Table: "orders",
				New: map[string]any{"id": "7", "status": "two\nlines"},
			},
		}},
	}

	var buf bytes.Buffer
	if err := writeEvent(&buf, batch, batch.Changes); err != nil {
		t.Fatalf("writeEvent: %v", err)
	}
	// The newline inside the status is escaped by JSON, so the data stays
	// on one line.
	const want = "id: 0/1A2B3C8\n" +
		`data: {"lsn":"0/1A2B3C8","commit_time":"2026-12-23T04:05:40Z","changes":[` +
		`{"channel":"orders","op":"insert","schema":"public","table":"orders","new":{"id":"7","status":"two\nlines"}}]}` + "\n\n"
	if got := buf.String(); got != want {
		t.Errorf("event =\n%q\nwant\n%q", got, want)
	}
}

func TestWriteEventEncodeError(t *testing.T) {
	t.Parallel()

	batch := &channel.Batch{Changes: []channel.Change{{Event: change.Event{New: map[string]any{"bad": make(chan int)}}}}}
	var buf bytes.Buffer
	err := writeEvent(&buf, batch, batch.Changes)
	if !errors.Is(err, errEncode) {
		t.Fatalf("error = %v, want errEncode", err)
	}
	if buf.Len() != 0 {
		t.Errorf("wrote %q for a transaction that cannot be encoded, want nothing", buf.String())
	}
}

// fixture is a running hub served over HTTP at /events, the way the
// command serves it.
type fixture struct {
	hub      *hub.Hub[*channel.Batch]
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
	heartbeat    time.Duration
	writeTimeout time.Duration
	http2        bool // serve over TLS with HTTP/2 instead of plain HTTP/1.1
}

func newFixture(t *testing.T, heartbeat time.Duration) *fixture {
	t.Helper()
	return newFixtureWith(t, fixtureConfig{heartbeat: heartbeat, writeTimeout: clientWriteTimeout})
}

func newFixtureWith(t *testing.T, cfg fixtureConfig) *fixture {
	t.Helper()

	f := &fixture{
		hub:      hub.New[*channel.Batch](8),
		channels: parseChannels(t),
		in:       make(chan *channel.Batch),
		handled:  make(chan struct{}),
	}
	hubDone := make(chan struct{})
	go func() {
		f.hub.Run(f.in)
		close(hubDone)
	}()

	events := handler(slog.New(slog.DiscardHandler), f.hub, f.channels, cfg.heartbeat, cfg.writeTimeout)
	first := true
	mux := http.NewServeMux()
	mux.Handle("GET /events", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		events.ServeHTTP(w, r)
		if first { // the tests make one streaming request each
			first = false
			close(f.handled)
		}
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
	return f
}

// stopHub closes the hub's input. It may be called more than once.
func (f *fixture) stopHub() {
	f.stopOnce.Do(func() { close(f.in) })
}

// send routes tx to the channels, as the command does, and hands the
// result to the hub, failing the test if the hub does not take it.
func (f *fixture) send(t *testing.T, tx *change.Transaction) {
	t.Helper()
	batch := f.channels.Route(tx)
	if batch == nil {
		t.Fatalf("transaction %s matches no channel", tx.LSN)
	}
	select {
	case f.in <- batch:
	case <-time.After(2 * time.Second):
		t.Fatal("hub did not take the transaction within 2s")
	}
}

// stream is an open /events response, read line by line in the background
// so that every read in a test can have a deadline.
type stream struct {
	resp   *http.Response
	lines  chan string // closed at the end of the response
	cancel context.CancelFunc
}

func (f *fixture) open(t *testing.T) *stream {
	t.Helper()
	return f.openURL(t, f.url)
}

// openChannels opens the stream for the given channels query parameter.
func (f *fixture) openChannels(t *testing.T, channels string) *stream {
	t.Helper()
	return f.openURL(t, f.url+"?channels="+url.QueryEscape(channels))
}

func (f *fixture) openURL(t *testing.T, target string) *stream {
	t.Helper()

	ctx, cancel := context.WithCancel(t.Context())
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, target, nil)
	if err != nil {
		t.Fatalf("new request: %v", err)
	}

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

	s := &stream{resp: resp, lines: make(chan string), cancel: cancel}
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
func (s *stream) next(t *testing.T) string {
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
func (s *stream) wantEnd(t *testing.T) {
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
		f.send(t, insert(lsn, "orders"))
		if got, want := s.next(t), "id: "+lsn; got != want {
			t.Fatalf("line = %q, want %q", got, want)
		}
		if got := s.next(t); !strings.HasPrefix(got, `data: {"lsn":"`+lsn+`"`) {
			t.Fatalf("line = %q, want the transaction's data", got)
		}
		if got := s.next(t); got != "" {
			t.Fatalf("line = %q, want the blank line that ends the event", got)
		}
	}
}

// nextEvent reads one event and returns its id and decoded data.
func (s *stream) nextEvent(t *testing.T) (id string, msg message) {
	t.Helper()
	id, ok := strings.CutPrefix(s.next(t), "id: ")
	if !ok {
		t.Fatal("want an event's id line")
	}
	data, ok := strings.CutPrefix(s.next(t), "data: ")
	if !ok {
		t.Fatal("want an event's data line")
	}
	if err := json.Unmarshal([]byte(data), &msg); err != nil {
		t.Fatalf("decode %s: %v", data, err)
	}
	if blank := s.next(t); blank != "" {
		t.Fatalf("line = %q, want the blank line that ends the event", blank)
	}
	return id, msg
}

// channelsOf returns the channel of each change in msg, in order.
func channelsOf(msg message) []string {
	var names []string
	for _, c := range msg.Changes {
		names = append(names, c.Channel)
	}
	return names
}

func TestHandlerSendsAllChannelsByDefault(t *testing.T) {
	t.Parallel()

	f := newFixture(t, time.Minute)
	s := f.open(t)
	f.send(t, insert("0/100", "orders"))

	_, msg := s.nextEvent(t)
	// Both channels on orders, each with only its own columns.
	if got := channelsOf(msg); !slices.Equal(got, []string{"order_ids", "orders"}) {
		t.Fatalf("channels = %v, want [order_ids orders]", got)
	}
	for _, c := range msg.Changes {
		want := map[string]any{"id": "7", "status": "paid"}
		if c.Channel == "order_ids" {
			want = map[string]any{"id": "7"}
		}
		if !maps.Equal(c.New, want) {
			t.Errorf("%s: new = %v, want %v", c.Channel, c.New, want)
		}
	}
}

func TestHandlerSendsOnlyRequestedChannels(t *testing.T) {
	t.Parallel()

	f := newFixture(t, time.Minute)
	// Names may be repeated, spaced, or split across parameters.
	s := f.openURL(t, f.url+"?channels="+url.QueryEscape("users, users")+"&channels=order_ids")

	f.send(t, insert("0/100", "orders"))
	if _, msg := s.nextEvent(t); !slices.Equal(channelsOf(msg), []string{"order_ids"}) {
		t.Errorf("channels = %v, want [order_ids]", channelsOf(msg))
	}
	f.send(t, insert("0/200", "users"))
	if _, msg := s.nextEvent(t); !slices.Equal(channelsOf(msg), []string{"users"}) {
		t.Errorf("channels = %v, want [users]", channelsOf(msg))
	}
}

func TestHandlerSkipsTransactionsOnOtherChannels(t *testing.T) {
	t.Parallel()

	f := newFixture(t, time.Minute)
	s := f.openChannels(t, "users")
	f.send(t, insert("0/100", "orders")) // not for this client
	f.send(t, insert("0/200", "users"))

	if id, _ := s.nextEvent(t); id != "0/200" {
		t.Errorf("first event id = %s, want 0/200: nothing is sent for other channels", id)
	}
}

func TestHandlerRejectsUnknownChannel(t *testing.T) {
	t.Parallel()

	f := newFixture(t, time.Minute)
	// The timeout covers reading the body, which would never end if the
	// request were accepted as a stream.
	resp, err := (&http.Client{Timeout: 2 * time.Second}).Get(f.url + "?channels=orders,nope")
	if err != nil {
		t.Fatalf("GET: %v", err)
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()

	if resp.StatusCode != http.StatusBadRequest {
		t.Errorf("status = %d, want 400", resp.StatusCode)
	}
	if !strings.Contains(string(body), `unknown channel "nope"`) {
		t.Errorf("body = %q, want it to name the unknown channel", body)
	}
	select {
	case <-f.handled:
	case <-time.After(time.Second):
		t.Fatal("handler still running after rejecting the request")
	}
	if got := f.hub.Len(); got != 0 {
		t.Errorf("hub has %d subscribers after a rejected request, want 0", got)
	}
}

// TestHandlerOverHTTP2 checks that a stream outlives its write deadlines.
// On HTTP/2 a deadline is a timer that resets the stream when it fires, so
// one left in place after a write would end the stream before the next.
func TestHandlerOverHTTP2(t *testing.T) {
	t.Parallel()

	f := newFixtureWith(t, fixtureConfig{
		heartbeat:    50 * time.Millisecond,
		writeTimeout: 20 * time.Millisecond, // expires long before the next write
		http2:        true,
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
	for line := s.next(t); line != "id: 0/100"; line = s.next(t) {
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
	f.stopHub()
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
