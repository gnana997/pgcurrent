package main

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
)

// TestServeReturnsHTTPServerError checks that serve stops replication and
// returns the error when the HTTP server fails.
func TestServeReturnsHTTPServerError(t *testing.T) {
	t.Parallel()

	// A database that accepts connections but never answers, so replication
	// is still connecting when the server fails.
	db, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	go func() {
		for {
			conn, err := db.Accept()
			if err != nil {
				return
			}
			t.Cleanup(func() { _ = conn.Close() })
		}
	}()

	// Serving on a closed listener fails at once.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	_ = ln.Close()

	served := make(chan error, 1)
	go func() {
		served <- serve(t.Context(), slog.New(slog.DiscardHandler), ln, options{
			dbURL: "postgres://pgcurrent@" + db.Addr().String() + "/app?sslmode=disable",
		})
	}()
	select {
	case err := <-served:
		if err == nil || !strings.Contains(err.Error(), "http server") {
			t.Errorf("serve returned %v, want the HTTP server's error", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("serve did not return within 5s of the HTTP server failing")
	}
}

// TestServeIntegration runs the whole program against a real database: a
// row inserted into Postgres must reach an SSE client and stdout, and
// cancelling the context must end the client's stream and stop serve.
// It is skipped unless PGCURRENT_TEST_DB is set.
func TestServeIntegration(t *testing.T) {
	dsn := os.Getenv("PGCURRENT_TEST_DB")
	if dsn == "" {
		t.Skip("PGCURRENT_TEST_DB not set; skipping integration test")
	}

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	ln, err := net.Listen("tcp", "127.0.0.1:0") // any free port
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	suffix := time.Now().UnixNano()
	var stdout bytes.Buffer // read only after serve has returned
	served := make(chan error, 1)
	go func() {
		served <- serve(ctx, slog.New(slog.DiscardHandler), ln, options{
			dbURL:  dsn,
			slot:   fmt.Sprintf("pgcurrent_test_%d", suffix),
			stdout: &stdout,
		})
	}()

	// Connect a client, and collect the data lines it receives.
	resp, err := http.Get("http://" + ln.Addr().String() + "/events")
	if err != nil {
		t.Fatalf("GET /events: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	data := make(chan string)
	go func() {
		defer close(data)
		r := bufio.NewReader(resp.Body)
		for {
			line, err := r.ReadString('\n')
			if err != nil {
				return
			}
			if s, ok := strings.CutPrefix(line, "data: "); ok {
				data <- s
			}
		}
	}()

	db, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	t.Cleanup(func() { _ = db.Close(context.Background()) })
	prefix := fmt.Sprintf("serve-test-%d-", suffix)
	t.Cleanup(func() {
		if _, err := db.Exec(context.Background(), `DELETE FROM orders WHERE item LIKE $1`, prefix+"%"); err != nil {
			t.Errorf("cleanup: %v", err)
		}
	})

	// Replication starts in the background, and a row inserted before its
	// slot exists is never sent. Insert a new row every half second until
	// one arrives.
	var item string
	tick := time.NewTicker(500 * time.Millisecond)
	defer tick.Stop()
	deadline := time.After(15 * time.Second)
	for n := 0; item == ""; {
		select {
		case <-tick.C:
			n++
			if _, err := db.Exec(ctx, `INSERT INTO orders (user_id, item, amount) VALUES ('test', $1, 1)`,
				fmt.Sprintf("%s%d", prefix, n)); err != nil {
				t.Fatalf("insert: %v", err)
			}
		case line, ok := <-data:
			if !ok {
				t.Fatal("stream ended before any inserted row arrived")
			}
			if i := strings.Index(line, prefix); i >= 0 {
				item = line[i : i+strings.IndexByte(line[i:], '"')]
			}
		case <-deadline:
			t.Fatal("no inserted row arrived over SSE within 15s")
		}
	}

	cancel()
	select {
	case err := <-served:
		if !errors.Is(err, context.Canceled) {
			t.Errorf("serve returned %v, want context.Canceled", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("serve did not return within 10s of cancel")
	}
	// The client's stream ends with the server.
	ended := time.After(time.Second)
	for open := true; open; {
		select {
		case _, open = <-data:
		case <-ended:
			t.Fatal("client stream still open 1s after serve returned")
		}
	}

	if !strings.Contains(stdout.String(), `"item":"`+item+`"`) {
		t.Errorf("stdout does not contain the row %q:\n%s", item, stdout.String())
	}
}
