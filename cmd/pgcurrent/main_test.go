package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"fmt"
	"log/slog"
	"math/big"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/gnana997/pgcurrent/internal/channel"
)

// testConfig defines a channel on the development database's orders table.
const testConfig = `
channels:
  orders:
    table: public.orders
    columns: [id, item, status]
`

func testChannels(t *testing.T) *channel.Set {
	t.Helper()
	set, err := channel.Parse(strings.NewReader(testConfig))
	if err != nil {
		t.Fatalf("parse channels: %v", err)
	}
	// What run would find with channel.Check.
	set, err = set.WithTables(map[string]channel.Table{"public.orders": {
		PK:              []string{"id"},
		ReplicaIdentity: "default",
		Types:           map[string]string{"id": "int8", "item": "text", "status": "text"},
	}})
	if err != nil {
		t.Fatalf("add tables: %v", err)
	}
	return set
}

// writeConfig writes config to a file and returns its path.
func writeConfig(t *testing.T, config string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "pgcurrent.yaml")
	if err := os.WriteFile(path, []byte(config), 0o600); err != nil {
		t.Fatalf("write config: %v", err)
	}
	return path
}

// silentDB returns the URL of a database that accepts connections but never
// answers, so that serve can run its HTTP server without Postgres:
// replication keeps connecting until serve stops it.
func silentDB(t *testing.T) string {
	t.Helper()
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
	return "postgres://pgcurrent@" + db.Addr().String() + "/app?sslmode=disable"
}

func TestServeDemoPage(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		demo bool
		want int
	}{
		{demo: true, want: http.StatusOK},
		{demo: false, want: http.StatusNotFound},
	} {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("listen: %v", err)
		}
		dbURL := silentDB(t)
		channels := testChannels(t)
		ctx, cancel := context.WithCancel(t.Context())
		served := make(chan error, 1)
		go func() {
			served <- serve(ctx, slog.New(slog.DiscardHandler), ln, nil, options{channels: channels, dbURL: dbURL, demo: tc.demo})
		}()

		resp, err := (&http.Client{Timeout: 2 * time.Second}).Get("http://" + ln.Addr().String() + "/")
		if err != nil {
			t.Fatalf("demo=%v: GET /: %v", tc.demo, err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != tc.want {
			t.Errorf("demo=%v: GET / status = %d, want %d", tc.demo, resp.StatusCode, tc.want)
		}

		cancel()
		select {
		case <-served:
		case <-time.After(5 * time.Second):
			t.Fatalf("demo=%v: serve did not return within 5s of cancel", tc.demo)
		}
	}
}

// TestServeReturnsHTTPServerError checks that serve stops replication and
// returns the error when the HTTP server fails.
func TestServeReturnsHTTPServerError(t *testing.T) {
	t.Parallel()

	// Serving on a closed listener fails at once.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	_ = ln.Close()

	dbURL := silentDB(t)
	channels := testChannels(t)
	served := make(chan error, 1)
	go func() {
		served <- serve(t.Context(), slog.New(slog.DiscardHandler), ln, nil, options{channels: channels, dbURL: dbURL})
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

// writeCert writes a new self-signed certificate for 127.0.0.1 and its
// private key to PEM files, and returns their paths and a pool trusting the
// certificate.
func writeCert(t *testing.T) (certFile, keyFile string, roots *x509.CertPool) {
	t.Helper()

	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate key: %v", err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "pgcurrent test"},
		IPAddresses:  []net.IP{net.IPv4(127, 0, 0, 1)},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatalf("create certificate: %v", err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatalf("parse certificate: %v", err)
	}
	keyDER, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		t.Fatalf("marshal key: %v", err)
	}

	dir := t.TempDir()
	certFile = filepath.Join(dir, "cert.pem")
	keyFile = filepath.Join(dir, "key.pem")
	writePEM(t, certFile, "CERTIFICATE", der)
	writePEM(t, keyFile, "PRIVATE KEY", keyDER)

	roots = x509.NewCertPool()
	roots.AddCert(cert)
	return certFile, keyFile, roots
}

func writePEM(t *testing.T, path, blockType string, der []byte) {
	t.Helper()
	data := pem.EncodeToMemory(&pem.Block{Type: blockType, Bytes: der})
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatalf("write %s: %v", path, err)
	}
}

func TestLoadTLS(t *testing.T) {
	t.Parallel()

	certFile, keyFile, _ := writeCert(t)
	otherCert, _, _ := writeCert(t)
	missing := filepath.Join(t.TempDir(), "missing.pem")

	t.Run("neither set serves plain HTTP", func(t *testing.T) {
		cfg, err := loadTLS("", "")
		if cfg != nil || err != nil {
			t.Errorf("loadTLS = %v, %v; want nil, nil", cfg, err)
		}
	})
	t.Run("certificate and key", func(t *testing.T) {
		cfg, err := loadTLS(certFile, keyFile)
		if err != nil {
			t.Fatalf("loadTLS: %v", err)
		}
		if len(cfg.Certificates) != 1 {
			t.Errorf("got %d certificates, want 1", len(cfg.Certificates))
		}
		if cfg.MinVersion != tls.VersionTLS12 {
			t.Errorf("MinVersion = %#x, want TLS 1.2", cfg.MinVersion)
		}
	})
	for _, tc := range []struct {
		name, cert, key, want string
	}{
		{"only a certificate", certFile, "", "must be set together"},
		{"only a key", "", keyFile, "must be set together"},
		{"missing file", missing, keyFile, "load TLS certificate"},
		{"key for another certificate", otherCert, keyFile, "load TLS certificate"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg, err := loadTLS(tc.cert, tc.key)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Errorf("loadTLS = %v, %v; want an error containing %q", cfg, err, tc.want)
			}
		})
	}
}

// TestRunChecksTLSFirst checks that a bad TLS setting is reported before
// anything is started: nothing listens on the database address.
func TestRunChecksTLSFirst(t *testing.T) {
	t.Parallel()

	certFile, _, _ := writeCert(t)
	err := run(t.Context(), slog.New(slog.DiscardHandler), options{
		dbURL:   "postgres://pgcurrent@127.0.0.1:1/app",
		addr:    "127.0.0.1:0",
		tlsCert: certFile,
	})
	if err == nil || !strings.Contains(err.Error(), "must be set together") {
		t.Errorf("run returned %v, want the TLS error", err)
	}
}

// TestRunChecksConfigFirst checks that a missing or invalid configuration is
// reported at once, before connecting to the database: the database here
// never answers, so connecting would take until the check's timeout.
func TestRunChecksConfigFirst(t *testing.T) {
	t.Parallel()

	dbURL := silentDB(t)
	for _, tc := range []struct {
		name, config, want string
	}{
		{"no config", "", "-config is required"},
		{"missing file", filepath.Join(t.TempDir(), "missing.yaml"), "read config"},
		{"invalid config", writeConfig(t, "channels:\n  a:\n    table: orders\n"), "columns"},
		{
			"filter without authentication",
			writeConfig(t, "channels:\n  mine:\n    table: orders\n    columns: [id]\n    filter:\n      user_id: { claim: sub }\n"),
			`channel "mine": filters need client authentication`,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			done := make(chan error, 1)
			go func() {
				done <- run(t.Context(), slog.New(slog.DiscardHandler), options{
					dbURL: dbURL, addr: "127.0.0.1:0", config: tc.config,
				})
			}()
			select {
			case err := <-done:
				if err == nil || !strings.Contains(err.Error(), tc.want) {
					t.Errorf("run returned %v, want an error containing %q", err, tc.want)
				}
			case <-time.After(2 * time.Second):
				t.Fatal("run still running after 2s: it did not reject the configuration first")
			}
		})
	}
}

// TestRunChecksChannelsIntegration checks that run refuses to start when a
// channel does not match the database. It is skipped unless
// PGCURRENT_TEST_DB is set.
func TestRunChecksChannelsIntegration(t *testing.T) {
	dsn := os.Getenv("PGCURRENT_TEST_DB")
	if dsn == "" {
		t.Skip("PGCURRENT_TEST_DB not set; skipping integration test")
	}
	// The deadline ends run if it starts serving instead of failing.
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	err := run(ctx, slog.New(slog.DiscardHandler), options{
		dbURL:       dsn,
		addr:        "127.0.0.1:0",
		publication: "pgcurrent",
		config:      writeConfig(t, "channels:\n  a:\n    table: orders\n    columns: [id, no_such_column]\n"),
	})
	if err == nil || !strings.Contains(err.Error(), `check channels: channel "a": column "no_such_column"`) {
		t.Errorf("run returned %v, want the channel check's error", err)
	}
}

// TestRunIntegration checks that run, from its flags to the stream, sends
// events identified by the primary keys it finds in the database.
func TestRunIntegration(t *testing.T) {
	dsn := os.Getenv("PGCURRENT_TEST_DB")
	if dsn == "" {
		t.Skip("PGCURRENT_TEST_DB not set; skipping integration test")
	}

	// run listens itself, so find a free port for it.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	suffix := time.Now().UnixNano()
	done := make(chan error, 1)
	go func() {
		done <- run(ctx, slog.New(slog.DiscardHandler), options{
			dbURL:       dsn,
			addr:        addr,
			publication: "pgcurrent",
			slot:        fmt.Sprintf("pgcurrent_run_test_%d", suffix),
			config:      writeConfig(t, "channels:\n  orders:\n    table: orders\n    columns: [id, item]\n"),
		})
	}()

	// run checks the channels before serving; wait until it answers.
	var data <-chan string
	for start := time.Now(); data == nil; {
		if resp, err := http.Head("http://" + addr + "/events"); err == nil {
			_ = resp.Body.Close()
			data = openEvents(t, "http://"+addr+"/events")
			break
		}
		select {
		case err := <-done:
			t.Fatalf("run returned %v before serving", err)
		case <-time.After(50 * time.Millisecond):
		}
		if time.Since(start) > 10*time.Second {
			t.Fatal("run not serving within 10s")
		}
	}

	event, line := insertUntilReceived(t, ctx, dsn, data, fmt.Sprintf("run-test-%d-", suffix))
	if event != "insert" || !strings.Contains(line, `"pk":{"id":"`) {
		t.Errorf("event %q with %s, want an insert with the row's key", event, line)
	}

	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Errorf("run returned %v, want context.Canceled", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("run did not return within 10s of cancel")
	}
}

// openEvents connects to the stream at url and returns its event and data
// lines, in a channel that is closed when the stream ends.
func openEvents(t *testing.T, url string) <-chan string {
	t.Helper()
	resp, err := http.Get(url)
	if err != nil {
		t.Fatalf("GET %s: %v", url, err)
	}
	t.Cleanup(func() { _ = resp.Body.Close() })
	lines := make(chan string)
	go func() {
		defer close(lines)
		r := bufio.NewReader(resp.Body)
		for {
			line, err := r.ReadString('\n')
			if err != nil {
				return
			}
			if strings.HasPrefix(line, "event: ") || strings.HasPrefix(line, "data: ") {
				lines <- strings.TrimSuffix(line, "\n")
			}
		}
	}()
	return lines
}

// insertUntilReceived inserts rows into orders, with items starting with
// prefix, until one arrives on lines, and returns its event name and data
// line. Replication starts in the background, and a row inserted before its
// slot exists is never sent, so a new row is inserted every half second.
// The rows are deleted when the test ends.
func insertUntilReceived(t *testing.T, ctx context.Context, dsn string, lines <-chan string, prefix string) (event, data string) {
	t.Helper()
	db, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	t.Cleanup(func() {
		if _, err := db.Exec(context.Background(), `DELETE FROM orders WHERE item LIKE $1`, prefix+"%"); err != nil {
			t.Errorf("cleanup: %v", err)
		}
		_ = db.Close(context.Background())
	})

	tick := time.NewTicker(500 * time.Millisecond)
	defer tick.Stop()
	deadline := time.After(15 * time.Second)
	for n := 0; ; {
		select {
		case <-tick.C:
			n++
			if _, err := db.Exec(ctx, `INSERT INTO orders (user_id, item, amount) VALUES ('test', $1, 1)`,
				fmt.Sprintf("%s%d", prefix, n)); err != nil {
				t.Fatalf("insert: %v", err)
			}
		case line, ok := <-lines:
			if !ok {
				t.Fatal("stream ended before any inserted row arrived")
			}
			if name, ok := strings.CutPrefix(line, "event: "); ok {
				event = name // the data line follows
			} else if strings.Contains(line, prefix) {
				return event, line
			}
		case <-deadline:
			t.Fatal("no inserted row arrived over SSE within 15s")
		}
	}
}

// TestServeHTTPS checks that with a TLS configuration, serve streams events
// over HTTPS, with HTTP/2 offered to clients that support it.
func TestServeHTTPS(t *testing.T) {
	t.Parallel()

	certFile, keyFile, roots := writeCert(t)
	tlsConfig, err := loadTLS(certFile, keyFile)
	if err != nil {
		t.Fatalf("loadTLS: %v", err)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}

	dbURL := silentDB(t)
	channels := testChannels(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	served := make(chan error, 1)
	go func() {
		served <- serve(ctx, slog.New(slog.DiscardHandler), ln, tlsConfig, options{channels: channels, dbURL: dbURL})
	}()

	url := "https://" + ln.Addr().String() + "/events"
	for _, tc := range []struct {
		name      string
		http2     bool
		wantProto int
	}{
		{"HTTP/2", true, 2},
		{"HTTP/1.1", false, 1},
	} {
		transport := &http.Transport{
			TLSClientConfig:   &tls.Config{RootCAs: roots},
			ForceAttemptHTTP2: tc.http2,
		}
		defer transport.CloseIdleConnections()
		resp, err := (&http.Client{Transport: transport, Timeout: 2 * time.Second}).Get(url)
		if err != nil {
			t.Fatalf("%s: GET %s: %v", tc.name, url, err)
		}
		_ = resp.Body.Close()
		if resp.ProtoMajor != tc.wantProto {
			t.Errorf("%s: protocol = %s", tc.name, resp.Proto)
		}
		if got := resp.Header.Get("Content-Type"); resp.StatusCode != http.StatusOK || got != "text/event-stream" {
			t.Errorf("%s: status %d, Content-Type %q; want 200 and text/event-stream", tc.name, resp.StatusCode, got)
		}
	}

	// Plain HTTP to the HTTPS port is refused.
	resp, err := http.Get("http://" + ln.Addr().String() + "/events")
	if err != nil {
		t.Fatalf("plain GET: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Errorf("plain HTTP status = %d, want 400", resp.StatusCode)
	}

	cancel()
	select {
	case err := <-served:
		if !errors.Is(err, context.Canceled) {
			t.Errorf("serve returned %v, want context.Canceled", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("serve did not return within 5s of cancel")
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

	// A publication of its own, without the status column: if serve
	// streamed from the default publication instead, status would appear.
	publication := fmt.Sprintf("pgcurrent_serve_test_%d", suffix)
	admin, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	if _, err := admin.Exec(ctx, "CREATE PUBLICATION "+publication+" FOR TABLE orders (id, user_id, item, amount)"); err != nil {
		t.Fatalf("create publication: %v", err)
	}
	t.Cleanup(func() {
		if _, err := admin.Exec(context.Background(), "DROP PUBLICATION "+publication); err != nil {
			t.Errorf("drop publication: %v", err)
		}
		_ = admin.Close(context.Background())
	})

	var stdout bytes.Buffer // read only after serve has returned
	channels := testChannels(t)
	served := make(chan error, 1)
	go func() {
		served <- serve(ctx, slog.New(slog.DiscardHandler), ln, nil, options{
			channels:    channels,
			dbURL:       dsn,
			publication: publication,
			slot:        fmt.Sprintf("pgcurrent_test_%d", suffix),
			stdout:      &stdout,
		})
	}()

	data := openEvents(t, "http://"+ln.Addr().String()+"/events")
	prefix := fmt.Sprintf("serve-test-%d-", suffix)
	event, line := insertUntilReceived(t, ctx, dsn, data, prefix)
	i := strings.Index(line, prefix)
	item := line[i : i+strings.IndexByte(line[i:], '"')]
	if event != "insert" || !strings.Contains(line, `"channel":"orders","pk":{"id":"`) {
		t.Errorf("event %q with %s, want an insert on orders with the row's key", event, line)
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
	if strings.Contains(stdout.String(), `"status"`) {
		t.Errorf("stdout contains status, which the test's publication leaves out:\n%s", stdout.String())
	}
}
