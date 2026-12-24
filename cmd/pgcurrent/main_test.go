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
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"log/slog"
	"math/big"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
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

func TestBaseURL(t *testing.T) {
	for _, tt := range []struct {
		scheme, addr, want string
	}{
		{"http", "127.0.0.1:8080", "http://127.0.0.1:8080"},
		{"http", "[::]:8080", "http://localhost:8080"},    // every interface, as in a container
		{"http", "0.0.0.0:8080", "http://localhost:8080"}, // every IPv4 interface
		{"https", "[::1]:8443", "https://[::1]:8443"},
		{"http", "192.0.2.7:80", "http://192.0.2.7:80"},
	} {
		addr, err := net.ResolveTCPAddr("tcp", tt.addr)
		if err != nil {
			t.Fatal(err)
		}
		if got := baseURL(tt.scheme, addr); got != tt.want {
			t.Errorf("baseURL(%q, %s) = %q, want %q", tt.scheme, tt.addr, got, tt.want)
		}
	}
}

func TestServeDemoPage(t *testing.T) {
	t.Parallel()

	sign := func(sub string, _ time.Duration) (string, error) { return "token-for-" + sub, nil }
	for _, tc := range []struct {
		demo       bool
		signIn     func(string, time.Duration) (string, error)
		wantPage   int
		wantSignIn int
	}{
		{demo: true, signIn: sign, wantPage: http.StatusOK, wantSignIn: http.StatusNoContent},
		// Without the development secret, there is no sign-in: the page's
		// handler answers for every other path.
		{demo: true, wantPage: http.StatusOK, wantSignIn: http.StatusNotFound},
		{demo: false, signIn: sign, wantPage: http.StatusNotFound, wantSignIn: http.StatusNotFound},
	} {
		name := fmt.Sprintf("demo=%v signIn=%v", tc.demo, tc.signIn != nil)
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("listen: %v", err)
		}
		dbURL := silentDB(t)
		channels := testChannels(t)
		ctx, cancel := context.WithCancel(t.Context())
		served := make(chan error, 1)
		go func() {
			served <- serve(ctx, slog.New(slog.DiscardHandler), ln, nil,
				options{channels: channels, dbURL: dbURL, demo: tc.demo, signIn: tc.signIn, cookie: "session"})
		}()

		client := &http.Client{Timeout: 2 * time.Second}
		base := "http://" + ln.Addr().String()
		for path, want := range map[string]int{"/": tc.wantPage, "/sign-in": tc.wantSignIn} {
			resp, err := client.Get(base + path)
			if err != nil {
				t.Fatalf("%s: GET %s: %v", name, path, err)
			}
			_ = resp.Body.Close()
			if resp.StatusCode != want {
				t.Errorf("%s: GET %s status = %d, want %d", name, path, resp.StatusCode, want)
			}
		}
		if tc.demo && tc.signIn != nil {
			resp, err := client.PostForm(base+"/sign-in", url.Values{"sub": {"alice"}})
			if err != nil {
				t.Fatalf("%s: POST /sign-in: %v", name, err)
			}
			_ = resp.Body.Close()
			if c := resp.Cookies(); resp.StatusCode != http.StatusNoContent || len(c) != 1 ||
				c[0].Name != "session" || c[0].Value != "token-for-alice" || c[0].Secure {
				t.Errorf("%s: POST /sign-in = %d with cookies %v, want 204 and session=token-for-alice", name, resp.StatusCode, c)
			}
		}

		cancel()
		select {
		case <-served:
		case <-time.After(5 * time.Second):
			t.Fatalf("%s: serve did not return within 5s of cancel", name)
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
			"auth secret not set",
			writeConfig(t, "auth:\n  jwt:\n    hs256_secret_env: PGCURRENT_TEST_UNSET\nchannels:\n  a:\n    table: orders\n    columns: [id]\n"),
			"environment variable PGCURRENT_TEST_UNSET is not set",
		},
		{
			"filter without authentication",
			writeConfig(t, "channels:\n  mine:\n    table: orders\n    columns: [id]\n    filter:\n      user_id: { claim: sub }\n"),
			`channel "mine" has a filter, whose values come from clients' claims; configure auth`,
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
	suffix := time.Now().UnixNano()
	prefix := fmt.Sprintf("run-test-%d-", suffix)
	cleanupRows(t, dsn, prefix)
	addr, stop := startRun(t, options{
		dbURL:         dsn,
		publication:   "pgcurrent",
		slot:          fmt.Sprintf("pgcurrent_run_test_%d", suffix),
		temporarySlot: true,
		config:        writeConfig(t, "channels:\n  orders:\n    table: orders\n    columns: [id, item]\n"),
	})

	data := openEvents(t, "http://"+addr+"/events", nil)
	event, line := insertUntilReceived(t, t.Context(), dsn, data, prefix)
	if event != "insert" || !strings.Contains(line, `"pk":{"id":"`) {
		t.Errorf("event %q with %s, want an insert with the row's key", event, line)
	}
	stop()
}

// TestRunRefusesTooManyRowsIntegration checks that -snapshot-max-rows
// refuses a client with more rows of a channel than it allows: the client
// is told so, and its stream ends.
func TestRunRefusesTooManyRowsIntegration(t *testing.T) {
	dsn := os.Getenv("PGCURRENT_TEST_DB")
	if dsn == "" {
		t.Skip("PGCURRENT_TEST_DB not set; skipping integration test")
	}
	suffix := time.Now().UnixNano()
	prefix := fmt.Sprintf("max-rows-test-%d-", suffix)
	cleanupRows(t, dsn, prefix)
	db, err := pgx.Connect(t.Context(), dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close(context.Background()) }()
	if _, err := db.Exec(t.Context(), `INSERT INTO orders (user_id, item, amount)
		VALUES ('test', $1 || 'a', 1), ('test', $1 || 'b', 1)`, prefix); err != nil {
		t.Fatalf("insert: %v", err)
	}
	addr, stop := startRun(t, options{
		dbURL:           dsn,
		publication:     "pgcurrent",
		slot:            fmt.Sprintf("pgcurrent_max_rows_test_%d", suffix),
		temporarySlot:   true,
		config:          writeConfig(t, "channels:\n  orders:\n    table: orders\n    columns: [id, item]\n"),
		snapshotMaxRows: 1,
	})
	defer stop()

	c := openClient(t, "http://"+addr+"/events", "")
	c.waitFor(t, "event: too-many-rows")
	if line := c.waitFor(t, "data: "); line != `data: {"channel":"orders","limit":1}` {
		t.Errorf("data %q, want orders and its limit of 1", line)
	}
	c.waitEnd(t)
	if slices.Contains(c.events, "snapshot") {
		t.Errorf("events %q: rows were sent", c.events)
	}
}

// TestRunAuthIntegration checks authentication from end to end: with auth
// configured, a client needs a token, and on a filtered channel each client
// receives only the rows its token's claims allow.
func TestRunAuthIntegration(t *testing.T) {
	dsn := os.Getenv("PGCURRENT_TEST_DB")
	if dsn == "" {
		t.Skip("PGCURRENT_TEST_DB not set; skipping integration test")
	}

	// A table of its own, with REPLICA IDENTITY FULL so that a filter on a
	// column outside the key is allowed, in a publication of its own.
	suffix := time.Now().UnixNano()
	table := fmt.Sprintf("run_auth_test_%d", suffix)
	admin, err := pgx.Connect(t.Context(), dsn)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	t.Cleanup(func() {
		for _, stmt := range []string{"DROP PUBLICATION IF EXISTS " + table, "DROP TABLE IF EXISTS " + table} {
			if _, err := admin.Exec(context.Background(), stmt); err != nil {
				t.Errorf("%s: %v", stmt, err)
			}
		}
		_ = admin.Close(context.Background())
	})
	for _, stmt := range []string{
		"CREATE TABLE " + table + " (id int PRIMARY KEY, owner text NOT NULL)",
		"ALTER TABLE " + table + " REPLICA IDENTITY FULL",
		"CREATE PUBLICATION " + table + " FOR TABLE " + table,
	} {
		if _, err := admin.Exec(t.Context(), stmt); err != nil {
			t.Fatalf("%s: %v", stmt, err)
		}
	}

	const secret = "a-test-secret-of-at-least-32-bytes"
	addr, stop := startRun(t, options{
		dbURL:         dsn,
		publication:   table,
		slot:          fmt.Sprintf("pgcurrent_auth_test_%d", suffix),
		temporarySlot: true,
		config: writeConfig(t, "auth:\n  jwt:\n    hs256_secret_env: TEST_SECRET\n"+
			"channels:\n  mine:\n    table: "+table+"\n    columns: [id, owner]\n    filter:\n      owner: { claim: sub }\n"),
		getenv: func(name string) string {
			if name == "TEST_SECRET" {
				return secret
			}
			return ""
		},
	})
	url := "http://" + addr + "/events?channels=mine"

	resp, err := http.Get(url)
	if err != nil {
		t.Fatalf("GET without a token: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Errorf("without a token: status %d, want 401", resp.StatusCode)
	}

	token := func(sub string) string {
		s, err := jwt.NewWithClaims(jwt.SigningMethodHS256, jwt.MapClaims{
			"sub": sub, "exp": time.Now().Add(time.Hour).Unix(),
		}).SignedString([]byte(secret))
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	// Rows from before anyone connects, which each receives in a snapshot.
	if _, err := admin.Exec(t.Context(),
		"INSERT INTO "+table+" (id, owner) VALUES (1000, 'alice'), (1001, 'bob'), (1002, 'carol')"); err != nil {
		t.Fatalf("insert: %v", err)
	}

	// Alice sends her token in a header, Bob his in the cookie browsers use.
	alice := openEvents(t, url, http.Header{"Authorization": {"Bearer " + token("alice")}})
	bob := openEvents(t, url, http.Header{"Cookie": {"pgcurrent_token=" + token("bob")}})
	for name, lines := range map[string]<-chan string{"alice": alice, "bob": bob} {
		want := map[string]string{"alice": "1000", "bob": "1001"}[name]
		data := readSnapshot(t, lines)
		if len(data) != 1 || !strings.Contains(data[0], `"rows":[{"pk":{"id":`+want+`},"row":{"id":`+want+`,"owner":"`+name+`"}}]`) {
			t.Errorf("%s's snapshot: %q, want only row %s", name, data, want)
		}
	}

	// Insert a row for each in one transaction, every half second, until
	// both have received one: rows committed before the slot exists are
	// never sent.
	got := map[string]int{}
	tick := time.NewTicker(500 * time.Millisecond)
	defer tick.Stop()
	deadline := time.After(15 * time.Second)
	for id := 0; got["alice"] == 0 || got["bob"] == 0; {
		select {
		case <-tick.C:
			id += 2
			if _, err := admin.Exec(t.Context(),
				"INSERT INTO "+table+" (id, owner) VALUES ($1, 'bob'), ($2, 'alice')", id, id+1); err != nil {
				t.Fatalf("insert: %v", err)
			}
		case line := <-alice:
			got["alice"] += checkOwner(t, "alice", line)
		case line := <-bob:
			got["bob"] += checkOwner(t, "bob", line)
		case <-deadline:
			t.Fatalf("after 15s, received %v; want rows for both", got)
		}
	}
	stop()
}

// readSnapshot reads lines, a stream's event and data lines, up to and
// including its snapshot-end event, and returns the data of its snapshot
// events.
func readSnapshot(t *testing.T, lines <-chan string) []string {
	t.Helper()
	var data []string
	event := ""
	for {
		select {
		case line, ok := <-lines:
			if !ok {
				t.Fatal("stream ended before snapshot-end")
			}
			if name, ok := strings.CutPrefix(line, "event: "); ok {
				event = name
			} else if d, ok := strings.CutPrefix(line, "data: "); ok {
				switch event {
				case "reset": // every stream starts with one per channel
					if len(data) > 0 {
						t.Fatalf("reset after snapshot rows: %s", d)
					}
				case "snapshot":
					data = append(data, d)
				case "snapshot-end":
					return data
				default:
					t.Fatalf("%s event before snapshot-end: %s", event, d)
				}
			}
		case <-time.After(10 * time.Second):
			t.Fatal("no snapshot-end within 10s")
		}
	}
}

// checkOwner checks line, an event or data line from owner's stream, and
// returns 1 if it is a data line with owner's row. It fails the test if the
// row is someone else's.
func checkOwner(t *testing.T, owner, line string) int {
	t.Helper()
	data, ok := strings.CutPrefix(line, "data: ")
	if !ok || !strings.Contains(data, `"row":`) {
		return 0 // not a change to a row
	}
	if !strings.Contains(data, `"owner":"`+owner+`"`) {
		t.Errorf("%s received %s", owner, data)
		return 0
	}
	return 1
}

// startRun runs run with opts on a free port until the test ends, and
// returns the address once it is serving, and a function that stops run
// and checks that it stopped cleanly.
func startRun(t *testing.T, opts options) (addr string, stop func()) {
	t.Helper()

	// run listens itself, so find a free port for it.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	opts.addr = ln.Addr().String()
	_ = ln.Close()

	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(cancel)
	done := make(chan error, 1)
	go func() { done <- run(ctx, slog.New(slog.DiscardHandler), opts) }()

	// run checks the channels before serving; wait until it answers, with
	// any status.
	for start := time.Now(); ; {
		if resp, err := http.Head("http://" + opts.addr + "/events"); err == nil {
			_ = resp.Body.Close()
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

	return opts.addr, func() {
		t.Helper()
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
}

// openEvents connects to the stream at url, with the given request headers
// if not nil, and returns its event and data lines, in a channel that is
// closed when the stream ends.
func openEvents(t *testing.T, url string, header http.Header) <-chan string {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, url, nil)
	if err != nil {
		t.Fatal(err)
	}
	if header != nil {
		req.Header = header
	}
	resp, err := http.DefaultClient.Do(req)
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

// cleanupRows deletes the rows of orders whose items start with prefix when
// the test ends. Cleanups run in reverse order, so calling it before
// creating a publication with a column list deletes the rows after the
// publication is dropped: while it exists, Postgres refuses deletes from a
// table with REPLICA IDENTITY FULL.
func cleanupRows(t *testing.T, dsn, prefix string) {
	t.Helper()
	t.Cleanup(func() {
		ctx := context.Background()
		db, err := pgx.Connect(ctx, dsn)
		if err != nil {
			t.Errorf("cleanup: connect: %v", err)
			return
		}
		defer func() { _ = db.Close(ctx) }()
		if _, err := db.Exec(ctx, `DELETE FROM orders WHERE item LIKE $1`, prefix+"%"); err != nil {
			t.Errorf("cleanup: %v", err)
		}
	})
}

// insertUntilReceived inserts rows into orders, with items starting with
// prefix, until one arrives on lines, and returns its event name and data
// line. Replication starts in the background, and a row inserted before its
// slot exists is never sent, so a new row is inserted every half second.
// The caller deletes the rows, with cleanupRows.
func insertUntilReceived(t *testing.T, ctx context.Context, dsn string, lines <-chan string, prefix string) (event, data string) {
	t.Helper()
	db, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	defer func() { _ = db.Close(context.Background()) }()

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
			} else if event != "snapshot" && strings.Contains(line, prefix) {
				// A row inserted before the snapshot arrives in it; wait
				// for one that arrives as a change.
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
		// HEAD: without a database, a stream would wait for replication.
		resp, err := (&http.Client{Transport: transport, Timeout: 2 * time.Second}).Head(url)
		if err != nil {
			t.Fatalf("%s: HEAD %s: %v", tc.name, url, err)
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
	prefix := fmt.Sprintf("serve-test-%d-", suffix)
	cleanupRows(t, dsn, prefix)

	// A publication of its own, without the status column: if serve
	// streamed from the default publication instead, status would appear.
	// It publishes only inserts: a column list that leaves out part of the
	// replica identity makes Postgres refuse every update and delete of the
	// table while the publication exists, those of tests running alongside
	// included.
	publication := fmt.Sprintf("pgcurrent_serve_test_%d", suffix)
	admin, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	if _, err := admin.Exec(ctx, "CREATE PUBLICATION "+publication+
		" FOR TABLE orders (id, user_id, item, amount) WITH (publish = 'insert')"); err != nil {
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
			channels:      channels,
			dbURL:         dsn,
			publication:   publication,
			slot:          fmt.Sprintf("pgcurrent_test_%d", suffix),
			temporarySlot: true,
			stdout:        &stdout,
		})
	}()

	data := openEvents(t, "http://"+ln.Addr().String()+"/events", nil)
	event, line := insertUntilReceived(t, ctx, dsn, data, prefix)
	i := strings.Index(line, prefix)
	item := line[i : i+strings.IndexByte(line[i:], '"')]
	if event != "insert" || !strings.Contains(line, `"channel":"orders","pk":{"id":"`) {
		t.Errorf("event %q with %s, want an insert on orders with the row's key", event, line)
	}

	// Streaming, with this client, and the insert as the last transaction.
	resp, err := http.Get("http://" + ln.Addr().String() + "/healthz")
	if err != nil {
		t.Fatalf("GET /healthz: %v", err)
	}
	var health struct {
		Status          string
		Clients         int
		Slot            string
		LastTransaction *struct{ LSN string } `json:"last_transaction"`
	}
	err = json.NewDecoder(resp.Body).Decode(&health)
	_ = resp.Body.Close()
	if err != nil {
		t.Fatalf("decode /healthz: %v", err)
	}
	if resp.StatusCode != http.StatusOK || health.Status != statusStreaming || health.Clients != 1 ||
		!strings.HasPrefix(health.Slot, "pgcurrent_test_") || health.LastTransaction == nil {
		t.Errorf("/healthz: %d %+v, want 200, streaming, 1 client, the test's slot and a last transaction", resp.StatusCode, health)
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

// TestRunResumesAfterRestartIntegration checks that, with its permanent
// slot, a restarted pgcurrent resumes where it stopped: a client that
// reconnects with its last event ID receives what was committed while
// pgcurrent was stopped, without starting over.
func TestRunResumesAfterRestartIntegration(t *testing.T) {
	dsn := os.Getenv("PGCURRENT_TEST_DB")
	if dsn == "" {
		t.Skip("PGCURRENT_TEST_DB not set; skipping integration test")
	}
	db, err := pgx.Connect(t.Context(), dsn)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	suffix := time.Now().UnixNano()
	prefix := fmt.Sprintf("restart-test-%d-", suffix)
	slot := fmt.Sprintf("pgcurrent_restart_test_%d", suffix)
	// Cleanups run in reverse order: the slot is dropped, then the rows
	// deleted, after run has stopped.
	cleanupRows(t, dsn, prefix)
	t.Cleanup(func() {
		ctx := context.Background()
		defer func() { _ = db.Close(ctx) }()
		for start := time.Now(); time.Since(start) < 10*time.Second; time.Sleep(100 * time.Millisecond) {
			var n int
			if err := db.QueryRow(ctx, `SELECT count(*) FROM pg_replication_slots WHERE slot_name = $1`, slot).Scan(&n); err == nil && n == 0 {
				return
			}
			_, _ = db.Exec(ctx, `SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name = $1 AND NOT active`, slot)
		}
		t.Errorf("cannot drop slot %q", slot)
	})
	insert := func(item string) {
		t.Helper()
		if _, err := db.Exec(t.Context(), `INSERT INTO orders (user_id, item, amount) VALUES ('test', $1, 1)`, prefix+item); err != nil {
			t.Fatalf("insert: %v", err)
		}
	}
	opts := options{
		dbURL:       dsn,
		publication: "pgcurrent",
		slot:        slot,
		config:      writeConfig(t, "channels:\n  orders:\n    table: orders\n    columns: [id, item]\n"),
		// As by default: the row inserted while stopped reaches the new
		// server before the client reconnects, which then resumes from the
		// transactions kept.
		resumeTransactions: defaultResumeTransactions,
	}

	addr, stop := startRun(t, opts)
	c := openClient(t, "http://"+addr+"/events", "")
	c.waitFor(t, "event: snapshot-end")
	insert("before")
	c.waitFor(t, prefix+"before")
	stop()
	c.waitEnd(t)
	if c.lastID == "" {
		t.Fatal("no event ID when the stream ended")
	}

	insert("between")
	addr, stop = startRun(t, opts)
	defer stop()
	c = openClient(t, "http://"+addr+"/events", c.lastID)
	// No reset or snapshot comes first: the client resumes.
	if line := c.waitFor(t, prefix); !strings.Contains(line, prefix+"between") {
		t.Errorf("first row %s, want the one inserted while pgcurrent was stopped", line)
	}
	if len(c.events) != 1 || c.events[0] != "insert" {
		t.Errorf("events %q, want only the insert", c.events)
	}
}

// sseClient reads an event stream as EventSource does, keeping the last
// event ID.
type sseClient struct {
	lines  <-chan string
	lastID string
	events []string // the names of the events received
}

// openClient connects to the stream at url, with Last-Event-ID lastID if
// it is not empty.
func openClient(t *testing.T, url, lastID string) *sseClient {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, url, nil)
	if err != nil {
		t.Fatal(err)
	}
	if lastID != "" {
		req.Header.Set("Last-Event-ID", lastID)
	}
	resp, err := http.DefaultClient.Do(req)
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
			lines <- strings.TrimSuffix(line, "\n")
		}
	}()
	return &sseClient{lines: lines, lastID: lastID}
}

// waitFor reads lines until one contains s, and returns it.
func (c *sseClient) waitFor(t *testing.T, s string) string {
	t.Helper()
	deadline := time.After(15 * time.Second)
	for {
		select {
		case line, ok := <-c.lines:
			if !ok {
				t.Fatalf("stream ended before a line with %q", s)
			}
			c.read(line)
			if strings.Contains(line, s) {
				return line
			}
		case <-deadline:
			t.Fatalf("no line with %q within 15s", s)
		}
	}
}

// waitEnd reads lines until the stream ends.
func (c *sseClient) waitEnd(t *testing.T) {
	t.Helper()
	deadline := time.After(15 * time.Second)
	for {
		select {
		case line, ok := <-c.lines:
			if !ok {
				return
			}
			c.read(line)
		case <-deadline:
			t.Fatal("stream still open after 15s")
		}
	}
}

func (c *sseClient) read(line string) {
	if id, ok := strings.CutPrefix(line, "id:"); ok {
		c.lastID = strings.TrimPrefix(id, " ")
	}
	if name, ok := strings.CutPrefix(line, "event: "); ok {
		c.events = append(c.events, name)
	}
}
