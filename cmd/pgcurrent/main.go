// Command pgcurrent streams committed Postgres changes to clients as
// Server-Sent Events at GET /events, over HTTP or, with -tls-cert and
// -tls-key, HTTPS. Clients subscribe to channels, defined in the file given
// with -config, each a table and the columns clients may see and, with a
// filter, the rows each client may see, chosen by the claims of its JSON
// Web Token, if the file configures auth. A page at / shows the stream live
// in a browser. With -stdout, every transaction is also written to standard
// output as newline-delimited JSON, unfiltered.
// Logs go to standard error.
package main

import (
	"cmp"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/gnana997/pgcurrent/internal/auth"
	"github.com/gnana997/pgcurrent/internal/change"
	"github.com/gnana997/pgcurrent/internal/channel"
	"github.com/gnana997/pgcurrent/internal/config"
	"github.com/gnana997/pgcurrent/internal/demo"
	"github.com/gnana997/pgcurrent/internal/hub"
	"github.com/gnana997/pgcurrent/internal/replication"
	"github.com/gnana997/pgcurrent/internal/snapshot"
	"github.com/gnana997/pgcurrent/internal/sse"
)

const (
	// defaultSubscriberBuffer is how many transactions a client may fall
	// behind before it catches up from those kept for clients that
	// reconnect, in the same stream.
	defaultSubscriberBuffer = 64
	// defaultResumeTransactions and defaultResumeWindow are the defaults
	// for -resume-transactions and -resume-window.
	defaultResumeTransactions = 10000
	defaultResumeWindow       = 5 * time.Minute
	// heartbeat is how long a stream may stay silent before a comment is
	// sent; proxies often close connections idle for 60 seconds.
	heartbeat = 15 * time.Second
	// defaultSnapshotConns is the default for -snapshot-conns.
	defaultSnapshotConns = 4
	// defaultSnapshotMaxRows is the default for -snapshot-max-rows.
	defaultSnapshotMaxRows = 100000
	// defaultShutdownTimeout bounds how long streams get to end once the
	// server stops: long enough to send each client its last position.
	defaultShutdownTimeout = 5 * time.Second
	// signInTTL is how long the demo page's sign-in lasts, with the
	// development secret.
	signInTTL = 24 * time.Hour
)

func main() {
	var opts options
	flag.StringVar(&opts.dbURL, "db",
		envOr("PGCURRENT_DB", "postgres://pgcurrent:pgcurrent@127.0.0.1:5432/app?sslmode=disable"),
		"Postgres connection URL (replication=database is added automatically)")
	flag.StringVar(&opts.addr, "addr", envOr("PGCURRENT_ADDR", "127.0.0.1:8080"),
		"address to serve HTTP on; there is no authentication, so expose it with care")
	flag.StringVar(&opts.tlsCert, "tls-cert", os.Getenv("PGCURRENT_TLS_CERT"),
		"PEM certificate file (with any intermediates) to serve HTTPS; requires -tls-key")
	flag.StringVar(&opts.tlsKey, "tls-key", os.Getenv("PGCURRENT_TLS_KEY"),
		"PEM private key file for -tls-cert")
	flag.StringVar(&opts.config, "config", os.Getenv("PGCURRENT_CONFIG"), "YAML file defining the channels clients can subscribe to (required)")
	flag.StringVar(&opts.publication, "publication", "pgcurrent", "publication selecting the tables to stream")
	flag.StringVar(&opts.slot, "slot", "pgcurrent", "name of the replication slot, created if it does not exist")
	flag.BoolVar(&opts.temporarySlot, "temporary-slot", false, "use a temporary replication slot, dropped when pgcurrent stops")
	flag.IntVar(&opts.snapshotConns, "snapshot-conns", defaultSnapshotConns, "most database connections reading new clients' first rows at once")
	flag.IntVar(&opts.snapshotMaxRows, "snapshot-max-rows", defaultSnapshotMaxRows,
		"most rows of one channel a client starts with, held in memory until sent; a client with more is refused. 0 for no limit")
	flag.IntVar(&opts.resumeTransactions, "resume-transactions", defaultResumeTransactions,
		"most recent transactions kept for clients that reconnect, which then receive only what they missed; 0 to make them start over")
	flag.DurationVar(&opts.resumeWindow, "resume-window", defaultResumeWindow,
		"longest a transaction is kept for clients that reconnect; 0 for no limit")
	flag.BoolVar(&opts.demo, "demo", true, "serve a page at / that shows the stream live; -demo=false to turn it off")
	stdout := flag.Bool("stdout", false, "also write each transaction to stdout as one line of JSON")
	verbose := flag.Bool("v", false, "verbose: also log keepalives, status updates and client connections")
	printVersion := flag.Bool("version", false, "print the version and exit")
	flag.Parse()
	if *printVersion {
		fmt.Println("pgcurrent", buildVersion())
		return
	}
	if opts.snapshotConns < 1 || opts.snapshotConns > math.MaxInt32 {
		fmt.Fprintln(os.Stderr, "-snapshot-conns must be at least 1")
		os.Exit(2)
	}
	if opts.snapshotMaxRows < 0 {
		fmt.Fprintln(os.Stderr, "-snapshot-max-rows cannot be negative")
		os.Exit(2)
	}
	if opts.resumeTransactions < 0 || opts.resumeWindow < 0 {
		fmt.Fprintln(os.Stderr, "-resume-transactions and -resume-window cannot be negative")
		os.Exit(2)
	}

	if *stdout {
		opts.stdout = os.Stdout
	}
	level := slog.LevelInfo
	if *verbose {
		level = slog.LevelDebug
	}
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: level}))

	// ctx is cancelled on SIGINT or SIGTERM to trigger a graceful shutdown.
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if err := run(ctx, logger, opts); err != nil && !errors.Is(err, context.Canceled) {
		logger.Error("pgcurrent stopped", "err", err)
		os.Exit(1)
	}
	logger.Info("bye")
}

// options configures run.
type options struct {
	dbURL       string
	addr        string
	config      string // channel configuration file, loaded by run into channels
	publication string
	slot        string
	// temporarySlot streams from a temporary slot: changes made while
	// pgcurrent is not running are not delivered, and the slot never
	// retains WAL.
	temporarySlot bool
	// snapshotConns is the most connections reading snapshots at once:
	// clients beyond that wait their turn, so many connecting together
	// cannot overload the database. Zero means defaultSnapshotConns.
	snapshotConns int
	// snapshotMaxRows is the most rows of one channel a client starts
	// with: they are held in memory until sent. Zero means no limit.
	snapshotMaxRows int
	// subscriberBuffer is how many transactions a client may fall behind
	// before it catches up. Zero means defaultSubscriberBuffer.
	subscriberBuffer int
	// resumeTransactions and resumeWindow bound the latest transactions
	// kept for clients that reconnect, which then receive only those they
	// missed. Zero transactions keeps none: clients start over.
	resumeTransactions int
	resumeWindow       time.Duration
	// shutdownTimeout bounds how long streams get to end once the server
	// stops; those still open are then closed. Zero means
	// defaultShutdownTimeout.
	shutdownTimeout time.Duration
	// reconnectMin and reconnectMax bound the wait before reconnecting to
	// the database. Zero means the replication package's defaults.
	reconnectMin, reconnectMax time.Duration

	tlsCert string              // certificate file; HTTPS is served when set
	tlsKey  string              // private key file for tlsCert
	demo    bool                // serve the demo page at /
	stdout  io.Writer           // if not nil, each transaction is also written here as one line of JSON
	getenv  func(string) string // looks up environment variables named in the configuration; nil means os.Getenv

	// Set by run from the configuration.
	channels     *channel.Set      // the channels clients can subscribe to, with their tables' keys
	authenticate sse.Authenticator // nil if clients are not authenticated
	// signIn signs tokens for the demo page's sign-in, setting cookie; nil
	// unless tokens are verified with the development secret, which anyone
	// can sign with anyway.
	signIn func(sub string, ttl time.Duration) (string, error)
	cookie string
}

// run loads the configuration, checks it against the database, listens on
// opts.addr and serves until ctx is cancelled or something fails. It is
// separate from main so it can return errors.
func run(ctx context.Context, logger *slog.Logger, opts options) error {
	// Loading the configuration and the certificate and listening before
	// anything else reports a mistake in them or a busy port at once,
	// before connecting to Postgres.
	tlsConfig, err := loadTLS(opts.tlsCert, opts.tlsKey)
	if err != nil {
		return err
	}
	if opts.config == "" {
		return errors.New("-config is required: a YAML file defining the channels clients can subscribe to")
	}
	cfg, err := config.Load(opts.config)
	if err != nil {
		return err
	}
	opts.channels = cfg.Channels
	if cfg.Auth != nil {
		getenv := opts.getenv
		if getenv == nil {
			getenv = os.Getenv
		}
		// With a key set, this fetches it: a wrong URL is reported now.
		a, err := auth.New(ctx, *cfg.Auth, getenv, nil)
		if err != nil {
			return fmt.Errorf("config %s: %w", opts.config, err)
		}
		opts.authenticate = a.Authenticate
		if a.Development() {
			logger.Warn("tokens are verified with the published development secret, so anyone can sign in as anyone: " +
				"use a secret of your own anywhere but your own machine")
			opts.signIn, opts.cookie = a.Sign, a.Cookie()
		}
	}
	ln, err := net.Listen("tcp", opts.addr)
	if err != nil {
		return fmt.Errorf("listen: %w", err)
	}
	if opts.channels, err = checkDatabase(ctx, logger, opts); err != nil {
		_ = ln.Close()
		return err
	}
	return serve(ctx, logger, ln, tlsConfig, opts)
}

// checkDatabase checks the server's settings, logging a warning for those
// that put it at risk, and verifies the channels against the database. It
// does so over a connection of its own that is closed before streaming
// starts, and returns the channels with their tables' primary keys.
func checkDatabase(ctx context.Context, logger *slog.Logger, opts options) (*channel.Set, error) {
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	conn, err := pgx.Connect(ctx, opts.dbURL)
	if err != nil {
		return nil, fmt.Errorf("check database: connect: %w", err)
	}
	defer func() { _ = conn.Close(context.Background()) }()

	settings, err := readServerSettings(ctx, conn)
	if err != nil {
		return nil, fmt.Errorf("check database: %w", err)
	}
	warning, err := settings.check(opts.temporarySlot)
	if err != nil {
		return nil, fmt.Errorf("check database: %w", err)
	}
	if warning != "" {
		logger.Warn(warning)
	}

	channels, err := channel.Check(ctx, conn, opts.publication, opts.channels)
	if err != nil {
		return nil, fmt.Errorf("check channels: %w", err)
	}
	return channels, nil
}

// loadTLS returns the TLS configuration for serving HTTPS with the given
// certificate and key files, or nil if neither is set. The files are read
// once: a renewed certificate takes effect on restart.
func loadTLS(certFile, keyFile string) (*tls.Config, error) {
	switch {
	case certFile == "" && keyFile == "":
		return nil, nil
	case certFile == "" || keyFile == "":
		return nil, errors.New("-tls-cert and -tls-key must be set together")
	}
	cert, err := tls.LoadX509KeyPair(certFile, keyFile)
	if err != nil {
		return nil, fmt.Errorf("load TLS certificate: %w", err)
	}
	return &tls.Config{
		Certificates: []tls.Certificate{cert},
		MinVersion:   tls.VersionTLS12,
	}, nil
}

// serve streams transactions from Postgres to HTTP clients on ln until ctx
// is cancelled, Postgres replication fails or the HTTP server fails. It
// serves HTTPS if tlsConfig is not nil.
//
// Shutdown follows the flow of data: Stream stops and closes txs, the hub's
// input is closed, the hub closes every subscription, every SSE handler
// returns, and the HTTP server, with no open streams left, shuts down.
func serve(ctx context.Context, logger *slog.Logger, ln net.Listener, tlsConfig *tls.Config, opts options) error {
	logger.Info("starting", "version", buildVersion())

	// Cancelling ctx stops Stream, which starts the shutdown above.
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	// Connections are opened when first needed; the pool is closed after
	// the server, once every stream has ended.
	conns := opts.snapshotConns
	if conns == 0 {
		conns = defaultSnapshotConns
	}
	pool, err := snapshot.NewPool(opts.dbURL, int32(conns))
	if err != nil {
		return err
	}
	defer pool.Close()
	snapshots := snapshot.NewReader(pool, opts.channels, opts.snapshotMaxRows)

	h := hub.New(channel.NewIndex(opts.channels), hub.Config{
		Buffer:    cmp.Or(opts.subscriberBuffer, defaultSubscriberBuffer),
		Retain:    opts.resumeTransactions,
		RetainFor: opts.resumeWindow,
	})
	hubIn := make(chan *channel.Batch)
	hubDone := make(chan struct{})
	go func() {
		h.Run(hubIn)
		close(hubDone)
	}()

	slot := cmp.Or(opts.slot, "pgcurrent")
	status := newHealth(slot, h.Len)

	mux := http.NewServeMux()
	mux.Handle("GET /events", sse.Handler(logger, h, opts.channels, opts.authenticate, snapshots.Read, heartbeat))
	mux.Handle("GET /healthz", status)
	if opts.demo {
		mux.Handle("GET /", demo.Handler())
		if opts.signIn != nil {
			signIn := demo.SignIn(opts.cookie, tlsConfig != nil, signInTTL, opts.signIn)
			mux.Handle("GET /sign-in", signIn)
			mux.Handle("POST /sign-in", signIn)
		}
	}
	srv := &http.Server{
		Handler:           mux,
		ReadHeaderTimeout: 10 * time.Second, // a client must send its request promptly
		IdleTimeout:       time.Minute,
		// No WriteTimeout: it limits the whole response, so it would end
		// every stream after that long. The SSE handler limits each write
		// instead.
		ErrorLog:  slog.NewLogLogger(logger.Handler(), slog.LevelWarn),
		TLSConfig: tlsConfig,
	}
	scheme := "http"
	if tlsConfig != nil {
		scheme = "https"
	}
	serveErr := make(chan error, 1) // room for the result, so the goroutine can always finish
	go func() {
		// Both return http.ErrServerClosed after Shutdown. ServeTLS takes
		// the certificate from srv.TLSConfig and also offers HTTP/2, which
		// lets a browser open many streams over one connection.
		if tlsConfig != nil {
			serveErr <- srv.ServeTLS(ln, "", "")
		} else {
			serveErr <- srv.Serve(ln)
		}
	}()
	base := baseURL(scheme, ln.Addr())
	logger.Info("serving events", "url", base+"/events", "channels", opts.channels.Names(),
		"authenticated", opts.authenticate != nil, "health", base+"/healthz")
	if opts.demo {
		logger.Info("serving demo page", "url", base+"/", "signIn", opts.signIn != nil)
	}

	txs := make(chan *change.Transaction, 64)
	streamErr := make(chan error, 1)
	go func() {
		streamErr <- replication.Stream(ctx, logger,
			replication.Config{
				DatabaseURL:  opts.dbURL,
				Publication:  opts.publication,
				SlotName:     opts.slot,
				Temporary:    opts.temporarySlot,
				ReconnectMin: opts.reconnectMin,
				ReconnectMax: opts.reconnectMax,
				OnStreaming:  status.streaming,
			}, txs)
	}()

	var enc *json.Encoder
	if opts.stdout != nil {
		enc = json.NewEncoder(opts.stdout)
	}
	var writeErr, httpErr error
loop:
	for {
		select {
		case tx, ok := <-txs:
			if !ok {
				break loop // Stream has returned
			}
			status.transaction(tx)
			if enc != nil && writeErr == nil && !tx.Progress() {
				if err := enc.Encode(tx); err != nil {
					writeErr = fmt.Errorf("write transaction: %w", err)
					cancel()
				}
			}
			// Matching once here, rather than in every client's handler,
			// also lets transactions that no channel wants skip the hub;
			// it still learns of their position.
			batch := opts.channels.Route(tx)
			if batch == nil {
				batch = &channel.Batch{LSN: tx.LSN, Epoch: tx.Epoch}
			}
			hubIn <- batch // never waits long: the hub does not block on clients
		case err := <-serveErr:
			httpErr = fmt.Errorf("http server: %w", err)
			cancel()
			// Receiving from a nil channel blocks forever, so this case can
			// never be chosen again.
			serveErr = nil
		}
	}

	// Close every stream, then the server.
	close(hubIn)
	<-hubDone
	timeout := cmp.Or(opts.shutdownTimeout, defaultShutdownTimeout)
	shutdownCtx, cancelShutdown := context.WithTimeout(context.Background(), timeout)
	defer cancelShutdown()
	switch err := srv.Shutdown(shutdownCtx); {
	case errors.Is(err, context.DeadlineExceeded):
		// A client that does not read holds its stream open until a
		// write to it times out, and a connection that has sent no
		// request yet (browsers open some ahead of need) counts as idle
		// only once it is 5 seconds old. Replication has already
		// stopped, so no client loses anything: as any client whose
		// connection drops, it resumes or starts over once it reconnects.
		logger.Warn("closing connections still open", "timeout", timeout)
		_ = srv.Close()
	case err != nil && httpErr == nil:
		httpErr = fmt.Errorf("http shutdown: %w", err)
	}

	err = <-streamErr
	switch {
	case httpErr != nil:
		return httpErr
	case writeErr != nil:
		return writeErr
	default:
		return err
	}
}

// baseURL returns the URL at which a server listening on addr can be
// reached from the same machine: one listening on every interface is
// reached at localhost.
func baseURL(scheme string, addr net.Addr) string {
	host, port, err := net.SplitHostPort(addr.String())
	if err != nil {
		return scheme + "://" + addr.String()
	}
	if ip := net.ParseIP(host); ip != nil && ip.IsUnspecified() {
		host = "localhost"
	}
	return scheme + "://" + net.JoinHostPort(host, port)
}

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
