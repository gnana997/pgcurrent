// Command pgcurrent streams committed Postgres transactions to clients as
// Server-Sent Events at GET /events, over HTTP or, with -tls-cert and
// -tls-key, HTTPS. A page at / shows the stream live in a browser. With
// -stdout, it also writes transactions to standard output as
// newline-delimited JSON. Logs go to standard error.
package main

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/gnana997/pgcurrent/internal/change"
	"github.com/gnana997/pgcurrent/internal/demo"
	"github.com/gnana997/pgcurrent/internal/hub"
	"github.com/gnana997/pgcurrent/internal/replication"
	"github.com/gnana997/pgcurrent/internal/sse"
)

const (
	// subscriberBuffer is how many transactions a client may fall behind
	// before it is disconnected. Its browser then reconnects.
	subscriberBuffer = 64
	// heartbeat is how long a stream may stay silent before a comment is
	// sent; proxies often close connections idle for 60 seconds.
	heartbeat = 15 * time.Second
	// shutdownTimeout bounds how long open connections get to finish.
	shutdownTimeout = 5 * time.Second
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
	flag.StringVar(&opts.slot, "slot", "pgcurrent", "name of the temporary replication slot")
	flag.BoolVar(&opts.demo, "demo", true, "serve a page at / that shows the stream live; -demo=false to turn it off")
	stdout := flag.Bool("stdout", false, "also write each transaction to stdout as one line of JSON")
	verbose := flag.Bool("v", false, "verbose: also log keepalives, status updates and client connections")
	flag.Parse()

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
	dbURL   string
	addr    string
	slot    string
	tlsCert string    // certificate file; HTTPS is served when set
	tlsKey  string    // private key file for tlsCert
	demo    bool      // serve the demo page at /
	stdout  io.Writer // if not nil, each transaction is also written here as one line of JSON
}

// run listens on opts.addr and serves until ctx is cancelled or something
// fails. It is separate from main so it can return errors.
func run(ctx context.Context, logger *slog.Logger, opts options) error {
	// Loading the certificate and listening before anything else reports
	// a bad certificate or a busy port at once, before connecting to
	// Postgres.
	tlsConfig, err := loadTLS(opts.tlsCert, opts.tlsKey)
	if err != nil {
		return err
	}
	ln, err := net.Listen("tcp", opts.addr)
	if err != nil {
		return fmt.Errorf("listen: %w", err)
	}
	return serve(ctx, logger, ln, tlsConfig, opts)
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
	logger.Info("starting")

	// Cancelling ctx stops Stream, which starts the shutdown above.
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	h := hub.New(subscriberBuffer)
	hubIn := make(chan *change.Transaction)
	hubDone := make(chan struct{})
	go func() {
		h.Run(hubIn)
		close(hubDone)
	}()

	mux := http.NewServeMux()
	mux.Handle("GET /events", sse.Handler(logger, h, heartbeat))
	if opts.demo {
		mux.Handle("GET /", demo.Handler())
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
	base := scheme + "://" + ln.Addr().String()
	logger.Info("serving events", "url", base+"/events")
	if opts.demo {
		logger.Info("serving demo page", "url", base+"/")
	}

	txs := make(chan *change.Transaction, 64)
	streamErr := make(chan error, 1)
	go func() {
		streamErr <- replication.Stream(ctx, logger,
			replication.Config{DatabaseURL: opts.dbURL, SlotName: opts.slot}, txs)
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
			if enc != nil && writeErr == nil {
				if err := enc.Encode(tx); err != nil {
					writeErr = fmt.Errorf("write transaction: %w", err)
					cancel()
				}
			}
			hubIn <- tx // never waits long: the hub does not block on clients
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
	shutdownCtx, cancelShutdown := context.WithTimeout(context.Background(), shutdownTimeout)
	defer cancelShutdown()
	if err := srv.Shutdown(shutdownCtx); err != nil && httpErr == nil {
		httpErr = fmt.Errorf("http shutdown: %w", err)
	}

	err := <-streamErr
	switch {
	case httpErr != nil:
		return httpErr
	case writeErr != nil:
		return writeErr
	default:
		return err
	}
}

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
