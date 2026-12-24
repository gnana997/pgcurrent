// Package replication consumes the PostgreSQL logical replication stream
// using the built-in pgoutput plugin.
//
// A replication connection goes through three phases:
//
//  1. Setup: IDENTIFY_SYSTEM, finding or creating the replication slot, and
//     START_REPLICATION, each a normal request/response exchange.
//  2. Streaming: after START_REPLICATION the connection is in COPY BOTH mode.
//     The server pushes WAL data and keepalives; the client periodically
//     reports its position with standby status updates.
//  3. Shutdown: a final status update records the position in the slot,
//     and closing the connection releases it (or drops a temporary one).
package replication

import (
	"context"
	"fmt"
	"log/slog"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/gnana997/pgcurrent/internal/change"
	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgproto3"
)

// outputPlugin is the logical decoding plugin shipped with PostgreSQL 10+.
const outputPlugin = "pgoutput"

// finalTimeout bounds the final status update and progress mark sent when
// streaming stops.
const finalTimeout = 2 * time.Second

// slotReleaseWait is how long Stream waits for a slot in use to be let
// go before it gives up. The server process that streamed from the slot
// last lets it go shortly after its connection ends, and a restart can be
// quicker. A variable, so that tests can shorten it.
var slotReleaseWait = 10 * time.Second

// slotNameRe matches valid replication slot names: lower-case letters,
// digits and underscores, at most 63 bytes (NAMEDATALEN - 1).
var slotNameRe = regexp.MustCompile(`^[a-z0-9_]{1,63}$`)

// Config configures Stream. Zero values are replaced with defaults.
type Config struct {
	// DatabaseURL is a standard PostgreSQL connection URL.
	// replication=database is added automatically.
	DatabaseURL string

	// SlotName is the replication slot to stream from. It is created if it
	// does not exist; if it does, streaming resumes from the position it
	// last confirmed, so that transactions committed while no one streamed
	// from it are delivered too. Only one process can stream from a slot at
	// a time. Default "pgcurrent".
	SlotName string

	// Temporary creates a temporary slot, which the server drops when the
	// connection closes: streaming starts from the present, and the slot
	// never retains WAL while no one streams from it.
	Temporary bool

	// Publication selects the tables to stream. Default "pgcurrent".
	Publication string

	// StatusInterval is how often the current position is reported to the
	// server. It must be well below the server's wal_sender_timeout
	// (default 60s), otherwise the server terminates the connection.
	// Default 10s.
	StatusInterval time.Duration
}

func (c *Config) setDefaults() {
	if c.SlotName == "" {
		c.SlotName = "pgcurrent"
	}
	if c.Publication == "" {
		c.Publication = "pgcurrent"
	}
	if c.StatusInterval == 0 {
		c.StatusInterval = 10 * time.Second
	}
}

func (c *Config) validate() error {
	if !slotNameRe.MatchString(c.SlotName) {
		return fmt.Errorf("invalid slot name %q: use lower-case letters, digits and underscores (max 63)", c.SlotName)
	}
	if c.StatusInterval < time.Second {
		return fmt.Errorf("status interval %s is too short (minimum 1s)", c.StatusInterval)
	}
	return nil
}

// Stream opens a replication connection, starts streaming from the slot's
// position and sends each committed transaction to out. When the consumer
// is not ready, Stream waits and the server retains the WAL in the meantime.
// Stream closes out when it returns. It returns ctx.Err() when ctx is
// cancelled, or the first error encountered.
//
// The first value sent is a progress mark just before the position
// streaming starts from: every transaction after it will be sent. When ctx
// is cancelled, Stream records its position in the slot and sends a last
// mark, so that a consumer can tell where the next Stream will start.
func Stream(ctx context.Context, logger *slog.Logger, cfg Config, out chan<- *change.Transaction) error {
	// Stream is the only sender on out, so it closes it, on every return
	// path. A consumer ranging over out stops once Stream has returned.
	defer close(out)

	cfg.setDefaults()
	if err := cfg.validate(); err != nil {
		return err
	}

	connCfg, err := replicationConnConfig(cfg.DatabaseURL)
	if err != nil {
		return err
	}
	logger.Info("connecting",
		"host", connCfg.Host, "port", connCfg.Port,
		"database", connCfg.Database, "user", connCfg.User)

	// Replication commands are not regular queries, so this uses the
	// low-level pgconn connection rather than pgx.Conn.
	conn, err := pgconn.ConnectConfig(ctx, connCfg)
	if err != nil {
		return fmt.Errorf("connect: %w", err)
	}
	// ctx may already be cancelled at this point; close with a fresh
	// context so the connection is still terminated cleanly.
	defer func() { _ = conn.Close(context.Background()) }()

	sys, err := pglogrepl.IdentifySystem(ctx, conn)
	if err != nil {
		return fmt.Errorf("identify system: %w", err)
	}
	logger.Info("identified system",
		"systemID", sys.SystemID, "timeline", sys.Timeline,
		"walEnd", sys.XLogPos, "db", sys.DBName)

	start, err := openSlot(ctx, logger, conn, cfg, sys.DBName)
	if err != nil {
		return err
	}

	// Plugin arguments are inserted verbatim into the START_REPLICATION
	// command, e.g. (proto_version '1', publication_names 'pgcurrent').
	err = pglogrepl.StartReplication(ctx, conn, cfg.SlotName, start,
		pglogrepl.StartReplicationOptions{PluginArgs: []string{
			"proto_version '1'",
			"publication_names " + quoteLiteral(cfg.Publication),
		}})
	if err != nil {
		return fmt.Errorf("start replication: %w", err)
	}
	logger.Info("streaming started", "from", start)

	return receiveLoop(ctx, logger, conn, start, cfg.StatusInterval, out)
}

// openSlot finds or creates the slot to stream from, and returns the
// position to start from: for an existing slot, the position it confirmed
// last; for a new one, the point from which it has every transaction.
func openSlot(ctx context.Context, logger *slog.Logger, conn *pgconn.PgConn, cfg Config, database string) (pglogrepl.LSN, error) {
	if !cfg.Temporary {
		info, found, err := findSlot(ctx, conn, cfg.SlotName)
		if err == nil && found && info.activePID != 0 {
			logger.Info("slot in use: waiting for it to be let go", "slot", cfg.SlotName, "pid", info.activePID)
		}
		for deadline := time.Now().Add(slotReleaseWait); err == nil && found && info.activePID != 0 && time.Now().Before(deadline); {
			select {
			case <-ctx.Done():
				return 0, ctx.Err()
			case <-time.After(100 * time.Millisecond):
			}
			info, found, err = findSlot(ctx, conn, cfg.SlotName)
		}
		if err != nil {
			return 0, err
		}
		if found {
			if err := info.check(cfg.SlotName, database); err != nil {
				return 0, err
			}
			// Requesting an earlier position would make no difference: the
			// server starts from the confirmed one, and decodes only the
			// transactions that commit after it.
			logger.Info("resuming from slot", "slot", cfg.SlotName, "confirmed", info.confirmed)
			return info.confirmed, nil
		}
	}

	slot, err := pglogrepl.CreateReplicationSlot(ctx, conn, cfg.SlotName, outputPlugin,
		pglogrepl.CreateReplicationSlotOptions{Temporary: cfg.Temporary})
	if err != nil {
		return 0, fmt.Errorf("create slot %q: %w", cfg.SlotName, err)
	}
	start, err := pglogrepl.ParseLSN(slot.ConsistentPoint)
	if err != nil {
		return 0, fmt.Errorf("create slot %q: consistent point: %w", cfg.SlotName, err)
	}
	logger.Info("created slot", "slot", slot.SlotName, "temporary", cfg.Temporary, "consistentPoint", start)
	return start, nil
}

// slotInfo describes an existing replication slot, as pg_replication_slots
// shows it.
type slotInfo struct {
	slotType  string // "logical" or "physical"
	plugin    string
	database  string
	activePID int           // the process streaming from it, or 0
	confirmed pglogrepl.LSN // confirmed_flush_lsn
	walStatus string        // "lost" once the server removed WAL it needed
}

// findSlot looks up the slot called name. Replication connections accept
// simple queries, so this needs no other connection.
func findSlot(ctx context.Context, conn *pgconn.PgConn, name string) (slotInfo, bool, error) {
	results, err := conn.Exec(ctx, `SELECT slot_type, plugin, database, active_pid, confirmed_flush_lsn, wal_status
		FROM pg_replication_slots WHERE slot_name = `+quoteLiteral(name)).ReadAll()
	if err != nil {
		return slotInfo{}, false, fmt.Errorf("look up slot %q: %w", name, err)
	}
	if len(results) != 1 || len(results[0].Rows) == 0 {
		return slotInfo{}, false, nil
	}
	// Values arrive as text, and NULL as nil, which string makes "".
	row := results[0].Rows[0]
	info := slotInfo{
		slotType:  string(row[0]),
		plugin:    string(row[1]),
		database:  string(row[2]),
		walStatus: string(row[5]),
	}
	if row[3] != nil {
		if info.activePID, err = strconv.Atoi(string(row[3])); err != nil {
			return slotInfo{}, false, fmt.Errorf("look up slot %q: active_pid: %w", name, err)
		}
	}
	if row[4] != nil {
		if info.confirmed, err = pglogrepl.ParseLSN(string(row[4])); err != nil {
			return slotInfo{}, false, fmt.Errorf("look up slot %q: confirmed_flush_lsn: %w", name, err)
		}
	}
	return info, true, nil
}

// check reports why the slot called name cannot be streamed from on
// database, if it cannot.
func (s slotInfo) check(name, database string) error {
	switch {
	case s.slotType != "logical" || s.plugin != outputPlugin:
		return fmt.Errorf("slot %q is a %s slot for %q, not a logical slot for %s: use another slot name",
			name, s.slotType, s.plugin, outputPlugin)
	case s.database != database:
		return fmt.Errorf("slot %q is for database %q, not %q: use another slot name", name, s.database, database)
	case s.activePID != 0:
		return fmt.Errorf("slot %q is in use by server process %d: only one process can stream from a slot", name, s.activePID)
	case s.walStatus == "lost":
		return fmt.Errorf("slot %q was invalidated, because the server removed WAL it needed "+
			"(see max_slot_wal_keep_size): drop it with SELECT pg_drop_replication_slot(%s) to start again from the present",
			name, quoteLiteral(name))
	}
	return nil
}

// receiveLoop reads messages until ctx is cancelled or an error occurs, and
// sends each completed transaction to out. It also sends progress marks
// (transactions without events): one at startLSN, and one whenever its
// position moves on without a transaction, as after a keepalive.
//
// ReceiveMessage blocks until the server sends something, which on an idle
// database can take longer than wal_sender_timeout. Each receive therefore
// waits at most until the next status update is due; a timeout is not an
// error, it just gives the loop a chance to report its position.
//
// When ctx is cancelled, it reports its position to the server a last time
// and sends a last mark, each within finalTimeout, and returns ctx.Err().
func receiveLoop(ctx context.Context, logger *slog.Logger, conn *pgconn.PgConn,
	startLSN pglogrepl.LSN, interval time.Duration, out chan<- *change.Transaction) (err error) {

	// received is the position up to which WAL has been read from the
	// connection. delivered is the end of the last transaction handed to the
	// consumer; the server may discard WAL before it, so it only moves once
	// a transaction is safely delivered.
	received, delivered := startLSN, startLSN
	nextStatusDeadline := time.Now().Add(interval)
	asm := &assembler{dec: newDecoder()}

	// sendStatus reports both positions to the server. It is a closure, so
	// it always sees the current values of received and delivered, including
	// when deliver calls it while waiting for the consumer.
	sendStatus := func(ctx context.Context) error {
		err := pglogrepl.SendStandbyStatusUpdate(ctx, conn, pglogrepl.StandbyStatusUpdate{
			WALWritePosition: received,
			WALFlushPosition: delivered, // what logical replication treats as confirmed
			WALApplyPosition: delivered,
		})
		if err != nil {
			return fmt.Errorf("send status update: %w", err)
		}
		logger.Debug("sent status update", "received", received, "delivered", delivered)
		nextStatusDeadline = time.Now().Add(interval)
		return nil
	}

	// sent is the position of the last transaction or mark sent to out.
	var sent pglogrepl.LSN
	// markProgress sends a mark if delivered has moved past sent: every
	// transaction whose commit record is before delivered has been sent.
	markProgress := func(ctx context.Context) error {
		if delivered == 0 || delivered-1 <= sent {
			return nil
		}
		if err := deliver(ctx, out, &change.Transaction{LSN: change.LSN(delivered - 1)}, interval,
			func() error { return sendStatus(ctx) }); err != nil {
			return err
		}
		sent = delivered - 1
		return nil
	}

	// A named result lets this deferred function replace what the loop
	// returns.
	defer func() {
		if ctx.Err() == nil {
			return
		}
		// ctx is done, so these use a context of their own. The status
		// update records the position in the slot, where the next Stream
		// starts; the mark tells the consumer every transaction before
		// that position has been sent.
		final, cancel := context.WithTimeout(context.Background(), finalTimeout)
		defer cancel()
		if err := sendStatus(final); err != nil {
			logger.Warn("cannot report the final position", "err", err)
		}
		if err := markProgress(final); err != nil {
			logger.Debug("cannot send the final progress mark", "err", err)
		}
		err = ctx.Err()
	}()

	if err := markProgress(ctx); err != nil {
		return err
	}

	for {
		if !time.Now().Before(nextStatusDeadline) {
			if err := sendStatus(ctx); err != nil {
				return err
			}
		}

		recvCtx, cancel := context.WithDeadline(ctx, nextStatusDeadline)
		rawMsg, err := conn.ReceiveMessage(recvCtx)
		cancel()
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			if pgconn.Timeout(err) {
				continue
			}
			return fmt.Errorf("receive message: %w", err)
		}

		switch msg := rawMsg.(type) {
		case *pgproto3.ErrorResponse:
			return fmt.Errorf("server error: %s (SQLSTATE %s)", msg.Message, msg.Code)

		case *pgproto3.CopyData:
			if len(msg.Data) == 0 {
				return fmt.Errorf("received empty CopyData message")
			}
			// The first byte identifies the replication message type.
			switch msg.Data[0] {
			case pglogrepl.PrimaryKeepaliveMessageByteID:
				ka, err := pglogrepl.ParsePrimaryKeepaliveMessage(msg.Data[1:])
				if err != nil {
					return fmt.Errorf("parse keepalive: %w", err)
				}
				logger.Debug("keepalive", "serverWALEnd", ka.ServerWALEnd, "replyRequested", ka.ReplyRequested)
				delivered = confirmedAfterKeepalive(delivered, ka.ServerWALEnd, asm.inTransaction())
				received = max(received, delivered)
				if err := markProgress(ctx); err != nil {
					return err
				}
				if ka.ReplyRequested {
					// Force a status update on the next iteration.
					nextStatusDeadline = time.Time{}
				}

			case pglogrepl.XLogDataByteID:
				xld, err := pglogrepl.ParseXLogData(msg.Data[1:])
				if err != nil {
					return fmt.Errorf("parse xlogdata: %w", err)
				}
				received = xld.WALStart + pglogrepl.LSN(len(xld.WALData))

				tx, end, err := handleMessage(logger, asm, xld.WALData)
				if err != nil {
					return err
				}
				if tx != nil {
					if err := deliver(ctx, out, tx, interval, func() error { return sendStatus(ctx) }); err != nil {
						return err
					}
					sent = pglogrepl.LSN(tx.LSN)
				}
				// Also reached for empty transactions: nothing to deliver,
				// but their WAL is no longer needed.
				if end != 0 {
					delivered = end
					if tx == nil {
						if err := markProgress(ctx); err != nil {
							return err
						}
					}
				}

			default:
				logger.Warn("unknown replication message", "type", string(msg.Data[0]))
			}

		default:
			logger.Warn("unexpected message", "type", fmt.Sprintf("%T", rawMsg))
		}
	}
}

// confirmedAfterKeepalive returns the position that can be confirmed after a
// keepalive reporting serverWALEnd, given the position confirmed so far.
//
// WAL is shared by every table and database in the cluster, and pgoutput
// sends nothing for changes outside the publication (PostgreSQL 15+ skips
// even their BEGIN and COMMIT). Without this, an application writing only to
// unpublished tables would never move the confirmed position, and the server
// would retain its WAL until max_slot_wal_keep_size invalidates the slot.
//
// serverWALEnd is how far the server has decoded: every transaction that
// committed before it has already been sent. Between transactions, all of
// those have been delivered, so it is safe to confirm. Inside a transaction
// it is not: if the process stopped before delivering it, the server would
// resume after it, and the transaction would be lost.
func confirmedAfterKeepalive(delivered, serverWALEnd pglogrepl.LSN, inTransaction bool) pglogrepl.LSN {
	if inTransaction || serverWALEnd <= delivered {
		return delivered
	}
	return serverWALEnd
}

// handleMessage parses one pgoutput message and feeds it to asm. On COMMIT it
// returns the completed transaction (nil if it was empty) and the
// transaction's end position; otherwise both are zero.
func handleMessage(logger *slog.Logger, asm *assembler, walData []byte) (*change.Transaction, pglogrepl.LSN, error) {
	var endLSN pglogrepl.LSN
	m, err := pglogrepl.Parse(walData)
	if err != nil {
		return nil, 0, fmt.Errorf("parse pgoutput message: %w", err)
	}

	switch m := m.(type) {
	case *pglogrepl.BeginMessage:
		logger.Debug("begin", "xid", m.Xid, "lsn", m.FinalLSN.String(),
			"commitTime", m.CommitTime.UTC())
	case *pglogrepl.CommitMessage:
		endLSN = m.TransactionEndLSN
		logger.Debug("commit", "lsn", m.CommitLSN.String(),
			"endLSN", m.TransactionEndLSN.String())
	case *pglogrepl.RelationMessage:
		logger.Debug("relation", "table", tableName(m),
			"replicaIdentity", string(m.ReplicaIdentity))
	}

	tx, err := asm.add(m)
	if err != nil {
		return nil, 0, err
	}

	return tx, endLSN, nil
}

// replicationConnConfig parses connString, in either URL or keyword/value
// form, and enables logical replication mode for the connection.
func replicationConnConfig(connString string) (*pgconn.Config, error) {
	cfg, err := pgconn.ParseConfig(connString)
	if err != nil {
		// pgconn redacts the password in ParseConfig errors.
		return nil, fmt.Errorf("parse database url: %w", err)
	}
	cfg.RuntimeParams["replication"] = "database"
	PinSettings(cfg.RuntimeParams)
	return cfg, nil
}

// sessionSettings are sent when connecting. pgoutput writes column values
// with the session's output functions, so these settings decide the text the
// decoder parses; pinning them means server, database or role defaults
// cannot change it.
var sessionSettings = map[string]string{
	"datestyle":          "ISO",      // dates as 2026-12-23, the only style pgtype parses
	"intervalstyle":      "postgres", // the interval style pgtype parses
	"timezone":           "UTC",      // timestamptz text that is not reformatted stays in UTC
	"extra_float_digits": "3",        // floats in full precision on every server version
}

// quoteLiteral quotes s as a SQL string literal.
func quoteLiteral(s string) string {
	return "'" + strings.ReplaceAll(s, "'", "''") + "'"
}
