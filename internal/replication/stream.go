// Package replication consumes the PostgreSQL logical replication stream
// using the built-in pgoutput plugin.
//
// A replication connection goes through three phases:
//
//  1. Setup: IDENTIFY_SYSTEM, CREATE_REPLICATION_SLOT and START_REPLICATION,
//     each a normal request/response exchange.
//  2. Streaming: after START_REPLICATION the connection is in COPY BOTH mode.
//     The server pushes WAL data and keepalives; the client periodically
//     reports its position with standby status updates.
//  3. Shutdown: closing the connection drops the temporary slot.
package replication

import (
	"context"
	"fmt"
	"log/slog"
	"regexp"
	"strings"
	"time"

	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgproto3"
)

// outputPlugin is the logical decoding plugin shipped with PostgreSQL 10+.
const outputPlugin = "pgoutput"

// slotNameRe matches valid replication slot names: lower-case letters,
// digits and underscores, at most 63 bytes (NAMEDATALEN - 1).
var slotNameRe = regexp.MustCompile(`^[a-z0-9_]{1,63}$`)

// Config configures Stream. Zero values are replaced with defaults.
type Config struct {
	// DatabaseURL is a standard PostgreSQL connection URL.
	// replication=database is added automatically.
	DatabaseURL string

	// SlotName is the replication slot to create. Default "pgcurrent".
	SlotName string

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

// Stream opens a replication connection, starts streaming from the current
// end of WAL and logs every decoded message. It returns ctx.Err() when ctx is
// cancelled, or the first error encountered.
func Stream(ctx context.Context, logger *slog.Logger, cfg Config) error {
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

	// A temporary slot is dropped automatically when the connection closes,
	// so it can never retain WAL after the process exits.
	slot, err := pglogrepl.CreateReplicationSlot(ctx, conn, cfg.SlotName, outputPlugin,
		pglogrepl.CreateReplicationSlotOptions{Temporary: true})
	if err != nil {
		return fmt.Errorf("create slot %q: %w", cfg.SlotName, err)
	}
	logger.Info("created temporary slot",
		"slot", slot.SlotName, "consistentPoint", slot.ConsistentPoint)

	// Plugin arguments are inserted verbatim into the START_REPLICATION
	// command, e.g. (proto_version '1', publication_names 'pgcurrent').
	err = pglogrepl.StartReplication(ctx, conn, cfg.SlotName, sys.XLogPos,
		pglogrepl.StartReplicationOptions{PluginArgs: []string{
			"proto_version '1'",
			"publication_names " + quoteLiteral(cfg.Publication),
		}})
	if err != nil {
		return fmt.Errorf("start replication: %w", err)
	}
	logger.Info("streaming started", "from", sys.XLogPos)

	return receiveLoop(ctx, logger, conn, sys.XLogPos, cfg.StatusInterval)
}

// receiveLoop reads messages until ctx is cancelled or an error occurs.
//
// ReceiveMessage blocks until the server sends something, which on an idle
// database can take longer than wal_sender_timeout. Each receive therefore
// waits at most until the next status update is due; a timeout is not an
// error, it just gives the loop a chance to report its position.
func receiveLoop(ctx context.Context, logger *slog.Logger, conn *pgconn.PgConn,
	startLSN pglogrepl.LSN, interval time.Duration) error {

	// clientXLogPos is the position up to which all WAL has been received.
	clientXLogPos := startLSN
	nextStatusDeadline := time.Now().Add(interval)
	dec := newDecoder()

	for {
		if !time.Now().Before(nextStatusDeadline) {
			err := pglogrepl.SendStandbyStatusUpdate(ctx, conn,
				pglogrepl.StandbyStatusUpdate{WALWritePosition: clientXLogPos})
			if err != nil {
				return fmt.Errorf("send status update: %w", err)
			}
			logger.Debug("sent status update", "position", clientXLogPos)
			nextStatusDeadline = time.Now().Add(interval)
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
				if ka.ReplyRequested {
					// Force a status update on the next iteration.
					nextStatusDeadline = time.Time{}
				}

			case pglogrepl.XLogDataByteID:
				xld, err := pglogrepl.ParseXLogData(msg.Data[1:])
				if err != nil {
					return fmt.Errorf("parse xlogdata: %w", err)
				}
				if err := logMessage(logger, dec, xld.WALData); err != nil {
					return err
				}
				clientXLogPos = xld.WALStart + pglogrepl.LSN(len(xld.WALData))

			default:
				logger.Warn("unknown replication message", "type", string(msg.Data[0]))
			}

		default:
			logger.Warn("unexpected message", "type", fmt.Sprintf("%T", rawMsg))
		}
	}
}

// logMessage decodes a single pgoutput message and logs its main fields.
// Relation messages are stored in dec; row data of changes is decoded with it.
func logMessage(logger *slog.Logger, dec *decoder, walData []byte) error {
	m, err := pglogrepl.Parse(walData)
	if err != nil {
		return fmt.Errorf("parse pgoutput message: %w", err)
	}

	switch m := m.(type) {
	case *pglogrepl.BeginMessage:
		logger.Info("BEGIN", "xid", m.Xid, "finalLSN", m.FinalLSN, "commitTime", m.CommitTime)

	case *pglogrepl.RelationMessage:
		dec.relations.put(m)
		cols := make([]string, len(m.Columns))
		for i, c := range m.Columns {
			cols[i] = c.Name
		}
		logger.Info("RELATION", "id", m.RelationID, "table", tableName(m),
			"columns", cols, "replicaIdentity", string(m.ReplicaIdentity))

	case *pglogrepl.InsertMessage:
		rel, err := dec.relations.relation(m.RelationID)
		if err != nil {
			return fmt.Errorf("insert: %w", err)
		}
		row, err := dec.columnValues(rel, m.Tuple)
		if err != nil {
			return fmt.Errorf("insert: %w", err)
		}
		logger.Info("INSERT", "table", tableName(rel), "row", row)

	case *pglogrepl.UpdateMessage:
		rel, err := dec.relations.relation(m.RelationID)
		if err != nil {
			return fmt.Errorf("update: %w", err)
		}
		row, err := dec.columnValues(rel, m.NewTuple)
		if err != nil {
			return fmt.Errorf("update: %w", err)
		}
		// The old row is sent only when the replica identity columns changed
		// (key columns only) or the table uses REPLICA IDENTITY FULL.
		old, err := dec.oldValues(rel, m.OldTupleType, m.OldTuple)
		if err != nil {
			return fmt.Errorf("update (old row): %w", err)
		}
		logger.Info("UPDATE", "table", tableName(rel), "row", row, "old", old)

	case *pglogrepl.DeleteMessage:
		rel, err := dec.relations.relation(m.RelationID)
		if err != nil {
			return fmt.Errorf("delete: %w", err)
		}
		// Contains the replica identity columns, or the whole row with
		// REPLICA IDENTITY FULL.
		old, err := dec.oldValues(rel, m.OldTupleType, m.OldTuple)
		if err != nil {
			return fmt.Errorf("delete: %w", err)
		}
		logger.Info("DELETE", "table", tableName(rel), "old", old)

	case *pglogrepl.TruncateMessage:
		for _, id := range m.RelationIDs {
			rel, err := dec.relations.relation(id)
			if err != nil {
				return fmt.Errorf("truncate: %w", err)
			}
			logger.Info("TRUNCATE", "table", tableName(rel))
		}

	case *pglogrepl.CommitMessage:
		logger.Info("COMMIT", "commitLSN", m.CommitLSN, "endLSN", m.TransactionEndLSN)

	default:
		logger.Info("unhandled message", "type", fmt.Sprintf("%T", m))
	}
	return nil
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
	return cfg, nil
}

// quoteLiteral quotes s as a SQL string literal.
func quoteLiteral(s string) string {
	return "'" + strings.ReplaceAll(s, "'", "''") + "'"
}
