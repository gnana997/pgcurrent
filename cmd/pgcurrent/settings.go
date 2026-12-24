package main

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"
)

// serverSettings are the PostgreSQL settings pgcurrent depends on.
type serverSettings struct {
	walLevel string // must be "logical" for logical replication
	// slotWALKeepSize is max_slot_wal_keep_size: how much WAL the server
	// keeps for a slot that falls behind. "-1" keeps it all.
	slotWALKeepSize string
}

// readServerSettings reads the settings over conn. They are readable by
// any role.
func readServerSettings(ctx context.Context, conn *pgx.Conn) (serverSettings, error) {
	var s serverSettings
	err := conn.QueryRow(ctx,
		`SELECT current_setting('wal_level'), current_setting('max_slot_wal_keep_size')`,
	).Scan(&s.walLevel, &s.slotWALKeepSize)
	if err != nil {
		return serverSettings{}, fmt.Errorf("read server settings: %w", err)
	}
	return s, nil
}

// noWALLimit is the warning for a server that keeps all WAL for a slot.
const noWALLimit = "max_slot_wal_keep_size is -1, so PostgreSQL keeps all WAL for the slot " +
	"while pgcurrent is stopped or behind, until its disk is full: set a limit, " +
	"as with ALTER SYSTEM SET max_slot_wal_keep_size = '10GB' and SELECT pg_reload_conf()"

// check returns an error if pgcurrent cannot stream from a server with
// these settings, and else a warning if streaming puts the server at risk,
// or "". A temporary slot is dropped when pgcurrent stops, so it cannot
// keep WAL for long.
func (s serverSettings) check(temporarySlot bool) (warning string, err error) {
	if s.walLevel != "logical" {
		return "", fmt.Errorf("wal_level is %q, and logical replication needs \"logical\": "+
			"set wal_level = logical and restart PostgreSQL", s.walLevel)
	}
	if s.slotWALKeepSize == "-1" && !temporarySlot {
		return noWALLimit, nil
	}
	return "", nil
}
