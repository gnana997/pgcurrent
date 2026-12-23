package snapshot

import (
	"context"
	"fmt"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
)

// TestSeesMatchesPostgres takes a snapshot while one transaction is
// running, another has just committed and a third comes after, and checks
// that Sees agrees with the rows a query using the snapshot returns.
func TestSeesMatchesPostgres(t *testing.T) {
	dsn := os.Getenv("PGCURRENT_TEST_DB")
	if dsn == "" {
		t.Skip("PGCURRENT_TEST_DB not set; skipping integration test")
	}
	ctx := t.Context()
	connect := func() *pgx.Conn {
		conn, err := pgx.Connect(ctx, dsn)
		if err != nil {
			t.Fatalf("connect: %v", err)
		}
		t.Cleanup(func() { _ = conn.Close(context.Background()) })
		return conn
	}
	slow, quick, reader := connect(), connect(), connect()
	exec := func(conn *pgx.Conn, sql string, args ...any) {
		t.Helper()
		if _, err := conn.Exec(ctx, sql, args...); err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
	}

	table := fmt.Sprintf("snapshot_test_%d", time.Now().UnixNano())
	exec(slow, "CREATE TABLE "+table+" (id int PRIMARY KEY)")
	t.Cleanup(func() {
		if _, err := slow.Exec(context.Background(), "DROP TABLE "+table); err != nil {
			t.Errorf("drop table: %v", err)
		}
	})
	insert := "INSERT INTO " + table + " VALUES ($1)"

	exec(slow, insert, 1) // committed long before the snapshot
	exec(slow, "BEGIN")
	exec(slow, insert, 2) // running when the snapshot is taken
	exec(quick, insert, 3)

	exec(reader, "BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY")
	var text string
	if err := reader.QueryRow(ctx, "SELECT pg_current_snapshot()::text").Scan(&text); err != nil {
		t.Fatalf("pg_current_snapshot: %v", err)
	}
	s, err := Parse(text)
	if err != nil {
		t.Fatal(err)
	}

	exec(slow, "COMMIT")
	exec(slow, insert, 4) // committed after the snapshot

	seen := ids(t, reader, "SELECT id, xmin::text FROM "+table)
	exec(reader, "COMMIT")
	all := ids(t, reader, "SELECT id, xmin::text FROM "+table)
	if len(all) != 4 {
		t.Fatalf("rows %v, want 4", all)
	}
	for id, xid := range all {
		_, inSnapshot := seen[id]
		if got := s.Sees(s.Widen(xid)); got != inSnapshot {
			t.Errorf("snapshot %s: row %d, written by transaction %d: Sees = %v, but the query using it returned the row: %v",
				s, id, xid, got, inSnapshot)
		}
	}
	// The case that makes the running list necessary: row 2's transaction
	// began before row 3's, yet the snapshot sees only row 3.
	if _, ok := seen[2]; ok || len(seen) != 2 {
		t.Errorf("the snapshot's query returned rows %v, want 1 and 3", seen)
	}
}

// ids returns the rows sql returns, as (id, 32-bit xid) pairs, by id.
func ids(t *testing.T, conn *pgx.Conn, sql string) map[int]uint32 {
	t.Helper()
	rows, err := conn.Query(t.Context(), sql)
	if err != nil {
		t.Fatalf("%s: %v", sql, err)
	}
	got := map[int]uint32{}
	for rows.Next() {
		var id int
		var xid string
		if err := rows.Scan(&id, &xid); err != nil {
			t.Fatal(err)
		}
		n, err := strconv.ParseUint(xid, 10, 32)
		if err != nil {
			t.Fatal(err)
		}
		got[id] = uint32(n)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("%s: %v", sql, err)
	}
	return got
}
