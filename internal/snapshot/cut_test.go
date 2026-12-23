package snapshot

import (
	"context"
	"slices"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/gnana997/pgcurrent/internal/change"
)

func TestContains(t *testing.T) {
	t.Parallel()

	// The snapshot of the psql example: 2212 running, 2213 just committed.
	c := Cut{Snapshot: Snapshot{Xmin: 2212, Xmax: 2214, Xip: []uint64{2212}}, LSN: 0x5000}
	for _, tc := range []struct {
		name   string
		xid    uint32
		commit uint64
		want   bool
	}{
		{"committed before the snapshot", 2213, 0x4000, true},
		{"long committed", 900, 0x1000, true},
		{"running at the snapshot, committed before the cut", 2212, 0x4F00, false},
		{"begun after the snapshot, committed before the cut", 2214, 0x4F80, false},
		{"committed at the cut", 2215, 0x5000, false},
		{"committed after the cut", 2300, 0x6000, false},
		// 2^31 transactions later, the 32-bit ID 2000 widens to before the
		// snapshot. Its commit position, past the cut, still says it is new.
		{"after the cut, with an ID that has wrapped", 2000, 0xFFFF_0000, false},
		{"at the cut, with an ID that has wrapped", 2000, 0x5000, false},
	} {
		if got := c.Contains(tc.xid, change.LSN(tc.commit)); got != tc.want {
			t.Errorf("%s: Contains(%d, %#x) = %v, want %v", tc.name, tc.xid, tc.commit, got, tc.want)
		}
	}
}

// recordingTx is a transaction that records the queries it runs, and
// answers each with the next of its results.
type recordingTx struct {
	pgx.Tx  // nil: only Exec and QueryRow are used
	queries []string
	results []string
}

func (tx *recordingTx) Exec(_ context.Context, sql string, _ ...any) (pgconn.CommandTag, error) {
	tx.queries = append(tx.queries, sql)
	return pgconn.CommandTag{}, nil
}

func (tx *recordingTx) QueryRow(_ context.Context, sql string, _ ...any) pgx.Row {
	tx.queries = append(tx.queries, sql)
	result := tx.results[0]
	tx.results = tx.results[1:]
	return textRow(result)
}

type textRow string

func (r textRow) Scan(dest ...any) error {
	*dest[0].(*string) = string(r)
	return nil
}

// TestTakeOrder checks that the cut's position is read after its snapshot is
// taken: read before, a transaction committing between the two would be in
// the snapshot, yet at or after the position.
func TestTakeOrder(t *testing.T) {
	t.Parallel()

	tx := &recordingTx{results: []string{"2212:2214:2212", "0/5000"}}
	c, err := lockAndTake(t.Context(), tx, []pgx.Identifier{{"public", "orders"}, {"app", "Notes"}})
	if err != nil {
		t.Fatal(err)
	}
	want := []string{
		`LOCK TABLE "public"."orders", "app"."Notes" IN ACCESS SHARE MODE`,
		"SELECT pg_current_snapshot()::text",
		"SELECT pg_current_wal_insert_lsn()::text",
	}
	if !slices.Equal(tx.queries, want) {
		t.Errorf("queries %q, want the lock, then the snapshot, then the WAL insert position", tx.queries)
	}
	if c.Snapshot.String() != "2212:2214:2212" || c.LSN != 0x5000 || !slices.Equal(c.Snapshot.Xip, []uint64{2212}) {
		t.Errorf("cut = %s at %s", c.Snapshot, c.LSN)
	}
}

func TestTakeErrors(t *testing.T) {
	t.Parallel()

	for _, results := range [][]string{
		{"not a snapshot", "0/5000"},
		{"2212:2214:2212", "not a position"},
	} {
		if _, err := take(t.Context(), &recordingTx{results: results}); err == nil {
			t.Errorf("take with results %q = nil error, want one", results)
		}
	}
}
