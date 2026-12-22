package replication

import (
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgtype"
)

func TestRelationCache(t *testing.T) {
	t.Parallel()

	t.Run("put then get returns the relation", func(t *testing.T) {
		t.Parallel()
		c := newRelationCache()
		want := testRelation(1, "orders", col("id", pgtype.Int8OID))
		c.put(want)

		got, err := c.relation(1)
		if err != nil {
			t.Fatalf("relation(1): unexpected error: %v", err)
		}
		if got != want {
			t.Errorf("relation(1) = %p, want %p", got, want)
		}
	})

	t.Run("unknown id is an error", func(t *testing.T) {
		t.Parallel()
		c := newRelationCache()

		_, err := c.relation(42)
		if err == nil {
			t.Fatal("relation(42): expected an error, got nil")
		}
		if !strings.Contains(err.Error(), "42") {
			t.Errorf("error %q should mention the relation id", err)
		}
	})

	t.Run("newer definition replaces older", func(t *testing.T) {
		t.Parallel()
		c := newRelationCache()
		c.put(testRelation(1, "orders", col("id", pgtype.Int8OID)))
		// e.g. after ALTER TABLE orders ADD COLUMN note text
		c.put(testRelation(1, "orders", col("id", pgtype.Int8OID), col("note", pgtype.TextOID)))

		got, err := c.relation(1)
		if err != nil {
			t.Fatalf("relation(1): unexpected error: %v", err)
		}
		if len(got.Columns) != 2 {
			t.Errorf("got %d columns, want 2 (the newer definition)", len(got.Columns))
		}
	})

	t.Run("caches are independent", func(t *testing.T) {
		t.Parallel()
		a, b := newRelationCache(), newRelationCache()
		a.put(testRelation(1, "orders", col("id", pgtype.Int8OID)))

		if _, err := b.relation(1); err == nil {
			t.Error("a relation stored in one cache must not appear in another")
		}
	})
}

func TestTableName(t *testing.T) {
	t.Parallel()

	if got := tableName(testRelation(1, "orders")); got != "public.orders" {
		t.Errorf("tableName = %q, want %q", got, "public.orders")
	}
}
