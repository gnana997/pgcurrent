package replication

import (
	"maps"
	"strings"
	"testing"

	"github.com/jackc/pglogrepl"
)

// testRelation builds a Relation message for public.<table> with the given
// column names. The first column is marked as the replica identity key.
func testRelation(id uint32, table string, cols ...string) *pglogrepl.RelationMessage {
	rel := &pglogrepl.RelationMessage{RelationID: id, Namespace: "public", RelationName: table}
	for i, name := range cols {
		col := &pglogrepl.RelationMessageColumn{Name: name}
		if i == 0 {
			col.Flags = columnFlagKey
		}
		rel.Columns = append(rel.Columns, col)
	}
	rel.ColumnNum = uint16(len(rel.Columns))
	return rel
}

// Tuple column builders, one per wire data type.
func text(s string) *pglogrepl.TupleDataColumn {
	return &pglogrepl.TupleDataColumn{DataType: pglogrepl.TupleDataTypeText, Data: []byte(s)}
}

func null() *pglogrepl.TupleDataColumn {
	return &pglogrepl.TupleDataColumn{DataType: pglogrepl.TupleDataTypeNull}
}

func toast() *pglogrepl.TupleDataColumn {
	return &pglogrepl.TupleDataColumn{DataType: pglogrepl.TupleDataTypeToast}
}

func tuple(cols ...*pglogrepl.TupleDataColumn) *pglogrepl.TupleData {
	return &pglogrepl.TupleData{ColumnNum: uint16(len(cols)), Columns: cols}
}

func TestRelationCache(t *testing.T) {
	t.Parallel()

	t.Run("put then get returns the relation", func(t *testing.T) {
		t.Parallel()
		c := newRelationCache()
		want := testRelation(1, "orders", "id")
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
		c.put(testRelation(1, "orders", "id"))
		c.put(testRelation(1, "orders", "id", "note")) // e.g. after ALTER TABLE ADD COLUMN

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
		a.put(testRelation(1, "orders", "id"))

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

func TestColumnValues(t *testing.T) {
	t.Parallel()

	rel := testRelation(1, "orders", "id", "item", "note")

	tests := []struct {
		name    string
		tuple   *pglogrepl.TupleData
		want    map[string]any
		wantErr string // substring of the expected error; empty means success
	}{
		{
			name:  "text values",
			tuple: tuple(text("7"), text("Pen"), text("gift")),
			want:  map[string]any{"id": "7", "item": "Pen", "note": "gift"},
		},
		{
			name:  "NULL is nil, distinct from empty string",
			tuple: tuple(text("7"), text(""), null()),
			want:  map[string]any{"id": "7", "item": "", "note": nil},
		},
		{
			name:  "unchanged TOAST value",
			tuple: tuple(text("7"), text("Pen"), toast()),
			want:  map[string]any{"id": "7", "item": "Pen", "note": unchanged},
		},
		{
			name:  "nil tuple yields nil map",
			tuple: nil,
			want:  nil,
		},
		{
			name:    "too few columns",
			tuple:   tuple(text("7"), text("Pen")),
			wantErr: "tuple has 2 columns, relation has 3",
		},
		{
			name:    "too many columns",
			tuple:   tuple(text("7"), text("Pen"), null(), null()),
			wantErr: "tuple has 4 columns, relation has 3",
		},
		{
			name: "binary data is rejected",
			tuple: tuple(text("7"), text("Pen"),
				&pglogrepl.TupleDataColumn{DataType: pglogrepl.TupleDataTypeBinary}),
			wantErr: "unsupported tuple data type",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, err := columnValues(rel, tt.tuple)

			if tt.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
					t.Fatalf("error = %v, want it to contain %q", err, tt.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if !maps.Equal(got, tt.want) {
				t.Errorf("got %v, want %v", got, tt.want)
			}
			// maps.Equal treats nil and empty maps as equal; be strict here.
			if (got == nil) != (tt.want == nil) {
				t.Errorf("got nil=%t, want nil=%t", got == nil, tt.want == nil)
			}
		})
	}
}

func TestOldValues(t *testing.T) {
	t.Parallel()

	rel := testRelation(1, "orders", "id", "item", "note") // id is the key

	tests := []struct {
		name      string
		tupleType uint8
		tuple     *pglogrepl.TupleData
		want      map[string]any
	}{
		{
			// Non-key columns are NULL placeholders, not real NULLs.
			name:      "key tuple keeps only key columns",
			tupleType: pglogrepl.UpdateMessageTupleTypeKey,
			tuple:     tuple(text("900"), null(), null()),
			want:      map[string]any{"id": "900"},
		},
		{
			name:      "full old row keeps every column, including real NULLs",
			tupleType: pglogrepl.UpdateMessageTupleTypeOld,
			tuple:     tuple(text("900"), text("Pen"), null()),
			want:      map[string]any{"id": "900", "item": "Pen", "note": nil},
		},
		{
			name:      "no old row",
			tupleType: pglogrepl.UpdateMessageTupleTypeNone,
			tuple:     nil,
			want:      nil,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, err := oldValues(rel, tt.tupleType, tt.tuple)
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if !maps.Equal(got, tt.want) || (got == nil) != (tt.want == nil) {
				t.Errorf("got %v, want %v", got, tt.want)
			}
		})
	}
}
