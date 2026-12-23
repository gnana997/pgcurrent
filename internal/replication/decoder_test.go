package replication

import (
	"encoding/json"
	"maps"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5/pgtype"
)

// ordersRelation mirrors a small orders table: a bigint key, a text column,
// an enum column (unknown to pgtype) and a nullable text column.
func ordersRelation() *pglogrepl.RelationMessage {
	return testRelation(1, "orders",
		col("id", pgtype.Int8OID), // replica identity key
		col("item", pgtype.TextOID),
		col("status", enumOID),
		col("note", pgtype.TextOID),
	)
}

func TestDecodeValue(t *testing.T) {
	t.Parallel()

	const uuidText = "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11"
	instant := time.Date(2026, 12, 22, 20, 37, 13, 500_000_000, time.UTC)

	tests := []struct {
		name    string
		oid     uint32
		text    string
		check   func(t *testing.T, got any) // nil when an error is expected
		wantErr string
	}{
		{name: "int8", oid: pgtype.Int8OID, text: "900", check: equals(int64(900))},
		{name: "int4", oid: pgtype.Int4OID, text: "42", check: equals(int32(42))},
		{name: "text", oid: pgtype.TextOID, text: "Pen", check: equals("Pen")},
		{name: "bool", oid: pgtype.BoolOID, text: "t", check: equals(true)},
		{name: "float8", oid: pgtype.Float8OID, text: "0.1", check: equals(0.1)},
		{
			name: "timestamptz is normalized to UTC",
			oid:  pgtype.TimestamptzOID, text: "2026-12-22 20:37:13.5+00",
			check: utcTime(instant),
		},
		{
			name: "timestamptz with another offset is the same instant in UTC",
			oid:  pgtype.TimestamptzOID, text: "2026-12-23 02:07:13.5+05:30",
			check: utcTime(instant),
		},
		{
			name: "uuid is canonical text, not [16]byte",
			oid:  pgtype.UUIDOID, text: uuidText,
			check: equals(uuidText),
		},
		{
			// pgtype.Numeric holds a *big.Int, so compare what clients will
			// see: its exact JSON encoding.
			name: "numeric stays exact",
			oid:  pgtype.NumericOID, text: "12345678901234567890.25",
			check: marshalsTo("12345678901234567890.25"),
		},
		{
			// Parsed into Go values, the id would become a float64 ending in
			// ...992 and the price 1.1.
			name: "jsonb is passed through verbatim",
			oid:  pgtype.JSONBOID, text: `{"id": 9007199254740993, "price": 1.10}`,
			check: marshalsTo(`{"id":9007199254740993,"price":1.10}`),
		},
		{
			// A map would sort the keys.
			name: "json keeps its key order",
			oid:  pgtype.JSONOID, text: `{"b": 1, "a": 2}`,
			check: marshalsTo(`{"b":1,"a":2}`),
		},
		{
			name: "array stays structured",
			oid:  pgtype.TextArrayOID, text: "{alice,bob}",
			check: equals([]any{"alice", "bob"}),
		},
		{
			name: "unknown OID falls back to text",
			oid:  enumOID, text: "shipped",
			check: equals("shipped"),
		},
		{name: "invalid int8", oid: pgtype.Int8OID, text: "abc", wantErr: "decode int8"},
		{name: "invalid timestamptz", oid: pgtype.TimestamptzOID, text: "yesterday-ish", wantErr: "decode timestamptz"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, err := newDecoder().decodeValue(tt.oid, []byte(tt.text))

			if tt.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
					t.Fatalf("error = %v, want it to contain %q", err, tt.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			tt.check(t, got)
		})
	}
}

func TestDecodeValueCopiesJSON(t *testing.T) {
	t.Parallel()

	for _, oid := range []uint32{pgtype.JSONOID, pgtype.JSONBOID} {
		data := []byte(`{"a":1}`)
		got, err := newDecoder().decodeValue(oid, data)
		if err != nil {
			t.Fatalf("decodeValue(%d): %v", oid, err)
		}
		data[2] = 'X' // the caller reuses its buffer
		marshalsTo(`{"a":1}`)(t, got)
	}
}

// equals checks that got has the same dynamic type and value as want.
// reflect.DeepEqual is used because == panics on uncomparable dynamic types
// such as maps and slices.
func equals(want any) func(*testing.T, any) {
	return func(t *testing.T, got any) {
		t.Helper()
		if !reflect.DeepEqual(got, want) {
			t.Errorf("got %#v (%T), want %#v (%T)", got, got, want, want)
		}
	}
}

// utcTime checks that got is a time.Time for the instant want, in UTC.
func utcTime(want time.Time) func(*testing.T, any) {
	return func(t *testing.T, got any) {
		t.Helper()
		tm, ok := got.(time.Time)
		if !ok {
			t.Fatalf("got %T, want time.Time", got)
		}
		// Equal compares instants; == would also compare locations.
		if !tm.Equal(want) {
			t.Errorf("got %v, want instant %v", tm, want)
		}
		if tm.Location() != time.UTC {
			t.Errorf("location = %v, want UTC", tm.Location())
		}
	}
}

// marshalsTo checks the JSON encoding of got.
func marshalsTo(want string) func(*testing.T, any) {
	return func(t *testing.T, got any) {
		t.Helper()
		b, err := json.Marshal(got)
		if err != nil {
			t.Fatalf("marshal %T: %v", got, err)
		}
		if string(b) != want {
			t.Errorf("json = %s, want %s", b, want)
		}
	}
}

func TestColumnValues(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		tuple   *pglogrepl.TupleData
		want    map[string]any
		wantErr string // substring of the expected error; empty means success
	}{
		{
			name:  "values are decoded by type",
			tuple: tuple(text("7"), text("Pen"), text("shipped"), text("gift")),
			want: map[string]any{
				"id":     int64(7),  // int8 → int64, not the string "7"
				"item":   "Pen",     // text → string
				"status": "shipped", // unknown OID → text as-is
				"note":   "gift",
			},
		},
		{
			name:  "NULL is nil, distinct from empty string",
			tuple: tuple(text("7"), text(""), text("pending"), null()),
			want:  map[string]any{"id": int64(7), "item": "", "status": "pending", "note": nil},
		},
		{
			name:  "unchanged TOAST value",
			tuple: tuple(text("7"), text("Pen"), text("pending"), toast()),
			want:  map[string]any{"id": int64(7), "item": "Pen", "status": "pending", "note": unchanged},
		},
		{
			name:  "nil tuple yields nil map",
			tuple: nil,
			want:  nil,
		},
		{
			name:    "invalid value for the column type",
			tuple:   tuple(text("abc"), text("Pen"), text("pending"), null()),
			wantErr: "public.orders.id: decode int8",
		},
		{
			name:    "too few columns",
			tuple:   tuple(text("7"), text("Pen"), text("pending")),
			wantErr: "tuple has 3 columns, relation has 4",
		},
		{
			name:    "too many columns",
			tuple:   tuple(text("7"), text("Pen"), text("pending"), null(), null()),
			wantErr: "tuple has 5 columns, relation has 4",
		},
		{
			name: "binary data is rejected",
			tuple: tuple(text("7"), text("Pen"), text("pending"),
				&pglogrepl.TupleDataColumn{DataType: pglogrepl.TupleDataTypeBinary}),
			wantErr: "unsupported tuple data type",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			// A decoder per subtest: decoders are per-connection and must not
			// be shared between goroutines, and parallel subtests run in
			// separate goroutines.
			d := newDecoder()
			got, err := d.columnValues(ordersRelation(), tt.tuple)

			if tt.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
					t.Fatalf("error = %v, want it to contain %q", err, tt.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			// maps.Equal compares values with ==, which also compares their
			// dynamic types: int64(7) != int32(7) != "7".
			if !maps.Equal(got, tt.want) {
				t.Errorf("got %#v, want %#v", got, tt.want)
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
			tuple:     tuple(text("900"), null(), null(), null()),
			want:      map[string]any{"id": int64(900)},
		},
		{
			name:      "full old row keeps every column, including real NULLs",
			tupleType: pglogrepl.UpdateMessageTupleTypeOld,
			tuple:     tuple(text("900"), text("Pen"), text("pending"), null()),
			want:      map[string]any{"id": int64(900), "item": "Pen", "status": "pending", "note": nil},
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

			d := newDecoder()
			got, err := d.oldValues(ordersRelation(), tt.tupleType, tt.tuple)
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if !maps.Equal(got, tt.want) || (got == nil) != (tt.want == nil) {
				t.Errorf("got %#v, want %#v", got, tt.want)
			}
		})
	}
}
