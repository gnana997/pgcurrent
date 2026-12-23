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
		{name: "int2", oid: pgtype.Int2OID, text: "7", check: equals(int16(7))},
		{name: "oid", oid: pgtype.OIDOID, text: "26", check: equals(uint32(26))},
		{name: "float4", oid: pgtype.Float4OID, text: "1.5", check: equals(float32(1.5))},
		{name: "bytea", oid: pgtype.ByteaOID, text: `\x0102`, check: equals([]byte{1, 2})},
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
			name: "timestamptz outside RFC 3339 years keeps PostgreSQL's text",
			oid:  pgtype.TimestamptzOID, text: "0044-03-15 10:00:00+00 BC",
			check: equals("0044-03-15 10:00:00+00 BC"),
		},
		{name: "date", oid: pgtype.DateOID, text: "2026-12-23", check: equals("2026-12-23")},
		{name: "date BC", oid: pgtype.DateOID, text: "0044-03-15 BC", check: equals("0044-03-15 BC")},
		{name: "date infinity", oid: pgtype.DateOID, text: "infinity", check: equals("infinity")},
		{name: "time", oid: pgtype.TimeOID, text: "10:00:00.5", check: equals("10:00:00.5")},
		{name: "time end of day", oid: pgtype.TimeOID, text: "24:00:00", check: equals("24:00:00")},
		{
			name: "timestamp has no offset",
			oid:  pgtype.TimestampOID, text: "2026-12-23 10:00:00.5",
			check: equals("2026-12-23T10:00:00.5"),
		},
		{
			name: "timestamp in year 1",
			oid:  pgtype.TimestampOID, text: "0001-01-01 00:00:00",
			check: equals("0001-01-01T00:00:00"),
		},
		{
			name: "timestamp BC keeps PostgreSQL's text",
			oid:  pgtype.TimestampOID, text: "0044-03-15 10:00:00 BC",
			check: equals("0044-03-15 10:00:00 BC"),
		},
		{
			name: "timestamp after 9999 keeps PostgreSQL's text",
			oid:  pgtype.TimestampOID, text: "10000-01-01 00:00:00",
			check: equals("10000-01-01 00:00:00"),
		},
		{
			name: "timestamp infinity",
			oid:  pgtype.TimestampOID, text: "-infinity",
			check: equals(pgtype.NegativeInfinity),
		},
		{
			name: "interval is an ISO 8601 duration",
			oid:  pgtype.IntervalOID, text: "1 year 2 mons 3 days 04:05:06.5",
			check: equals("P1Y2M3DT4H5M6.5S"),
		},
		{name: "interval infinity", oid: pgtype.IntervalOID, text: "infinity", check: equals("infinity")},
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
		{name: "invalid interval", oid: pgtype.IntervalOID, text: "soon", wantErr: "decode interval"},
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

// TestDecodeValueKeepsText checks that types without a better JSON form are
// returned as PostgreSQL's text, exactly as sent. Several of them decoded
// badly through pgtype: macaddr and xml as bytes (base64 in JSON), "char" as
// a number, ranges and geometric types as Go structs, and inet host
// addresses with an added prefix length.
func TestDecodeValueKeepsText(t *testing.T) {
	t.Parallel()

	const moneyOID = 790 // not defined by pgtype

	tests := []struct {
		name string
		oid  uint32
		text string
	}{
		{"text", pgtype.TextOID, "Pen"},
		{"char(n) keeps its padding", pgtype.BPCharOID, "ab  "},
		{"uuid", pgtype.UUIDOID, "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11"},
		{"date", pgtype.DateOID, "2026-12-23"},
		{"time", pgtype.TimeOID, "10:00:00.5"},
		{"timetz", pgtype.TimetzOID, "10:00:00+05:30"},
		{"inet host has no prefix length", pgtype.InetOID, "10.0.0.1"},
		{"inet", pgtype.InetOID, "10.0.0.1/8"},
		{"cidr", pgtype.CIDROID, "10.0.0.0/8"},
		{"macaddr", pgtype.MacaddrOID, "08:00:2b:01:02:03"},
		{"macaddr8", pgtype.Macaddr8OID, "08:00:2b:01:02:03:04:05"},
		{"xml", pgtype.XMLOID, "<a>b</a>"},
		{`"char"`, pgtype.QCharOID, "a"},
		{"int4range", pgtype.Int4rangeOID, "[1,5)"},
		{"tstzrange in UTC, the session time zone", pgtype.TstzrangeOID, `["2026-12-23 10:00:00+00",)`},
		{"int4multirange", pgtype.Int4multirangeOID, "{[1,5),[7,9)}"},
		{"point", pgtype.PointOID, "(1,2)"},
		{"box", pgtype.BoxOID, "(1,2),(0,0)"},
		{"bit", pgtype.BitOID, "101"},
		{"varbit", pgtype.VarbitOID, "1011"},
		{"tsvector", pgtype.TSVectorOID, "'cat':2 'fat':1"},
		{"xid", pgtype.XIDOID, "758"},
		{"money", moneyOID, "$1.00"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, err := newDecoder().decodeValue(tt.oid, []byte(tt.text))
			if err != nil {
				t.Fatalf("decodeValue: %v", err)
			}
			equals(tt.text)(t, got)
		})
	}
}

// TestDecodeInterval checks intervals against PostgreSQL's own output: text
// is what the server sends with IntervalStyle = postgres, and want is what it
// prints for the same value with IntervalStyle = iso_8601.
func TestDecodeInterval(t *testing.T) {
	t.Parallel()

	tests := []struct{ text, want string }{
		{"1 year 2 mons 3 days 04:05:06.5", "P1Y2M3DT4H5M6.5S"},
		{"-00:00:01.5", "PT-1.5S"},
		{"00:00:00", "PT0S"},
		{"1 mon -2 days", "P1M-2D"},
		{"-1 years -2 mons", "P-1Y-2M"},
		{"00:00:00.000001", "PT0.000001S"},
		{"-1 days +02:03:04", "P-1DT2H3M4S"},
		{"1 day -00:00:00.25", "P1DT-0.25S"},
		{"25:00:00", "PT25H"},
		{"-02:00:00", "PT-2H"},
		{"00:01:30.123456", "PT1M30.123456S"},
		{"00:59:00", "PT59M"},
		{"-00:00:00.5", "PT-0.5S"},
		{"-00:01:00.5", "PT-1M-0.5S"},
		{"178000000 years", "P178000000Y"},
		{"infinity", "infinity"},
		{"-infinity", "-infinity"},
	}
	for _, tt := range tests {
		t.Run(tt.text, func(t *testing.T) {
			t.Parallel()

			got, err := newDecoder().decodeValue(pgtype.IntervalOID, []byte(tt.text))
			if err != nil {
				t.Fatalf("decodeValue: %v", err)
			}
			if got != tt.want {
				t.Errorf("got %v, want %q", got, tt.want)
			}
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
