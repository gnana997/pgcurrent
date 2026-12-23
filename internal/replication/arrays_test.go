package replication

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgtype"
)

func TestDecodeArray(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		oid  uint32
		text string
		want string // JSON as clients see it, after jsonValue
	}{
		{name: "two dimensions keep their shape", oid: pgtype.Int4ArrayOID,
			text: `{{1,2},{3,4}}`, want: `[[1,2],[3,4]]`},
		{name: "three dimensions keep their shape", oid: pgtype.Int4ArrayOID,
			text: `{{{1,2}},{{3,4}}}`, want: `[[[1,2]],[[3,4]]]`},
		{name: "empty array is [] not null", oid: pgtype.Int4ArrayOID,
			text: `{}`, want: `[]`},
		{name: "custom lower bound is dropped", oid: pgtype.Int4ArrayOID,
			text: `[0:1]={7,8}`, want: `[7,8]`},
		{name: "NULL element differs from the text NULL", oid: pgtype.TextArrayOID,
			text: `{"a,b","NULL",NULL}`, want: `["a,b","NULL",null]`},
		{name: "timestamptz elements are in UTC", oid: pgtype.TimestamptzArrayOID,
			text: `{"2026-12-23 10:00:00+05:30",NULL}`, want: `["2026-12-23T04:30:00Z",null]`},
		{name: "date elements have no time", oid: pgtype.DateArrayOID,
			text: `{2026-12-23,"0044-03-15 BC",infinity}`, want: `["2026-12-23","0044-03-15 BC","infinity"]`},
		{name: "interval elements are ISO 8601, infinity included", oid: pgtype.IntervalArrayOID,
			text: `{"1 day",infinity,NULL}`, want: `["P1D","infinity",null]`},
		{name: "uuid elements are text", oid: pgtype.UUIDArrayOID,
			text: `{a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11}`, want: `["a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11"]`},
		{name: "jsonb elements are passed through", oid: pgtype.JSONBArrayOID,
			text: `{"{\"id\": 9007199254740993}",NULL}`, want: `[{"id":9007199254740993},null]`},
		{name: "int8 elements are strings", oid: pgtype.Int8ArrayOID,
			text: `{9007199254740993}`, want: `["9007199254740993"]`},
		{name: "numeric elements are exact strings", oid: pgtype.NumericArrayOID,
			text: `{1.10,NaN}`, want: `["1.10","NaN"]`},
		{name: "bytea elements are base64", oid: pgtype.ByteaArrayOID,
			text: `{"\\x0102"}`, want: `["AQI="]`},
		{name: "macaddr elements are text", oid: pgtype.MacaddrArrayOID,
			text: `{08:00:2b:01:02:03}`, want: `["08:00:2b:01:02:03"]`},
		{name: "range elements are text", oid: pgtype.Int4rangeArrayOID,
			text: `{"[1,5)","[7,9)"}`, want: `["[1,5)","[7,9)"]`},
		{name: "array of an unknown type stays text", oid: enumOID + 1,
			text: `{a,b}`, want: `"{a,b}"`},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, err := newDecoder().decodeValue(tt.oid, []byte(tt.text))
			if err != nil {
				t.Fatalf("decodeValue: %v", err)
			}
			b, err := json.Marshal(jsonValue(got))
			if err != nil {
				t.Fatalf("marshal: %v", err)
			}
			if string(b) != tt.want {
				t.Errorf("json = %s, want %s", b, tt.want)
			}
		})
	}
}

func TestDecodeArrayElementError(t *testing.T) {
	t.Parallel()

	_, err := newDecoder().decodeValue(pgtype.IntervalArrayOID, []byte(`{"1 day",soon}`))
	const want = "decode _interval: element 2: decode interval"
	if err == nil || !strings.Contains(err.Error(), want) {
		t.Fatalf("error = %v, want it to contain %q", err, want)
	}
}

func TestNestSubArraysDoNotShareSpace(t *testing.T) {
	t.Parallel()

	dims := []pgtype.ArrayDimension{{Length: 2, LowerBound: 1}, {Length: 2, LowerBound: 1}}
	got := nest([]any{1, 2, 3, 4}, dims)

	// If the first sub-array had spare capacity, this append would write
	// into the memory holding the second one.
	first := got[0].([]any)
	_ = append(first, 99)

	if want := []any{3, 4}; !reflect.DeepEqual(got[1], want) {
		t.Errorf("second sub-array = %v after appending to the first, want %v", got[1], want)
	}
}
