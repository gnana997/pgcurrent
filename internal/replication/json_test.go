package replication

import (
	"math"
	"reflect"
	"testing"

	"github.com/jackc/pgx/v5/pgtype"
)

func TestJSONValue(t *testing.T) {
	t.Parallel()

	numeric, err := newDecoder().decodeValue(pgtype.NumericOID, []byte("5.25"))
	if err != nil {
		t.Fatalf("decode numeric: %v", err)
	}

	tests := []struct {
		name  string
		input any
		want  any
	}{
		{name: "int64 beyond 2^53 keeps every digit", input: int64(9007199254740993), want: "9007199254740993"},
		{name: "numeric", input: numeric, want: "5.25"},
		{name: "NaN", input: math.NaN(), want: "NaN"},
		{name: "positive infinity", input: math.Inf(1), want: "Infinity"},
		{name: "negative infinity", input: math.Inf(-1), want: "-Infinity"},
		{name: "finite float64 is unchanged", input: float64(1.5), want: float64(1.5)},
		{name: "float32 NaN", input: float32(math.NaN()), want: "NaN"},
		{name: "float32 negative infinity", input: float32(math.Inf(-1)), want: "-Infinity"},
		{name: "finite float32 keeps its type", input: float32(1.1), want: float32(1.1)},
		{name: "infinite timestamp or date", input: pgtype.Infinity, want: "infinity"},
		{name: "negative infinite timestamp or date", input: pgtype.NegativeInfinity, want: "-infinity"},
		{name: "array elements are converted and nulls kept", input: []any{int64(1), nil}, want: []any{"1", nil}},
		{name: "string is unchanged", input: "hello", want: "hello"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got := jsonValue(tt.input)
			if !reflect.DeepEqual(got, tt.want) {
				t.Errorf("jsonValue(%v) = %#v (%T), want %#v (%T)", tt.input, got, got, tt.want, tt.want)
			}
		})
	}
}

// Events are shared between subscribers, so converting an array must build a
// new slice rather than overwrite the decoded one.
func TestJSONValueDoesNotModifyArray(t *testing.T) {
	t.Parallel()

	input := []any{int64(1), int64(2)}
	_ = jsonValue(input)

	want := []any{int64(1), int64(2)}
	if !reflect.DeepEqual(input, want) {
		t.Errorf("input after jsonValue = %#v, want %#v", input, want)
	}
}
