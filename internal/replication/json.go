package replication

import (
	"math"
	"strconv"

	"github.com/jackc/pgx/v5/pgtype"
)

// jsonValue returns a value produced by decodeValue in the form it takes in
// JSON output. int8 (int64) and numeric values become strings, because
// JavaScript parses JSON numbers as float64 and silently loses precision
// beyond 2^53. Float NaN and ±Infinity, which JSON numbers cannot represent,
// become their Postgres spellings, as do infinite dates and timestamps.
// Arrays are converted element by element into a new slice; v is never
// modified. All other values are returned unchanged.
func jsonValue(v any) any {
	switch val := v.(type) {
	case int64:
		return strconv.FormatInt(val, 10)
	case pgtype.Numeric:
		// Value returns the exact text, such as "5.25" or "NaN". It cannot
		// fail for a value produced by the decoder.
		s, _ := val.Value()
		return s
	case pgtype.InfinityModifier:
		return val.String()
	case []any:
		arr := make([]any, len(val))
		for i, e := range val {
			arr[i] = jsonValue(e)
		}
		return arr
	case float64:
		if s, ok := specialFloat(val); ok {
			return s
		}
		return val
	case float32:
		if s, ok := specialFloat(float64(val)); ok {
			return s
		}
		// The original float32: converting it to float64 would expose
		// rounding noise (1.1 would encode as 1.100000023841858).
		return val
	}
	return v
}

// specialFloat returns the Postgres spelling of NaN and ±Infinity, which JSON numbers cannot represent.
func specialFloat(f float64) (string, bool) {
	switch {
	case math.IsNaN(f):
		return "NaN", true
	case math.IsInf(f, 1):
		return "Infinity", true
	case math.IsInf(f, -1):
		return "-Infinity", true
	}
	return "", false
}
