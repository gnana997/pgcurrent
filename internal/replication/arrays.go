package replication

import (
	"fmt"

	"github.com/jackc/pgx/v5/pgtype"
)

// decodeArray decodes an array by splitting it into the text of its elements
// and decoding each one as a single value of the element type, so array
// elements get the same output formats as single values. NULL elements are
// nil. Multi-dimensional arrays become nested slices; custom lower bounds,
// as in '[0:1]={7,8}', are dropped because JSON arrays always start at 0.
func (d *decoder) decodeArray(oid, elemOID uint32, data []byte) ([]any, error) {
	// pgtype parses the array syntax: quoting, escapes and dimensions. A
	// *string element is nil for NULL, which keeps NULL distinct from the
	// text "NULL".
	var arr pgtype.Array[*string]
	if err := d.types.Scan(oid, pgtype.TextFormatCode, data, &arr); err != nil {
		return nil, err
	}

	values := make([]any, len(arr.Elements))
	for i, text := range arr.Elements {
		if text == nil {
			continue // NULL element; values[i] is already nil
		}
		val, err := d.decodeValue(elemOID, []byte(*text))
		if err != nil {
			return nil, fmt.Errorf("element %d: %w", i+1, err)
		}
		values[i] = val
	}
	return nest(values, arr.Dims), nil
}

// nest shapes the values of a multi-dimensional array, which PostgreSQL lists
// row by row, into nested slices: [1 2 3 4] with dimensions [2][2] becomes
// [[1 2] [3 4]]. A one-dimensional array is returned as is.
func nest(values []any, dims []pgtype.ArrayDimension) []any {
	if len(dims) <= 1 || dims[0].Length == 0 {
		return values
	}

	n := int(dims[0].Length)
	size := len(values) / n // values in each sub-array
	out := make([]any, n)
	for i := range n {
		lo, hi := i*size, (i+1)*size
		// The three-index slice caps the sub-slice at hi, so an append to it
		// could never overwrite the next sub-array's values.
		out[i] = nest(values[lo:hi:hi], dims[1:])
	}
	return out
}
