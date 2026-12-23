package replication

import (
	"bytes"
	"encoding/json"
	"fmt"
	"time"

	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5/pgtype"
)

// decoder turns the row data of pgoutput change messages into Go values.
//
// It holds per-connection state: the table definitions received on the
// connection and a pgtype.Map, which caches internally and is not safe for
// concurrent use. Create one decoder per replication connection and use it
// only from the goroutine that reads that connection.
type decoder struct {
	relations relationCache
	types     *pgtype.Map
}

// newDecoder returns a decoder with an empty relation cache and its own
// type map. The type map is created here, not passed in, so that it can never
// be shared between connections.
func newDecoder() *decoder {
	return &decoder{
		relations: newRelationCache(),
		types:     pgtype.NewMap(),
	}
}

// decodeValue converts a column value in text format to a Go value based on
// the column's type OID.
//
// Only types for which JSON has a better form than PostgreSQL's text are
// converted:
//
//   - bool, int2, int4 and oid: Go booleans and integers
//   - int8 and numeric: int64 and pgtype.Numeric, written as exact strings
//     by jsonValue
//   - float4 and float8: Go floats
//   - bytea: []byte, which encoding/json writes as base64
//   - json and jsonb: json.RawMessage, unparsed, so numbers and key order
//     reach clients exactly as PostgreSQL sent them
//   - timestamptz: time.Time in UTC (pgtype returns local time)
//   - timestamp: ISO 8601 without offset, e.g. "2026-12-23T10:00:00.5"
//   - interval: an ISO 8601 duration, e.g. "P1Y2M3DT4H5M6.5S"
//   - arrays: []any, nested for multi-dimensional arrays, with each element
//     decoded as a single value of the element type (see decodeArray)
//
// Timestamps outside the years 1 to 9999, which RFC 3339 cannot represent,
// and infinite intervals keep PostgreSQL's text form, e.g.
// "0044-03-15 10:00:00 BC" and "infinity".
//
// Every other type is returned as PostgreSQL's text form, which is exact and
// stable: text, uuid, date ("2026-12-23"), time, inet ("10.0.0.1"), ranges
// ("[1,5)"), enums, and types whose OIDs are assigned at runtime. For arrays
// of the latter, that is the whole array, e.g. "{a,b}".
func (d *decoder) decodeValue(oid uint32, data []byte) (any, error) {
	switch oid {
	case pgtype.JSONOID, pgtype.JSONBOID:
		// The text is already valid JSON. Decoding it would turn numbers into
		// float64 (losing precision) and reorder keys. data is copied because
		// the result outlives the caller's buffer.
		return json.RawMessage(bytes.Clone(data)), nil
	case pgtype.BoolOID, pgtype.Int2OID, pgtype.Int4OID, pgtype.Int8OID, pgtype.OIDOID,
		pgtype.NumericOID, pgtype.Float4OID, pgtype.Float8OID, pgtype.ByteaOID,
		pgtype.TimestampOID, pgtype.TimestamptzOID, pgtype.IntervalOID:
		return d.convert(oid, data)
	}

	// typ.Codec is an interface; for array types the value inside it is a
	// *pgtype.ArrayCodec, which knows the element type.
	if typ, ok := d.types.TypeForOID(oid); ok {
		if ac, isArray := typ.Codec.(*pgtype.ArrayCodec); isArray {
			values, err := d.decodeArray(oid, ac.ElementType.OID, data)
			if err != nil {
				return nil, fmt.Errorf("decode %s: %w", typ.Name, err)
			}
			return values, nil
		}
	}
	return string(data), nil
}

// convert decodes a value of one of the types decodeValue converts, using
// pgtype, and formats the results that would not encode well as they are.
func (d *decoder) convert(oid uint32, data []byte) (any, error) {
	// Infinite intervals (PostgreSQL 17+) are not understood by pgtype.
	if oid == pgtype.IntervalOID {
		if s := string(data); s == "infinity" || s == "-infinity" {
			return s, nil
		}
	}

	typ, ok := d.types.TypeForOID(oid)
	if !ok {
		return nil, fmt.Errorf("decode OID %d: type not registered", oid) // built-in types always are
	}
	val, err := typ.Codec.DecodeValue(d.types, oid, pgtype.TextFormatCode, data)
	if err != nil {
		return nil, fmt.Errorf("decode %s: %w", typ.Name, err)
	}

	switch v := val.(type) {
	case time.Time:
		if oid == pgtype.TimestampOID {
			return formatTimestamp(v, data), nil
		}
		return normalizeTimestamptz(v, data), nil
	case pgtype.Interval:
		return formatInterval(v), nil
	}
	return val, nil
}

// unchangedToast marks a column whose value was not sent because it is a
// TOASTed (large, out-of-line) value that the change did not modify.
type unchangedToast struct{}

func (unchangedToast) String() string { return "<unchanged>" }

// unchanged is the value columnValues reports for unchanged TOAST columns.
var unchanged = unchangedToast{}

// columnValues maps each column of rel to its value in tuple:
//
//   - nil for SQL NULL
//   - unchanged for an unchanged TOAST value
//   - the decoded Go value otherwise (see decodeValue)
//
// A nil tuple (e.g. an UPDATE without an old row) yields a nil map.
func (d *decoder) columnValues(rel *pglogrepl.RelationMessage, tuple *pglogrepl.TupleData) (map[string]any, error) {
	if tuple == nil {
		return nil, nil
	}
	if len(tuple.Columns) != len(rel.Columns) {
		return nil, fmt.Errorf("%s: tuple has %d columns, relation has %d",
			tableName(rel), len(tuple.Columns), len(rel.Columns))
	}

	values := make(map[string]any, len(rel.Columns))
	for i, col := range rel.Columns {
		data := tuple.Columns[i]
		switch data.DataType {
		case pglogrepl.TupleDataTypeNull:
			values[col.Name] = nil
		case pglogrepl.TupleDataTypeToast:
			values[col.Name] = unchanged
		case pglogrepl.TupleDataTypeText:
			val, err := d.decodeValue(col.DataType, data.Data)
			if err != nil {
				return nil, fmt.Errorf("%s.%s: %w", tableName(rel), col.Name, err)
			}
			values[col.Name] = val
		default:
			// Binary format is only sent when requested with the "binary"
			// plugin option, which pgcurrent does not use.
			return nil, fmt.Errorf("%s.%s: unsupported tuple data type %q",
				tableName(rel), col.Name, data.DataType)
		}
	}
	return values, nil
}

// keyTupleType is the old-row tuple type ('K') sent for UPDATE and DELETE
// when the table's replica identity is DEFAULT or USING INDEX.
const keyTupleType = pglogrepl.UpdateMessageTupleTypeKey // == DeleteMessageTupleTypeKey

// columnFlagKey marks a Relation column as part of the replica identity key.
const columnFlagKey = 1

// oldValues decodes the old-row tuple of an UPDATE or DELETE.
//
// For a key tuple ('K'), only replica identity columns carry data; the other
// columns are sent as NULL placeholders rather than real NULLs, so they are
// omitted. For a full old row ('O', REPLICA IDENTITY FULL) every column is
// returned.
func (d *decoder) oldValues(rel *pglogrepl.RelationMessage, tupleType uint8, tuple *pglogrepl.TupleData) (map[string]any, error) {
	values, err := d.columnValues(rel, tuple)
	if err != nil || values == nil || tupleType != keyTupleType {
		return values, err
	}
	for _, col := range rel.Columns {
		if col.Flags&columnFlagKey == 0 {
			delete(values, col.Name)
		}
	}
	return values, nil
}
