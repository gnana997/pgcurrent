package replication

import (
	"fmt"

	"github.com/jackc/pglogrepl"
)

// relationCache holds the table definitions (Relation messages) received on
// a single replication connection, keyed by relation OID.
//
// The server sends a Relation message before the first change to a table in
// a replication session and again whenever the table's definition changes.
// The cache must therefore live exactly as long as the connection: a new
// connection starts with an empty cache.
//
// Messages returned by pglogrepl.Parse own their memory, so storing them is
// safe. The raw WAL data they are parsed from points into a pgx read buffer
// that is reused by the next receive and must never be retained.
type relationCache map[uint32]*pglogrepl.RelationMessage

// newRelationCache returns an empty cache.
func newRelationCache() relationCache {
	return make(relationCache)
}

// put stores rel, replacing any previous definition with the same ID.
func (c relationCache) put(rel *pglogrepl.RelationMessage) {
	c[rel.RelationID] = rel
}

// relation returns the definition for id. It fails if no Relation message
// for id has been received on this connection, which indicates a protocol
// error.
func (c relationCache) relation(id uint32) (*pglogrepl.RelationMessage, error) {
	rel, ok := c[id]
	if !ok {
		return nil, fmt.Errorf("unknown relation %d: no Relation message received", id)
	}
	return rel, nil
}

// tableName returns the schema-qualified name of rel, e.g. "public.orders".
func tableName(rel *pglogrepl.RelationMessage) string {
	return rel.Namespace + "." + rel.RelationName
}
