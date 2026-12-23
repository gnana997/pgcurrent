package channel

import (
	"context"
	"errors"
	"fmt"
	"slices"

	"github.com/jackc/pgx/v5"
)

// Check verifies the channels against the database: each channel's table
// must be in the publication, and each of its columns must be published.
// A channel that passes can receive every change its table publishes.
// Every problem found is reported, not only the first.
func Check(ctx context.Context, conn *pgx.Conn, publication string, s *Set) error {
	var exists bool
	err := conn.QueryRow(ctx,
		`SELECT EXISTS (SELECT 1 FROM pg_publication WHERE pubname = $1)`, publication).Scan(&exists)
	if err != nil {
		return fmt.Errorf("check publication: %w", err)
	}
	if !exists {
		return fmt.Errorf("publication %q does not exist; create it with CREATE PUBLICATION", publication)
	}

	// attnames lists the published columns: all of the table's columns, or
	// those in the publication's column list.
	rows, err := conn.Query(ctx,
		`SELECT schemaname, tablename, attnames FROM pg_publication_tables WHERE pubname = $1`, publication)
	if err != nil {
		return fmt.Errorf("check publication tables: %w", err)
	}
	published := make(map[string][]string) // columns by schema.table
	var schema, table string
	var columns []string
	_, err = pgx.ForEachRow(rows, []any{&schema, &table, &columns}, func() error {
		published[schema+"."+table] = slices.Clone(columns)
		return nil
	})
	if err != nil {
		return fmt.Errorf("check publication tables: %w", err)
	}

	var errs []error
	for _, c := range s.Channels() {
		cols, ok := published[c.QualifiedTable()]
		if !ok {
			errs = append(errs, fmt.Errorf("channel %q: table %s is not in publication %q", c.Name, c.QualifiedTable(), publication))
			continue
		}
		for _, col := range c.Columns {
			if !slices.Contains(cols, col) {
				errs = append(errs, fmt.Errorf("channel %q: column %q of %s does not exist or is not published", c.Name, col, c.QualifiedTable()))
			}
		}
	}
	return errors.Join(errs...)
}
