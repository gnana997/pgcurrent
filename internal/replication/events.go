package replication

import (
	"fmt"

	"github.com/gnana997/pgcurrent/internal/change"
	"github.com/jackc/pglogrepl"
)

// events converts a pgoutput message into change events. Relation messages
// are stored in the decoder and produce no events; so do messages that do not
// describe row changes.
func (d *decoder) events(msg pglogrepl.Message) ([]change.Event, error) {
	switch m := msg.(type) {
	case *pglogrepl.RelationMessage:
		d.relations.put(m)
		return nil, nil

	case *pglogrepl.InsertMessage:
		rel, err := d.relations.relation(m.RelationID)
		if err != nil {
			return nil, fmt.Errorf("insert: %w", err)
		}
		values, err := d.columnValues(rel, m.Tuple)
		if err != nil {
			return nil, fmt.Errorf("insert: %w", err)
		}
		row, toasted := jsonRow(rel, values)
		return []change.Event{{
			Op:        change.Insert,
			Schema:    rel.Namespace,
			Table:     rel.RelationName,
			New:       row,
			Unchanged: toasted,
		}}, nil

	case *pglogrepl.UpdateMessage:
		rel, err := d.relations.relation(m.RelationID)
		if err != nil {
			return nil, fmt.Errorf("update: %w", err)
		}
		newValues, err := d.columnValues(rel, m.NewTuple)
		if err != nil {
			return nil, fmt.Errorf("update: %w", err)
		}
		// Sent only when key columns changed or with REPLICA IDENTITY FULL.
		oldValues, err := d.oldValues(rel, m.OldTupleType, m.OldTuple)
		if err != nil {
			return nil, fmt.Errorf("update (old row): %w", err)
		}
		newRow, newToasted := jsonRow(rel, newValues)
		oldRow, _ := jsonRow(rel, oldValues)

		return []change.Event{{
			Op:        change.Update,
			Schema:    rel.Namespace,
			Table:     rel.RelationName,
			New:       newRow,
			Old:       oldRow,
			Unchanged: newToasted,
		}}, nil

	case *pglogrepl.DeleteMessage:
		rel, err := d.relations.relation(m.RelationID)
		if err != nil {
			return nil, fmt.Errorf("delete: %w", err)
		}
		oldValues, err := d.oldValues(rel, m.OldTupleType, m.OldTuple)
		if err != nil {
			return nil, fmt.Errorf("delete: %w", err)
		}
		oldRow, _ := jsonRow(rel, oldValues)

		return []change.Event{{
			Op:     change.Delete,
			Schema: rel.Namespace,
			Table:  rel.RelationName,
			Old:    oldRow,
		}}, nil

	case *pglogrepl.TruncateMessage:
		events := make([]change.Event, 0, len(m.RelationIDs))
		for _, id := range m.RelationIDs {
			rel, err := d.relations.relation(id)
			if err != nil {
				return nil, fmt.Errorf("truncate: %w", err)
			}
			events = append(events, change.Event{
				Op:     change.Truncate,
				Schema: rel.Namespace,
				Table:  rel.RelationName,
			})
		}
		return events, nil
	}
	return nil, nil
}

// jsonRow converts decoded column values (from columnValues or oldValues)
// into an Event row, in JSON form. Columns holding the unchanged-TOAST
// marker are left out of the row and returned by name, in column order.
func jsonRow(rel *pglogrepl.RelationMessage, values map[string]any) (map[string]any, []string) {
	if values == nil {
		return nil, nil
	}

	row := make(map[string]any, len(values))
	var toasted []string
	for _, col := range rel.Columns {
		val, ok := values[col.Name]
		if !ok {
			continue
		}
		if _, ok := val.(unchangedToast); ok {
			toasted = append(toasted, col.Name)
			continue
		}
		row[col.Name] = jsonValue(val)
	}
	return row, toasted
}
