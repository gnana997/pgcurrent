// Package channel defines channels: named views of one table that clients
// subscribe to. The server defines every channel, choosing its table and
// the columns clients may see; clients only choose channels by name.
package channel

import (
	"errors"
	"fmt"
	"io"
	"os"
	"reflect"
	"regexp"
	"slices"
	"strings"
	"time"

	"go.yaml.in/yaml/v3"

	"github.com/gnana997/pgcurrent/internal/change"
)

// Channel is one table's changes, limited to some of its columns.
type Channel struct {
	Name    string
	Schema  string
	Table   string
	Columns []string // in configuration order
	// PK is the table's primary key columns, which identify rows in
	// events. It is nil until set with Set.WithKeys.
	PK []string

	columns map[string]bool // Columns, for lookups
}

// QualifiedTable returns the channel's table as schema.table.
func (c *Channel) QualifiedTable() string {
	return c.Schema + "." + c.Table
}

// Set is the configured channels. It is not modified after it is created,
// so it is safe for concurrent use. Parse returns a set without primary
// keys; WithKeys returns a copy with them, which Route needs.
type Set struct {
	byName  map[string]*Channel
	byTable map[string][]*Channel // by QualifiedTable, each list sorted by name
	names   []string              // sorted
}

// config is the layout of the configuration file.
type config struct {
	Channels map[string]channelConfig `yaml:"channels"`
}

type channelConfig struct {
	Table   string   `yaml:"table"`
	Columns []string `yaml:"columns"`
}

// nameRe limits channel names to characters that need no escaping in a URL
// query or a log line.
var nameRe = regexp.MustCompile(`^[A-Za-z0-9_-]{1,64}$`)

// Load reads the channels from the YAML file at path.
func Load(path string) (*Set, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("read config: %w", err)
	}
	defer func() { _ = f.Close() }()
	s, err := Parse(f)
	if err != nil {
		return nil, fmt.Errorf("config %s: %w", path, err)
	}
	return s, nil
}

// Parse reads channels from YAML of the form:
//
//	channels:
//	  orders:
//	    table: public.orders
//	    columns: [id, status, amount]
//
// A table without a schema is in "public". Unknown keys are rejected, so a
// misspelled setting is reported rather than ignored. Every problem found
// is reported, not only the first.
func Parse(r io.Reader) (*Set, error) {
	dec := yaml.NewDecoder(r)
	dec.KnownFields(true)
	var cfg config
	if err := dec.Decode(&cfg); err != nil && !errors.Is(err, io.EOF) {
		return nil, err
	}
	if len(cfg.Channels) == 0 {
		return nil, errors.New("no channels defined")
	}

	s := &Set{
		byName:  make(map[string]*Channel, len(cfg.Channels)),
		byTable: make(map[string][]*Channel),
	}
	var errs []error
	for name, cc := range cfg.Channels {
		c, err := newChannel(name, cc)
		if err != nil {
			errs = append(errs, err)
			continue
		}
		s.byName[name] = c
		s.names = append(s.names, name)
		s.byTable[c.QualifiedTable()] = append(s.byTable[c.QualifiedTable()], c)
	}
	if len(errs) > 0 {
		// Map iteration order is random: sort for stable messages.
		slices.SortFunc(errs, func(a, b error) int { return strings.Compare(a.Error(), b.Error()) })
		return nil, errors.Join(errs...)
	}
	slices.Sort(s.names)
	for _, cs := range s.byTable {
		slices.SortFunc(cs, func(a, b *Channel) int { return strings.Compare(a.Name, b.Name) })
	}
	return s, nil
}

func newChannel(name string, cc channelConfig) (*Channel, error) {
	if !nameRe.MatchString(name) {
		return nil, fmt.Errorf("channel %q: name must be 1 to 64 letters, digits, '_' or '-'", name)
	}
	schema, table, found := strings.Cut(cc.Table, ".")
	if !found {
		schema, table = "public", cc.Table
	}
	if schema == "" || table == "" || strings.Contains(table, ".") {
		return nil, fmt.Errorf("channel %q: table must be \"table\" or \"schema.table\", got %q", name, cc.Table)
	}
	if len(cc.Columns) == 0 {
		return nil, fmt.Errorf("channel %q: columns: list the columns clients may receive", name)
	}
	c := &Channel{
		Name:    name,
		Schema:  schema,
		Table:   table,
		Columns: cc.Columns,
		columns: make(map[string]bool, len(cc.Columns)),
	}
	for _, col := range cc.Columns {
		if col == "" {
			return nil, fmt.Errorf("channel %q: columns: empty column name", name)
		}
		if c.columns[col] {
			return nil, fmt.Errorf("channel %q: columns: %q listed twice", name, col)
		}
		c.columns[col] = true
	}
	return c, nil
}

// Lookup returns the channel with the given name.
func (s *Set) Lookup(name string) (*Channel, bool) {
	c, ok := s.byName[name]
	return c, ok
}

// Names returns the channel names, sorted.
func (s *Set) Names() []string {
	return slices.Clone(s.names)
}

// Channels returns the channels, sorted by name.
func (s *Set) Channels() []*Channel {
	cs := make([]*Channel, len(s.names))
	for i, name := range s.names {
		cs[i] = s.byName[name]
	}
	return cs
}

// WithKeys returns a copy of s in which each channel has its table's primary
// key, given in keys by schema.table. Each channel's table must have a key,
// and the channel's columns must include it, since events identify rows by
// it. Every problem found is reported, not only the first.
func (s *Set) WithKeys(keys map[string][]string) (*Set, error) {
	out := &Set{
		byName:  make(map[string]*Channel, len(s.byName)),
		byTable: make(map[string][]*Channel, len(s.byTable)),
		names:   s.names,
	}
	var errs []error
	for _, name := range s.names {
		c := *s.byName[name] // a copy: s is left unchanged
		c.PK = keys[c.QualifiedTable()]
		if len(c.PK) == 0 {
			errs = append(errs, fmt.Errorf("channel %q: table %s has no primary key; events identify rows by it", name, c.QualifiedTable()))
		}
		for _, col := range c.PK {
			if !c.columns[col] {
				errs = append(errs, fmt.Errorf("channel %q: columns must include the primary key column %q", name, col))
			}
		}
		out.byName[name] = &c
		out.byTable[c.QualifiedTable()] = append(out.byTable[c.QualifiedTable()], &c)
	}
	if len(errs) > 0 {
		return nil, errors.Join(errs...)
	}
	return out, nil
}

// Batch is a committed transaction's changes, matched to channels.
type Batch struct {
	LSN        string // commit position, e.g. "0/1A2B3C8"
	CommitTime time.Time
	Changes    []Change // in commit order
}

// Change is one change as a channel delivers it to clients.
type Change struct {
	Channel string
	// Index is the change's position among all of the transaction's
	// changes, counted before matching. It identifies the change the same
	// way for every channel and client.
	Index int
	Op    change.Op
	// PK is the row's primary key: the new row's for an insert or update,
	// the removed row's for a delete. It is nil for a truncate.
	PK map[string]any
	// OldPK is the row's previous primary key, set only for an update that
	// changed it.
	OldPK map[string]any
	// Row is the inserted or updated row, with only the channel's columns.
	// It is nil for a delete or truncate.
	Row map[string]any
	// Unchanged lists the channel's columns that an update left unchanged
	// and PostgreSQL did not send (large, TOASTed values). They are
	// missing from Row.
	Unchanged []string
}

// Route matches each of tx's changes to the channels on its table, and
// returns them as those channels deliver them. A change on a table with
// several channels appears once for each, in channel name order. Route
// returns nil if no change matches any channel.
func (s *Set) Route(tx *change.Transaction) *Batch {
	var changes []Change
	for i, ev := range tx.Events {
		for _, c := range s.byTable[ev.Schema+"."+ev.Table] {
			changes = append(changes, c.change(i, ev))
		}
	}
	if len(changes) == 0 {
		return nil
	}
	return &Batch{LSN: tx.LSN, CommitTime: tx.CommitTime, Changes: changes}
}

// change returns ev, the transaction's change at index i, as the channel
// delivers it. The maps are new, so channels on the same table never share
// them.
func (c *Channel) change(i int, ev change.Event) Change {
	ch := Change{Channel: c.Name, Index: i, Op: ev.Op}
	switch ev.Op {
	case change.Insert:
		ch.PK = c.key(ev.New)
		ch.Row = c.project(ev.New)
	case change.Update:
		ch.PK = c.key(ev.New)
		ch.Row = c.project(ev.New)
		// The old row is sent only when the key changed, or with REPLICA
		// IDENTITY FULL on every update; compare to tell which.
		if old := c.key(ev.Old); old != nil && !reflect.DeepEqual(old, ch.PK) {
			ch.OldPK = old
		}
		for _, col := range ev.Unchanged {
			if c.columns[col] {
				ch.Unchanged = append(ch.Unchanged, col)
			}
		}
	case change.Delete:
		// The old row holds at least the key: the replica identity is the
		// primary key, or the whole row (Check makes sure of this).
		ch.PK = c.key(ev.Old)
	}
	return ch
}

// project returns a new map with only row's values in the channel's
// columns.
func (c *Channel) project(row map[string]any) map[string]any {
	if row == nil {
		return nil
	}
	out := make(map[string]any, len(c.Columns))
	for _, col := range c.Columns {
		if v, ok := row[col]; ok {
			out[col] = v
		}
	}
	return out
}

// key returns a new map with row's primary key values, or nil if row is nil
// or lacks any key column.
func (c *Channel) key(row map[string]any) map[string]any {
	if row == nil || len(c.PK) == 0 {
		return nil
	}
	out := make(map[string]any, len(c.PK))
	for _, col := range c.PK {
		v, ok := row[col]
		if !ok {
			return nil
		}
		out[col] = v
	}
	return out
}
