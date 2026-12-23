// Package channel defines channels: named views of one table that clients
// subscribe to. The server defines every channel, choosing its table, the
// columns clients may see and, with a filter, which rows each client may
// see; clients only choose channels by name, and filter values within what
// their claims allow.
package channel

import (
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"regexp"
	"slices"
	"strings"

	"go.yaml.in/yaml/v3"
)

// Channel is one table's changes, limited to some of its columns and, with
// filters, to some of its rows.
type Channel struct {
	Name    string
	Schema  string
	Table   string
	Columns []string // in configuration order
	// Filters limit the rows each client receives: a row must have, in
	// every filter column, one of the values the client is allowed. They
	// are sorted by column, and nil for a channel without a filter.
	Filters []Filter
	// PK is the table's primary key columns, which identify rows in
	// events. It is nil until set with Set.WithTables.
	PK []string

	columns map[string]bool // Columns, for lookups
}

// Filter is one filter column of a channel, and where a client's allowed
// values for it come from: a claim, or a query parameter checked against a
// claim.
type Filter struct {
	Column string
	// Claim names the claim holding the value, or list of values, a client
	// is allowed. It is empty if Param is set.
	Claim string
	// Param names the query parameter in which a client chooses values,
	// each of which must be in the list in AllowedClaim.
	Param        string
	AllowedClaim string

	kind valueKind // how the column's values compare; set by Set.WithTables
}

// QualifiedTable returns the channel's table as schema.table.
func (c *Channel) QualifiedTable() string {
	return c.Schema + "." + c.Table
}

// Set is the configured channels. It is not modified after it is created,
// so it is safe for concurrent use. Parse returns a set without what the
// database says about its tables; WithTables returns a copy with it, which
// Route, Request and NewIndex need.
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
	Table   string                  `yaml:"table"`
	Columns []string                `yaml:"columns"`
	Filter  map[string]filterConfig `yaml:"filter"` // by column
}

type filterConfig struct {
	Claim        string `yaml:"claim"`
	Param        string `yaml:"param"`
	AllowedClaim string `yaml:"allowed_claim"`
}

// channelsParam is the query parameter that lists a client's channels, so
// no filter may use it.
const channelsParam = "channels"

// nameRe limits channel and parameter names to characters that need no
// escaping in a URL query or a log line.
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
//	  my_orders:
//	    table: public.orders
//	    columns: [id, status, amount]
//	    filter:
//	      user_id: { claim: sub }
//	  store_orders:
//	    table: public.orders
//	    columns: [id, status]
//	    filter:
//	      store_id: { param: store, allowed_claim: stores }
//
// A table without a schema is in "public". A filter column's values come
// from a claim, or from a query parameter whose values must be in a claim's
// list. Unknown keys are rejected, so a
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
	for _, col := range slices.Sorted(maps.Keys(cc.Filter)) {
		f, err := newFilter(col, cc.Filter[col])
		if err != nil {
			return nil, fmt.Errorf("channel %q: %w", name, err)
		}
		c.Filters = append(c.Filters, f)
	}
	return c, nil
}

func newFilter(col string, fc filterConfig) (Filter, error) {
	if col == "" {
		return Filter{}, errors.New("filter: empty column name")
	}
	f := Filter{Column: col, Claim: fc.Claim, Param: fc.Param, AllowedClaim: fc.AllowedClaim}
	switch {
	case f.Claim != "" && f.Param == "" && f.AllowedClaim == "":
	case f.Claim == "" && f.Param != "" && f.AllowedClaim != "":
		if !nameRe.MatchString(f.Param) || f.Param == channelsParam {
			return Filter{}, fmt.Errorf("filter %q: param must be 1 to 64 letters, digits, '_' or '-', and not %q", col, channelsParam)
		}
	default:
		return Filter{}, fmt.Errorf("filter %q: set either claim, or param and allowed_claim", col)
	}
	return f, nil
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
