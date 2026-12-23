package channel

import (
	"errors"
	"fmt"
	"math"
	"net/url"
	"strconv"
	"strings"
)

// Claims are verified facts about a client, such as a decoded JWT's
// claims. Values are as encoding/json decodes them: strings, float64
// numbers, and []any lists.
type Claims map[string]any

// ErrNotAllowed reports a request for a channel the client's claims do not
// allow.
var ErrNotAllowed = errors.New("not allowed")

// Request is what one client receives: for each of its channels, by name,
// the values it is allowed in each filter column.
type Request map[string]Allowed

// Allowed holds, for each filter column, the canonical form (see
// Filter.key) of each value a row may have in it. It is empty for a channel
// without a filter.
type Allowed map[string]map[string]bool

// Request returns what a client with the given claims receives for its
// query parameters. The channels parameter lists channel names, separated
// by commas or repeated; without it, the client receives every channel it
// can without parameters, leaving out those whose filters its claims do
// not satisfy. Other parameters give the values of filters that take them.
//
// An unknown channel, or a missing or malformed parameter, is an error; a
// channel the claims do not allow is an error wrapping ErrNotAllowed. Error
// messages name only what the client sent and the claims' names, so they
// can be shown to the client.
func (s *Set) Request(claims Claims, query url.Values) (Request, error) {
	req := make(Request)
	names := splitList(query[channelsParam])
	if len(names) == 0 {
		for _, c := range s.Channels() {
			if a, err := c.allowed(claims, nil); err == nil {
				req[c.Name] = a
			}
		}
		return req, nil
	}
	for _, name := range names {
		c, ok := s.byName[name]
		if !ok {
			return nil, fmt.Errorf("unknown channel %q", name)
		}
		a, err := c.allowed(claims, query)
		if err != nil {
			return nil, fmt.Errorf("channel %q: %w", name, err)
		}
		req[name] = a
	}
	return req, nil
}

// allowed returns the values a client with claims and query parameters
// query is allowed in each of c's filter columns.
func (c *Channel) allowed(claims Claims, query url.Values) (Allowed, error) {
	a := make(Allowed, len(c.Filters))
	for _, f := range c.Filters {
		if f.Claim != "" {
			keys := f.claimKeys(claims, f.Claim)
			if len(keys) == 0 {
				return nil, fmt.Errorf("%w: no usable %q claim", ErrNotAllowed, f.Claim)
			}
			a[f.Column] = keys
			continue
		}

		values := splitList(query[f.Param])
		if len(values) == 0 {
			return nil, fmt.Errorf("missing the %q parameter", f.Param)
		}
		permitted := f.claimKeys(claims, f.AllowedClaim)
		keys := make(map[string]bool, len(values))
		for _, v := range values {
			k, ok := f.key(v)
			if !ok {
				return nil, fmt.Errorf("invalid %s %q", f.Param, v)
			}
			if !permitted[k] {
				return nil, fmt.Errorf("%w: %s %q", ErrNotAllowed, f.Param, v)
			}
			keys[k] = true
		}
		a[f.Column] = keys
	}
	return a, nil
}

// claimKeys returns the canonical forms of the values in the named claim:
// its value, or each value in its list. Values that cannot be in f's column
// are left out.
func (f *Filter) claimKeys(claims Claims, name string) map[string]bool {
	keys := make(map[string]bool)
	add := func(v any) {
		if k, ok := f.key(v); ok {
			keys[k] = true
		}
	}
	switch v := claims[name].(type) {
	case nil:
	case []any:
		for _, e := range v {
			add(e)
		}
	default:
		add(v)
	}
	return keys
}

// splitList returns the comma-separated items in values, trimmed of spaces,
// without empty ones.
func splitList(values []string) []string {
	var items []string
	for _, v := range values {
		for item := range strings.SplitSeq(v, ",") {
			if item = strings.TrimSpace(item); item != "" {
				items = append(items, item)
			}
		}
	}
	return items
}

// valueKind is how a filter column's values compare.
type valueKind int

const (
	kindNone valueKind = iota // unknown column type: nothing matches
	kindInt                   // integers, whatever their Go type or text form
	kindText                  // strings, exactly
	kindUUID                  // strings, ignoring case
)

// key returns v in the canonical form in which values of f's column
// compare, or false if v cannot equal any of them: NULL, or a value of
// another type. Values come from rows, where integers are Go integers or,
// for int8, decimal strings; from claims, where numbers are float64; and
// from query parameters, as strings. The integer 7 has the key "7" from
// all of them.
func (f *Filter) key(v any) (string, bool) {
	switch f.kind {
	case kindInt:
		return intKey(v)
	case kindText:
		s, ok := v.(string)
		return s, ok
	case kindUUID:
		s, ok := v.(string)
		return strings.ToLower(s), ok
	}
	return "", false
}

func intKey(v any) (string, bool) {
	var n int64
	switch v := v.(type) {
	case int16:
		n = int64(v)
	case int32:
		n = int64(v)
	case int64:
		n = v
	case int:
		n = int64(v)
	case float64:
		// Only whole numbers that float64 holds exactly.
		if v != math.Trunc(v) || math.Abs(v) > 1<<53 {
			return "", false
		}
		n = int64(v)
	case string:
		var err error
		if n, err = strconv.ParseInt(v, 10, 64); err != nil {
			return "", false
		}
	default:
		return "", false
	}
	return strconv.FormatInt(n, 10), true
}
