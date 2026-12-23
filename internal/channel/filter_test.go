package channel

import (
	"errors"
	"maps"
	"net/url"
	"slices"
	"strings"
	"testing"
)

func TestKey(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		kind valueKind
		in   any
		want string
		ok   bool
	}{
		// Integers from rows (Go integers; int8 as a decimal string), claims
		// (float64) and query parameters (strings) all compare equal.
		{kindInt, int16(7), "7", true},
		{kindInt, int32(-7), "-7", true},
		{kindInt, int64(7), "7", true},
		{kindInt, 7, "7", true},
		{kindInt, float64(7), "7", true},
		{kindInt, "7", "7", true},
		{kindInt, "007", "7", true},
		{kindInt, "9223372036854775807", "9223372036854775807", true},
		{kindInt, 7.5, "", false},
		{kindInt, float64(1 << 54), "", false}, // not exact in a float64 claim
		{kindInt, "7.0", "", false},
		{kindInt, "x", "", false},
		{kindInt, " 7", "", false},
		{kindInt, true, "", false},
		{kindInt, nil, "", false}, // NULL never matches

		{kindText, "Alice", "Alice", true},
		{kindText, "", "", true}, // the empty string is a value
		{kindText, 7, "", false},
		{kindText, nil, "", false},

		{kindUUID, "0E984725-C51C-4BF4-9960-E1C80E27ABA0", "0e984725-c51c-4bf4-9960-e1c80e27aba0", true},
		{kindUUID, 7, "", false},

		{kindNone, "x", "", false},
	} {
		f := Filter{kind: tc.kind}
		got, ok := f.key(tc.in)
		if ok != tc.ok || (ok && got != tc.want) {
			t.Errorf("kind %d: key(%#v) = %q, %v; want %q, %v", tc.kind, tc.in, got, ok, tc.want, tc.ok)
		}
	}
}

const requestConfig = `
channels:
  orders:
    table: orders
    columns: [id]
  my_orders:
    table: orders
    columns: [id]
    filter:
      user_id: { claim: sub }
  store_orders:
    table: orders
    columns: [id]
    filter:
      store_id: { param: store, allowed_claim: stores }
`

func requestSet(t *testing.T) *Set {
	t.Helper()
	return mustWithTables(t, mustParse(t, requestConfig), map[string]Table{
		"public.orders": full(table([]string{"id"}, "id:int8", "user_id:text", "store_id:int4")),
	})
}

func keys(ks ...string) map[string]bool {
	m := make(map[string]bool)
	for _, k := range ks {
		m[k] = true
	}
	return m
}

func TestRequest(t *testing.T) {
	t.Parallel()

	alice := Claims{"sub": "alice", "stores": []any{float64(1), float64(2), "3", "x", nil}}
	for _, tc := range []struct {
		name   string
		claims Claims
		query  string
		want   Request
	}{
		{
			name:  "default without claims: unfiltered channels only",
			query: "",
			want:  Request{"orders": {}},
		},
		{
			name:   "default with claims: channels needing no parameter",
			claims: alice,
			query:  "",
			want:   Request{"orders": {}, "my_orders": {"user_id": keys("alice")}},
		},
		{
			name:   "claim filter",
			claims: alice,
			query:  "channels=my_orders",
			want:   Request{"my_orders": {"user_id": keys("alice")}},
		},
		{
			name:   "param filter, values split and canonical",
			claims: alice,
			query:  "channels=store_orders,orders&store=02, 3&store=2",
			want:   Request{"orders": {}, "store_orders": {"store_id": keys("2", "3")}},
		},
		{
			name:   "claim list",
			claims: Claims{"sub": []any{"a", "b"}},
			query:  "channels=my_orders",
			want:   Request{"my_orders": {"user_id": keys("a", "b")}},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			query, _ := url.ParseQuery(tc.query)
			got, err := requestSet(t).Request(tc.claims, query)
			if err != nil {
				t.Fatalf("Request: %v", err)
			}
			if !maps.EqualFunc(got, tc.want, func(a, b Allowed) bool {
				return maps.EqualFunc(a, b, maps.Equal[map[string]bool])
			}) {
				t.Errorf("Request = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestRequestErrors(t *testing.T) {
	t.Parallel()

	alice := Claims{"sub": "alice", "stores": []any{float64(1)}}
	for _, tc := range []struct {
		name       string
		claims     Claims
		query      string
		want       string
		notAllowed bool // the error wraps ErrNotAllowed
	}{
		{"unknown channel", alice, "channels=orders,nope", `unknown channel "nope"`, false},
		{"no claim", nil, "channels=my_orders", `channel "my_orders": not allowed: no usable "sub" claim`, true},
		{"claim of another type", Claims{"sub": float64(7)}, "channels=my_orders", `no usable "sub" claim`, true},
		{"missing parameter", alice, "channels=store_orders", `channel "store_orders": missing the "store" parameter`, false},
		{"invalid parameter", alice, "channels=store_orders&store=x", `invalid store "x"`, false},
		{"value not allowed", alice, "channels=store_orders&store=1,2", `not allowed: store "2"`, true},
		{"no allowed claim", Claims{"sub": "alice"}, "channels=store_orders&store=1", `not allowed: store "1"`, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			query, _ := url.ParseQuery(tc.query)
			_, err := requestSet(t).Request(tc.claims, query)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("Request error = %v, want it to contain %q", err, tc.want)
			}
			if errors.Is(err, ErrNotAllowed) != tc.notAllowed {
				t.Errorf("errors.Is(%v, ErrNotAllowed) = %v, want %v", err, !tc.notAllowed, tc.notAllowed)
			}
		})
	}
}

func TestSplitList(t *testing.T) {
	t.Parallel()

	got := splitList([]string{" a, b,,", "", "c "})
	if want := []string{"a", "b", "c"}; !slices.Equal(got, want) {
		t.Errorf("splitList = %q, want %q", got, want)
	}
}
