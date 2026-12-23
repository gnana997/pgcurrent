package channel

import (
	"reflect"
	"testing"
)

func TestQuery(t *testing.T) {
	t.Parallel()

	s := mustWithTables(t, mustParse(t, `
channels:
  all:
    table: sales.orders
    columns: [id, item]
  mine:
    table: sales.orders
    columns: [id, item, user_id]
    filter:
      user_id: { claim: sub }
  team:
    table: sales.orders
    columns: [id, store, team]
    filter:
      team: { claim: team }
      store: { param: store, allowed_claim: stores }
  odd:
    table: Odd Table
    columns: ['Weird "Name"', k]
    filter:
      k: { claim: k }
`), map[string]Table{
		"sales.orders":     full(table([]string{"id"}, "id:int8", "item:text", "user_id:varchar", "store:int4", "team:uuid")),
		"public.Odd Table": table([]string{"k", `Weird "Name"`}, `Weird "Name":text`, "k:text"),
	})

	for _, tc := range []struct {
		channel string
		allowed Allowed
		sql     string
		args    []any
	}{
		{
			"all", nil,
			`SELECT "id", "item" FROM "sales"."orders" ORDER BY "id"`,
			nil,
		},
		{
			"mine", Allowed{"user_id": {"bob": true, "alice": true}},
			`SELECT "id", "item", "user_id" FROM "sales"."orders" WHERE "user_id" = ANY($1::text[]) ORDER BY "id"`,
			[]any{[]string{"alice", "bob"}},
		},
		{
			"team", Allowed{"store": {"14": true, "12": true}, "team": {"0b7c2d36-1a2b-4c3d-8e9f-0a1b2c3d4e5f": true}},
			`SELECT "id", "store", "team" FROM "sales"."orders" WHERE "store" = ANY($1::text[]::int8[]) AND "team" = ANY($2::text[]::uuid[]) ORDER BY "id"`,
			[]any{[]string{"12", "14"}, []string{"0b7c2d36-1a2b-4c3d-8e9f-0a1b2c3d4e5f"}},
		},
		{
			"odd", Allowed{"k": {"x": true}},
			`SELECT "Weird ""Name""", "k" FROM "public"."Odd Table" WHERE "k" = ANY($1::text[]) ORDER BY "k", "Weird ""Name"""`,
			[]any{[]string{"x"}},
		},
	} {
		c, _ := s.Lookup(tc.channel)
		sql, args := c.Query(tc.allowed)
		if sql != tc.sql {
			t.Errorf("%s: SQL\n%s\nwant\n%s", tc.channel, sql, tc.sql)
		}
		if !reflect.DeepEqual(args, tc.args) {
			t.Errorf("%s: args %#v, want %#v", tc.channel, args, tc.args)
		}
	}
}
