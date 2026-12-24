# Data types

Column values are converted to JSON so that no information is lost, even in
JavaScript, where numbers are exact only up to 2^53:

| PostgreSQL type | JSON | Example |
|-----------------|------|---------|
| `boolean` | boolean | `true` |
| `smallint`, `integer`, `oid` | number | `42` |
| `bigint` | string | `"9007199254740993"` |
| `numeric` | string, exact | `"1.10"`, `"NaN"` |
| `real`, `double precision` | number; `NaN` and infinities as strings | `0.1`, `"NaN"`, `"Infinity"`, `"-Infinity"` |
| `text`, `varchar`, `char(n)`, `name` | string | `"Pen"` |
| `uuid` | string | `"a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11"` |
| `bytea` | string, base64 | `"AQI="` |
| `json`, `jsonb` | JSON, exactly as stored | `{"ref":9007199254740993}` |
| `timestamptz` | string, RFC 3339 in UTC | `"2026-12-23T04:30:00Z"` |
| `timestamp` | string, ISO 8601 without offset | `"2026-12-23T10:00:00.5"` |
| `date` | string | `"2026-12-23"` |
| `time`, `timetz` | string | `"10:00:00.5"`, `"10:00:00+05:30"` |
| `interval` | string, ISO 8601 duration | `"P1Y2M3DT4H5M6.5S"` |
| arrays | array, nested for multi-dimensional arrays | `[[1,2],[3,4]]` |
| all other types | string, PostgreSQL's text form | `"shipped"`, `"10.0.0.1"`, `"[1,5)"` |

- **`bigint` and `numeric` are strings** because a JSON number would lose
  precision in JavaScript (`9007199254740993` parses as `9007199254740992`).
  Use `BigInt` or a decimal library to do arithmetic on them.
- **`json` and `jsonb` are passed through unparsed**, so large numbers inside
  documents stay exact too. `jsonb` keys are in PostgreSQL's storage order.
- **Infinite values** of timestamps, dates and intervals are `"infinity"` and
  `"-infinity"`. Dates and timestamps outside the years 1 to 9999, including
  BC dates, keep PostgreSQL's text form, e.g. `"0044-03-15 BC"`.
- **Other types** (enums, domains, network addresses, ranges, geometric
  types, `xml` and so on) are written exactly as PostgreSQL prints them.
  Timestamps inside that text, such as `tstzrange` bounds, are in UTC;
  `money` follows the server's `lc_monetary` setting.
- **Array elements** are converted like single values. Custom lower bounds
  (`'[0:1]={7,8}'`) are dropped, since JSON arrays start at 0.
- `NULL` is `null`, in arrays too.

## Known limitations

- Arrays of enums, domains and extension types are written as one string in
  PostgreSQL's array syntax, e.g. `"{a,b}"`, because their element type is
  not known to pgcurrent.
