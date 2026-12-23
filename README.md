# pgcurrent

Stream PostgreSQL changes to browsers and services in real time over
Server-Sent Events, built on PostgreSQL logical replication.

> **Status:** early development. Not ready for production use; APIs and
> configuration will change.

## Requirements

- Go 1.26+
- PostgreSQL 15+ with `wal_level = logical` (tested with 15, 16, 17 and 18)
- Docker with Compose (for the development database)

## Development

```bash
make db-up        # start PostgreSQL 17 with logical replication and sample data
make run          # serve the channels in pgcurrent.yaml at http://127.0.0.1:8080/events
make changes      # in another terminal: apply sample inserts, updates and deletes
```

Open http://127.0.0.1:8080/ to watch the changes arrive in a browser, or
`curl -N http://127.0.0.1:8080/events` for the raw stream. Pass flags
with `ARGS`, e.g. `make run ARGS="-stdout -v"`. Logs go to stderr.

Other targets:

| Target          | Description                                   |
|-----------------|-----------------------------------------------|
| `make psql`     | open a `psql` shell on the development database |
| `make db-reset` | delete the database volume and re-seed        |
| `make db-down`  | stop the database                             |
| `make build`    | build `bin/pgcurrent`                         |
| `make test`     | run unit tests with the race detector         |
| `make test-integration` | also run integration tests against the development database (`PGCURRENT_TEST_DB`) |
| `make bench`    | run benchmarks; `BENCH=IndexMatch` picks some, `ARGS="-count 10"` repeats them for `benchstat` |
| `make lint`     | run `go vet` and `golangci-lint`              |

The development database runs PostgreSQL 17. To use another version, recreate
it with `POSTGRES_VERSION`, e.g. `POSTGRES_VERSION=16 make db-reset`; for 18
and later also set `POSTGRES_DATA_MOUNT=/var/lib/postgresql`. CI runs the
linters and the full test suite against PostgreSQL 15 to 18.

## Usage

```
pgcurrent -config pgcurrent.yaml [flags]
```

| Flag      | Default | Description |
|-----------|---------|-------------|
| `-config` | `$PGCURRENT_CONFIG` | the [channels](#channels) file; required |
| `-db`     | `$PGCURRENT_DB`, or the development database | PostgreSQL connection URL |
| `-publication` | `pgcurrent` | publication selecting the tables to stream |
| `-addr`   | `$PGCURRENT_ADDR`, or `127.0.0.1:8080` | address to serve HTTP on |
| `-slot`   | `pgcurrent` | name of the temporary replication slot; must be unique per running instance |
| `-tls-cert` | `$PGCURRENT_TLS_CERT` | PEM certificate file, with any intermediate certificates; serves HTTPS when set with `-tls-key` |
| `-tls-key`  | `$PGCURRENT_TLS_KEY`  | PEM private key file for `-tls-cert` |
| `-demo`   | on  | serve a page at `/` that shows the stream live; `-demo=false` turns it off |
| `-stdout` | off | also write each transaction to stdout as one line of JSON ([NDJSON](https://github.com/ndjson/ndjson-spec)), before channel filtering |
| `-v`      | off | also log keepalives, status updates and client connections |

The server has no authentication yet. It listens on localhost by default;
put a reverse proxy in front of it before exposing it.

### HTTPS

With `-tls-cert` and `-tls-key`, pgcurrent serves HTTPS (TLS 1.2 and later)
instead of HTTP, and offers HTTP/2. Browsers open at most six HTTP/1.1
connections to a site, shared by all its tabs, and each event stream holds
one open; over HTTP/2 a browser carries all its streams on a single
connection. The certificate is read at startup, so restart pgcurrent after
renewing it.

```bash
pgcurrent -addr :8443 -tls-cert fullchain.pem -tls-key privkey.pem
```

When a reverse proxy terminates TLS instead, run pgcurrent without these
flags and have the proxy pass the stream through without buffering.

## Channels

Clients don't choose tables or columns; they subscribe to channels, which
the configuration file defines. A channel is one table and the columns
clients may receive:

```yaml
channels:
  orders:
    table: public.orders      # "orders" alone means public.orders
    columns: [id, user_id, item, status, amount, updated_at]
  order_status:
    table: public.orders
    columns: [id, status, updated_at]
```

Several channels can share a table, each with its own columns. Columns must
be listed: a column added to the table later is never sent until it is
added here. Events identify rows by their primary key, so the table needs
one, and the columns must include it.

At startup, pgcurrent checks each channel against the database:
- its table is in the publication and has a primary key;
- its replica identity is `DEFAULT` or `FULL`, so deletes carry the key;
- each of its columns is published.

If any check fails, it refuses to start and lists every problem.

## Streaming events

`GET /events?channels=orders,order_status` streams the changes on those
channels as
[Server-Sent Events](https://html.spec.whatwg.org/multipage/server-sent-events.html),
in commit order. Without `channels`, the client receives every channel; an
unknown channel name is answered with `400 Bad Request`.

Each change is one event, named after what happened:

```
id: 0/1D79C18:0
event: update
data: {"channel":"order_status","pk":{"id":"7"},"old_pk":{"id":"6"},"row":{"id":"7","status":"paid","updated_at":"2026-12-23T15:49:47.113051Z"},"commit_time":"2026-12-23T15:49:47.117139Z"}

```

| Event    | Sent when | Data |
|----------|-----------|------|
| `insert` | a row is inserted | `pk` and `row` |
| `update` | a row is updated | `pk` and `row`; `old_pk` if the key changed; `unchanged` if some columns were not sent |
| `delete` | a row is deleted | `pk` |
| `reset`  | the table is truncated: discard every row of the channel | nothing more |

Every event's data has:
- `channel`;
- `commit_time`, the time its transaction was committed.

`row` holds only the channel's columns. For an update, PostgreSQL does not
send a large (TOASTed) value that did not change, so `unchanged` names the
columns missing from `row`: keep their previous values. Values follow the
[data types](#data-types) rules.

The event ID is the transaction's commit LSN and the change's position in
the transaction, counted across all of its changes, so it is the same for
every channel and client. A transaction's events are sent together, in
order; a change on a table with several requested channels is sent once
for each. In a browser:

```js
const events = new EventSource("http://127.0.0.1:8080/events?channels=order_status");
for (const name of ["insert", "update", "delete", "reset"]) {
  events.addEventListener(name, (e) => {
    const change = JSON.parse(e.data);
    console.log(name, change.channel, change.pk, change.row);
  });
}
```

Named events reach only listeners for their name, never `onmessage`.

A client receives the transactions committed after it connects. When a stream
is quiet, a `: ping` comment is sent every 15 seconds so that proxies keep the
connection open; `EventSource` ignores comments. A client that falls 64
transactions behind is disconnected, and `EventSource` reconnects
automatically, but transactions committed while it was disconnected are not
resent. When pgcurrent stops, every stream ends.

## Output

With `-stdout`, each transaction is written as one line of JSON, with every
change to a published table, before channel filtering. Formatted for
reading:

```json
{
  "xid": 898,
  "lsn": "0/19F64B0",
  "commit_time": "2026-12-23T12:15:25.808694Z",
  "events": [
    {
      "op": "insert",
      "schema": "public",
      "table": "orders",
      "new": {
        "amount": "1.00",
        "id": "72",
        "item": "Pen",
        "meta": null,
        "status": "pending",
        "updated_at": "2026-12-23T12:15:25.80672Z",
        "user_id": "alice"
      }
    },
    {
      "op": "delete",
      "schema": "public",
      "table": "orders",
      "old": { "id": "72" }
    }
  ]
}
```

| Field         | Description |
|---------------|-------------|
| `xid`         | transaction ID |
| `lsn`         | WAL position of the commit |
| `commit_time` | commit time, RFC 3339 in UTC |
| `events`      | the transaction's changes, in the order they were made |

Each event has:

| Field       | Description |
|-------------|-------------|
| `op`        | `insert`, `update`, `delete` or `truncate` |
| `schema`, `table` | the table changed |
| `new`       | the row after an insert or update |
| `old`       | the previous row's [replica identity] columns (the primary key by default, every column with `REPLICA IDENTITY FULL`). Always present for a delete; for an update only when those columns changed or with `REPLICA IDENTITY FULL` |
| `unchanged` | columns of an update whose large ([TOAST]ed) values were not modified, and so were not sent; they are absent from `new` |

A truncate produces one event per table, with only `op`, `schema` and `table`.
Rolled-back transactions never appear, and transactions with no changes to
published tables are skipped.

[replica identity]: https://www.postgresql.org/docs/current/sql-altertable.html#SQL-ALTERTABLE-REPLICA-IDENTITY
[TOAST]: https://www.postgresql.org/docs/current/storage-toast.html

## Data types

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

### Known limitations

- Arrays of enums, domains and extension types are written as one string in
  PostgreSQL's array syntax, e.g. `"{a,b}"`, because their element type is
  not known to pgcurrent.

## How it works

pgcurrent connects to PostgreSQL as a logical replication client using the
built-in `pgoutput` plugin and a publication (`pgcurrent` by default). It
receives committed changes in commit order and reports its progress back to
the server so that WAL can be recycled.

The replication slot is temporary: the server drops it when pgcurrent
disconnects, and each run starts from the current end of WAL. Changes made
while pgcurrent is not running are not delivered.

A transaction's position is confirmed to the server only once pgcurrent has
passed the transaction on. Writes to tables outside the publication produce
no output, but their WAL is still confirmed, so it does not accumulate on the
server.

PostgreSQL formats column values according to the session's settings.
pgcurrent sets `DateStyle`, `IntervalStyle`, `TimeZone` and
`extra_float_digits` on its own replication connection, so the output does
not depend on server, database or role defaults. Other sessions are not
affected.

## License

Copyright 2026 The pgcurrent Authors.

pgcurrent is licensed under the [Apache License, Version 2.0](LICENSE).
