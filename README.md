# pgcurrent

Stream PostgreSQL changes to browsers and services in real time over
Server-Sent Events, built on PostgreSQL logical replication.

![Two browsers, signed in as alice and bob, each show only their own orders: an order inserted for alice appears on her page, is updated there, and moves to bob's page when it is given to him.](docs/demo.gif)

> **Status:** early development. Not ready for production use; APIs and
> configuration will change.

## Install

Download a binary for Linux, macOS or Windows from the
[releases](https://github.com/gnana997/pgcurrent/releases), run the image:

```bash
docker run ghcr.io/gnana997/pgcurrent -version
```

or build it with Go:

```bash
go install github.com/gnana997/pgcurrent/cmd/pgcurrent@latest
```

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

The development configuration authenticates clients with tokens signed
with the published development secret, which `make` sets. Since anyone can
sign tokens with it, the demo page offers to sign you in as anyone you
name, and pgcurrent warns at startup that it is in use. Its `my_orders`
channel sends each user only their own orders. To watch it as two users
side by side, open the page on `localhost` and on `127.0.0.1` (browsers
keep separate cookies for each), and sign in as alice on one and bob on
the other:

- http://localhost:8080/?channels=my_orders
- http://127.0.0.1:8080/?channels=my_orders

Then move an order from one user to the other, and it leaves one page and
appears on the other:

```sql
UPDATE orders SET user_id = 'bob' WHERE id = 1;
```

Other targets:

| Target          | Description                                   |
|-----------------|-----------------------------------------------|
| `make psql`     | open a `psql` shell on the development database |
| `make token`    | print a token for `SUB` (default `alice`), in a link that signs the demo page in |
| `make db-reset` | delete the database volume and re-seed        |
| `make db-down`  | stop the database                             |
| `make build`    | build `bin/pgcurrent`                         |
| `make test`     | run unit tests with the race detector         |
| `make test-integration` | also run integration tests against the development database (`PGCURRENT_TEST_DB`) |
| `make handoff-test` | check, over 10,000 random histories of writes, held transactions, truncates and reconnects, that every client's rows match the database (`CHECKS=` to change; about 5 minutes) |
| `make bench`    | run benchmarks; `BENCH=IndexMatch` picks some, `ARGS="-count 10"` repeats them for `benchstat` |
| `make loadtest` | load test with k6 against the development database (see [Performance](docs/performance.md#running-the-tests)) |
| `make charts`   | draw the performance charts from the load tests' results |
| `make demo-gif` | record `docs/demo.gif`, the demo above (needs Chrome and `ffmpeg`) |
| `make release-snapshot` | build a release's binaries, archives and images into `dist/` without publishing them (needs `goreleaser`) |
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
| `-slot`   | `pgcurrent` | name of the [replication slot](#the-replication-slot), created if it does not exist; one running instance per slot |
| `-temporary-slot` | off | use a temporary slot, dropped when pgcurrent stops: changes made while it is stopped are not delivered |
| `-snapshot-conns` | `4` | most database connections reading new clients' [first rows](#the-first-rows) at once |
| `-snapshot-max-rows` | `100000` | most rows of one channel a client [starts with](#too-many-rows); `0` for no limit |
| `-resume-transactions` | `10000` | most recent transactions kept for clients that [reconnect](#reconnecting); `0` makes every reconnecting client start over |
| `-resume-window` | `5m` | longest a transaction is kept for clients that reconnect; `0` for no limit |
| `-tls-cert` | `$PGCURRENT_TLS_CERT` | PEM certificate file, with any intermediate certificates; serves HTTPS when set with `-tls-key` |
| `-tls-key`  | `$PGCURRENT_TLS_KEY`  | PEM private key file for `-tls-cert` |
| `-demo`   | on  | serve a page at `/` that shows the stream live; `-demo=false` turns it off |
| `-stdout` | off | also write each transaction to stdout as one line of JSON ([NDJSON](https://github.com/ndjson/ndjson-spec)), before channel filtering |
| `-v`      | off | also log keepalives, status updates and client connections |
| `-version` | | print the version and exit |

It listens on localhost by default. Before exposing it, configure
[authentication](#authentication) and serve HTTPS.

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

### Filters

A filter limits a channel to the rows a client may see, using the claims
of its [token](#authentication):

```yaml
channels:
  my_orders:
    table: public.orders
    columns: [id, item, status, amount]
    filter:
      user_id: { claim: sub }        # orders whose user_id is the client's sub claim
  store_orders:
    table: public.orders
    columns: [id, store_id, item, status]
    filter:
      store_id: { param: store, allowed_claim: stores }
```

A filter column takes its values from either:
- `claim`: a claim of the client's token, one value or a list;
- `param`: a query parameter the client sends, such as
  `?channels=store_orders&store=12,14`, each of whose values must be in
  the list in the `allowed_claim` claim. Without the parameter, the client
  is refused.

A row matches if its value is one of the client's values; with several
filter columns, it must match each. `NULL` never matches. A client that
does not have the claim cannot subscribe to the channel.

When an update moves a row into or out of a client's filter, the client
receives it as an `insert` or a `delete`, so it can keep an exact copy of
the rows it may see. That needs the row's value before the update, which
PostgreSQL sends only for key columns, unless the table has
`REPLICA IDENTITY FULL`. So, at startup, pgcurrent also checks each filter
column:
- it is published, and is a `smallint`, `integer`, `bigint`, `text`,
  `varchar` or `uuid`;
- it is part of the primary key, or the table has `REPLICA IDENTITY FULL`.

A row moved into a client's filter must also arrive whole. PostgreSQL
leaves a large value stored out of line ([TOAST]) out of an update that
did not change it, and only `REPLICA IDENTITY FULL` sends it with the old
row. So, without `REPLICA IDENTITY FULL`, a filtered channel's columns
outside the primary key must be of types that are never stored out of line,
such as numbers, booleans, dates and timestamps; `text`, `jsonb`, `bytea`,
`numeric` and arrays can be. pgcurrent checks this at startup too.

With `REPLICA IDENTITY FULL`, a publication with a column list must list
every column of the table, or PostgreSQL refuses updates and deletes on it.

A configuration with a filter needs an `auth` section.

## Authentication

With an `auth` section in the configuration file, every client must send
a [JSON Web Token](https://datatracker.ietf.org/doc/html/rfc7519); its
claims decide which channels and rows it receives.

```yaml
auth:
  jwt:
    jwks_url: https://auth.example.com/.well-known/jwks.json
    issuer: https://auth.example.com/       # optional: required iss
    audience: pgcurrent                     # optional: required aud
  cookie: pgcurrent_token                   # the default
```

pgcurrent verifies tokens with the public keys at `jwks_url`, which must be
HTTPS. Tokens can be signed with RS256, RS384, RS512, PS256, PS384, PS512,
ES256, ES384, ES512 or EdDSA. The keys are fetched at startup, so a wrong
URL is reported at once. They are fetched again, at most once a minute,
when a token names a key not yet known or the keys are over an hour old,
so rotated keys are picked up and withdrawn ones stop being trusted. If a
fetch fails, the keys already fetched stay in use.

Instead of `jwks_url`, `hs256_secret_env` names an environment variable
holding a shared secret of at least 32 bytes, for tokens signed with HS256.
Anyone with the secret can sign tokens, so it suits development and
services that already share one. With the development setup's published
secret, which anyone can sign with, pgcurrent warns at startup and the demo
page signs browsers in as whoever they name: use a secret of your own
anywhere but your own machine.

A token must have an `exp` claim, and is accepted 30 seconds either side of
`exp` and `nbf`, for clock skew. The client sends it:
- in an `Authorization: Bearer <token>` header; or
- in the cookie named by `cookie`. Browsers' `EventSource` cannot set
  headers, so pages use the cookie. Set it from your server, `HttpOnly`,
  `Secure` and `SameSite=Strict` or `Lax`, on a domain pgcurrent shares
  with the page.

When the token expires, pgcurrent ends the stream. `EventSource`
reconnects, and with an expired token is refused with
`401 Unauthorized`, which ends it for good: refresh the cookie before
`exp`, or reconnect with a new token.

| Status | When |
|--------|------|
| `400 Bad Request` | an unknown channel, or a filter parameter that is invalid or missing |
| `401 Unauthorized` | no token, or one that is invalid or expired |
| `403 Forbidden` | the token's claims do not allow a requested channel or filter value |

## Streaming events

`GET /events?channels=orders,order_status` streams those channels as
[Server-Sent Events](https://html.spec.whatwg.org/multipage/server-sent-events.html):
first the rows the client may see, then every change to them, in commit
order. Without `channels`, the client receives every channel its
[claims](#authentication) allow; an unknown channel name is answered with
`400 Bad Request`.

### The first rows

A stream starts with a `reset` event for each channel, then the channels'
current rows, in `snapshot` events of up to 500 rows each, ordered by
primary key. After the last one, a `snapshot-end` event for each channel
says its rows are complete:

```
id:
event: reset
data: {"channel":"my_orders"}

event: snapshot
data: {"channel":"my_orders","rows":[{"pk":{"id":"1"},"row":{"id":"1","item":"Keyboard","status":"shipped"}},{"pk":{"id":"2"},"row":{"id":"2","item":"USB-C hub","status":"delivered"}}]}

event: snapshot-end
data: {"channel":"my_orders"}

```

Each row has the same `pk` and `row` as an `insert` would, with the same
values. Changes follow without a gap and without repeats: each change is
either already in the rows or sent after them, never both. A client keeps
a map from key to row: it adds the snapshot's rows, then applies each
change.

The resets matter to a client that reconnects: whatever it holds, even
part of a snapshot, the new rows replace it. To a new client, they are
harmless. Their empty `id:` clears the client's last event ID, so that it
cannot [resume](#reconnecting) from an earlier stream's ID while it holds
only part of these rows.

#### Too many rows

A client's first rows are held in memory until they are sent, so pgcurrent
reads at most `-snapshot-max-rows` rows of each channel for one client. A
client with more of a channel's rows is sent none: after the resets, a
`too-many-rows` event names the channel and the limit, and the stream ends.

```
event: too-many-rows
data: {"channel":"orders","limit":100000}

```

Reconnecting would only meet the same answer, so a client should stop,
with `close()`, and ask for fewer rows: other channels, or a filter that
narrows them (see [Filters](#filters)). The event is not called `error`,
which `EventSource` also fires when the connection fails.

### Changes

Each change is one event, named after what happened:

```
id: 0/1D79C18:0.9472a584faa0b692
event: update
data: {"channel":"order_status","pk":{"id":"7"},"old_pk":{"id":"6"},"row":{"id":"7","status":"paid","updated_at":"2026-12-23T15:49:47.113051Z"},"commit_time":"2026-12-23T15:49:47.117139Z"}

```

| Event    | Sent when | Data |
|----------|-----------|------|
| `insert` | a row is inserted | `pk` and `row` |
| `update` | a row is updated | `pk` and `row`; `old_pk` if the key changed; `unchanged` if some columns were not sent |
| `delete` | a row is deleted | `pk` |
| `reset`  | the table is truncated: discard every row of the channel | nothing more |

Every change's data has:
- `channel`;
- `commit_time`, the time its transaction was committed.

`row` holds only the channel's columns. For an update, PostgreSQL does not
send a large (TOASTed) value that did not change, so `unchanged` names the
columns missing from `row`: keep their previous values. An `insert` always
has every column, even when it is an update that moved the row into the
client's filter. Values follow the
[data types](#data-types) rules.

The event ID marks the client's place in the stream, for
[reconnecting](#reconnecting): treat it as opaque. A transaction's events
are sent together, in order; a change on a table with several requested
channels is sent once for each. In a browser:

```js
const events = new EventSource("http://127.0.0.1:8080/events?channels=order_status");
const rows = new Map(); // by channel and key
const keyOf = (channel, pk) => channel + " " + JSON.stringify(pk);

events.addEventListener("snapshot", (e) => {
  const { channel, rows: snapshot } = JSON.parse(e.data);
  for (const { pk, row } of snapshot) rows.set(keyOf(channel, pk), row);
});
events.addEventListener("snapshot-end", (e) => console.log(JSON.parse(e.data).channel, "ready"));
for (const name of ["insert", "update"]) {
  events.addEventListener(name, (e) => {
    const c = JSON.parse(e.data);
    const before = keyOf(c.channel, c.old_pk ?? c.pk); // where the row was
    const old = rows.get(before);
    rows.delete(before);
    rows.set(keyOf(c.channel, c.pk), c.unchanged ? { ...old, ...c.row } : c.row);
  });
}
events.addEventListener("delete", (e) => {
  const c = JSON.parse(e.data);
  rows.delete(keyOf(c.channel, c.pk));
});
events.addEventListener("reset", (e) => {
  const { channel } = JSON.parse(e.data);
  for (const key of rows.keys()) if (key.startsWith(channel + " ")) rows.delete(key);
});
```

Named events reach only listeners for their name, never `onmessage`.

When a stream is quiet, a `: ping` comment is sent every 15 seconds so that
proxies keep the connection open; `EventSource` ignores comments.

A client that falls 64 transactions behind, because it reads more slowly
than changes arrive, catches up in the same stream: it receives the
transactions it missed, from those kept for [reconnecting](#reconnecting),
or, if it fell further behind than that, resets and new first rows. A
client that falls that far behind while its first rows are read, or that
receives more than 4,096 transactions meanwhile, cannot keep up: its stream
ends, and `EventSource` reconnects. So does one that takes more than 10
seconds to accept a write. When pgcurrent stops, every stream ends.

### Reconnecting

When a stream ends, `EventSource` reconnects by itself, sending the ID of
the last event it received in a `Last-Event-ID` header. If pgcurrent still
has every transaction since, the client resumes: the new stream has no
resets and no snapshot, only the changes the client missed, then the live
ones. Otherwise it starts over, with resets (without a `commit_time`,
unlike a truncate's) and a new snapshot. Either way the client ends up with
the current rows, without a change missed or applied twice.

pgcurrent keeps the latest `-resume-transactions` transactions, for at most
`-resume-window`. A client can resume only with the same channels and
filter values as before; a new token whose claims allow other values
starts over.

Clients also resume across a restart of pgcurrent: when it stops, it sends
each client the ID of its final position, and when it starts again, it
continues from that position in the [replication slot](#the-replication-slot),
so a client that reconnects receives what was committed in between. Clients
that connect while pgcurrent is starting wait until it is streaming. A
client never resumes across a [failover](#the-replication-slot): its ID
is of the history it was in, and in another it starts over.

Events carry an ID only once the client's rows are exactly those of a place
in the stream. Changes sent while a snapshot is being caught up with have
none, and a client that reconnects then starts over. When a client receives
no change for a while, an event with only an ID moves its place forward:

```
id: 0/1D7A2F0.9472a584faa0b692

```

`EventSource` takes the ID without dispatching an event.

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

A transaction's position is confirmed to the server only once pgcurrent has
passed the transaction on. Writes to tables outside the publication produce
no output, but their WAL is still confirmed, so it does not accumulate on the
server.

A new client's first rows are read in a `REPEATABLE READ` transaction, on a
pool of at most `-snapshot-conns` connections, after locking the channels'
tables in `ACCESS SHARE` mode, as any read does: `TRUNCATE` does not keep
old rows for earlier snapshots, so it waits until the rows have been read;
other writes do not wait. Every row is read before the first is sent, and
the transaction ended, so a client that reads slowly holds neither a
connection nor the lock: memory holds its rows instead, at most
`-snapshot-max-rows` of each channel. Clients beyond the pool's size wait
their turn, so many connecting at once cannot overload the database.
Meanwhile, the changes the client would receive are held. The snapshot's
transaction IDs (`pg_current_snapshot()`) tell which of them the rows
already contain: those are skipped, and the rest are sent after the rows.
The WAL insert position, read after the snapshot is taken, bounds where
that check is needed, so it stays exact however long the client stays.

Clients that reconnect are served from the latest transactions, kept in
memory as they are streamed. Since PostgreSQL can stream a transaction
before new snapshots see it, a client that starts over also checks the kept
transactions against its snapshot, and receives those the snapshot does
not contain.

PostgreSQL formats column values according to the session's settings.
pgcurrent sets `DateStyle`, `IntervalStyle`, `TimeZone` and
`extra_float_digits` on its replication connection and on the connections
reading first rows, so values do not depend on server, database or role
defaults, and a row reads the same in a snapshot as in a change. Other
sessions are not affected.

### The replication slot

pgcurrent streams from a replication slot (`pgcurrent` by default), which
it creates on its first run. The slot records how far pgcurrent got: when
pgcurrent stops, it records its final position, and when it starts again,
it continues from there, so changes made while it was stopped are delivered
too. Only one pgcurrent at a time can stream from a slot; give each
instance its own with `-slot`. A slot in use is often still held by the
previous run for a moment after it stopped, so pgcurrent waits up to 10
seconds for it before giving up.

If its connection to PostgreSQL is lost, or PostgreSQL restarts,
pgcurrent reconnects, waiting longer after each failed attempt, up to 30
seconds, and continues from the last transaction it sent: clients stay
connected, and miss nothing. A connection on which PostgreSQL stays silent
for 30 seconds, as when the network fails without closing it, counts as
lost.

If pgcurrent cannot be sure it continues the same history, it starts
over: when the server is another one or on another timeline, as after a
failover, or when the slot is gone or has moved past the last transaction
sent. It streams from the slot as it finds it, or a new one, and every
client starts over in its stream, with resets and a new snapshot. Changes
clients had that the new server lacks, as with asynchronous replication,
are gone from their rows, and changes committed while there was no slot
are in them. IDs from before do not resume.

While pgcurrent is stopped, PostgreSQL keeps all WAL written since, so that
pgcurrent can catch up. Set `max_slot_wal_keep_size` to bound it: past that
size, PostgreSQL invalidates the slot to free the disk, and pgcurrent
refuses to start until it is dropped. When you stop using pgcurrent, or
change its `-slot`, drop the slot it no longer uses, or it keeps WAL
forever:

```sql
SELECT pg_drop_replication_slot('pgcurrent');
```

With `-temporary-slot`, the slot is dropped when pgcurrent stops, and each
run starts from the present: it never keeps WAL while pgcurrent is stopped,
but clients start over after a restart.

## Performance

On one machine, pgcurrent held 20,000 clients on 5 PostgreSQL connections,
sending each user only their own rows with a p99 under 2 ms from commit to
browser. [Performance](docs/performance.md) has the charts, the setup and
its limits, and how to run the tests.

## License

Copyright 2026 The pgcurrent Authors.

pgcurrent is licensed under the [Apache License, Version 2.0](LICENSE).
