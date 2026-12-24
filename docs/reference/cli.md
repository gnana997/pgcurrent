# Command line

pgcurrent takes its settings from flags, some of which default to
environment variables, and its channels from the
[configuration file](configuration.md).

```
pgcurrent -config pgcurrent.yaml [flags]
```

| Flag      | Default | Description |
|-----------|---------|-------------|
| `-config` | `$PGCURRENT_CONFIG` | the [channels](configuration.md#channels) file; required |
| `-db`     | `$PGCURRENT_DB`, or the development database | PostgreSQL connection URL |
| `-publication` | `pgcurrent` | publication selecting the tables to stream |
| `-addr`   | `$PGCURRENT_ADDR`, or `127.0.0.1:8080` | address to serve HTTP on |
| `-slot`   | `pgcurrent` | name of the [replication slot](../explanation/replication-slot.md), created if it does not exist; one running instance per slot |
| `-temporary-slot` | off | use a temporary slot, dropped when pgcurrent stops: changes made while it is stopped are not delivered |
| `-snapshot-conns` | `4` | most database connections reading new clients' [first rows](events.md#the-first-rows) at once |
| `-snapshot-max-rows` | `100000` | most rows of one channel a client [starts with](events.md#too-many-rows); `0` for no limit |
| `-resume-transactions` | `10000` | most recent transactions kept for clients that [reconnect](events.md#reconnecting); `0` makes every reconnecting client start over |
| `-resume-window` | `5m` | longest a transaction is kept for clients that reconnect; `0` for no limit |
| `-tls-cert` | `$PGCURRENT_TLS_CERT` | PEM certificate file, with any intermediate certificates; serves HTTPS when set with `-tls-key` |
| `-tls-key`  | `$PGCURRENT_TLS_KEY`  | PEM private key file for `-tls-cert` |
| `-demo`   | on  | serve a page at `/` that shows the stream live; `-demo=false` turns it off |
| `-stdout` | off | also write each transaction to stdout as one line of JSON ([NDJSON](https://github.com/ndjson/ndjson-spec)), before channel filtering |
| `-v`      | off | also log keepalives, status updates and client connections |
| `-version` | | print the version and exit |

It listens on localhost by default. Before exposing it, configure
[authentication](configuration.md#authentication) and serve HTTPS.

## HTTPS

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
flags and have the proxy pass the stream through without buffering: see
[Serve pgcurrent behind a reverse proxy](../how-to/reverse-proxy.md).

## Transactions on stdout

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

[replica identity]: https://www.postgresql.org/docs/current/sql-altertable.html#SQL-ALTERTABLE-REPLICA-IDENTITY
[TOAST]: https://www.postgresql.org/docs/current/storage-toast.html
