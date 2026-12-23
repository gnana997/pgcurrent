# pgcurrent

Stream PostgreSQL changes to browsers and services in real time over
Server-Sent Events, built on PostgreSQL logical replication.

> **Status:** early development. Not ready for production use; APIs and
> configuration will change.

## Requirements

- Go 1.26+
- PostgreSQL 15+ with `wal_level = logical`
- Docker with Compose (for the development database)

## Development

```bash
make db-up        # start PostgreSQL 17 with logical replication and sample data
make run          # run pgcurrent (ARGS=-v also logs keepalives and status updates)
                  # each committed transaction is one JSON line on stdout; logs go to stderr
make changes      # in another terminal: apply sample inserts, updates and deletes
```

Other targets:

| Target          | Description                                   |
|-----------------|-----------------------------------------------|
| `make psql`     | open a `psql` shell on the development database |
| `make db-reset` | delete the database volume and re-seed        |
| `make db-down`  | stop the database                             |
| `make build`    | build `bin/pgcurrent`                         |
| `make test`     | run unit tests with the race detector         |
| `make test-integration` | also run integration tests against the development database (`PGCURRENT_TEST_DB`) |
| `make lint`     | run `go vet` and `golangci-lint`              |

## How it works

pgcurrent connects to PostgreSQL as a logical replication client using the
built-in `pgoutput` plugin and a publication (`pgcurrent` by default). It
receives committed changes in commit order and reports its progress back to
the server so that WAL can be recycled.
