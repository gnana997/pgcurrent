# Contributing

Issues and pull requests are welcome. For a change larger than a fix,
open an issue first, so that we can agree on the approach before you put
time into it.

## Requirements

- Go 1.26+
- Docker with Compose, for the development database
- [golangci-lint](https://golangci-lint.run/) v2, for `make lint`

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
| `make demo-gif` | record `docs/demo.gif`, the README's demo (needs Chrome and `ffmpeg`) |
| `make release-snapshot` | build a release's binaries, archives and images into `dist/` without publishing them (needs `goreleaser`) |
| `make lint`     | run `go vet` and `golangci-lint`              |

The development database runs PostgreSQL 17. To use another version, recreate
it with `POSTGRES_VERSION`, e.g. `POSTGRES_VERSION=16 make db-reset`; for 18
and later also set `POSTGRES_DATA_MOUNT=/var/lib/postgresql`.

## Before sending a pull request

```bash
make lint
make test-integration   # needs make db-up
```

CI runs both, the integration tests against PostgreSQL 15 to 18. Add
tests with your change: a bug fix comes with a test that fails without it.
Documentation lives in [`docs/`](docs/README.md); update it when you
change behaviour.
