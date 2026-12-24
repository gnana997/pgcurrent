<p align="center">
  <img src="docs/assets/banner.png" alt="pgcurrent: PostgreSQL changes, live in the browser" width="100%">
</p>

Stream PostgreSQL changes to browsers and services in real time over
Server-Sent Events, built on PostgreSQL logical replication.

![Two browsers, signed in as alice and bob, each show only their own orders: an order inserted for alice appears on her page, is updated there, and moves to bob's page when it is given to him.](docs/demo.gif)

> **Status:** v0.1, early. The flags, configuration and event format may
> change before v1.0; changes are listed in each
> [release](https://github.com/gnana997/pgcurrent/releases). Before
> running it for real users, see the
> [production checklist](docs/how-to/production-checklist.md).

pgcurrent reads PostgreSQL's replication stream and serves it over HTTP.
Clients subscribe to channels, each a table's chosen columns and, with a
filter, only the rows they may see, and receive the current rows, then
every change to them as it is committed.

- **Plain HTTP.** Browsers subscribe with the built-in `EventSource`: no
  client library, no WebSocket server, no message broker.
- **Each user sees only their rows.** Filters match rows against the
  claims of the client's JSON Web Token. A row that an update moves into or
  out of a user's view arrives as an insert or a delete.
- **No gaps, no repeats.** A client gets the current rows, then the
  changes after them, with no change missed or sent twice. After a dropped
  connection or a restart of pgcurrent, it resumes with only the changes
  it missed.
- **Light on the database.** One replication connection, and a small
  pool for new clients' first rows, however many clients there are. In the
  [load tests](docs/performance.md), 20,000 clients streamed on 5
  PostgreSQL connections, each user's changes arriving within 2 ms (p99).
- **One binary.** A single static binary or a small container image, with
  nothing else to run.

## Try it

With Docker and Compose:

```bash
git clone https://github.com/gnana997/pgcurrent.git
cd pgcurrent
docker compose up
```

This starts PostgreSQL with sample orders, and pgcurrent with its demo
page. The development setup signs tokens with a published secret, so the
page signs you in as anyone you name. Open it twice, as two users
(browsers keep separate cookies for `localhost` and `127.0.0.1`):

- http://localhost:8080/?channels=my_orders, signed in as alice
- http://127.0.0.1:8080/?channels=my_orders, signed in as bob

Then, in another terminal, give one of alice's orders to bob, and watch it
leave her page and appear on his:

```bash
docker compose exec postgres psql -U postgres -d app \
  -c "UPDATE orders SET user_id = 'bob' WHERE id = 1"
```

## Install

Download a binary for Linux, macOS or Windows from the
[releases](https://github.com/gnana997/pgcurrent/releases), run the image:

```bash
docker run ghcr.io/gnana997/pgcurrent -version
```

or build it with Go 1.26 or later:

```bash
go install github.com/gnana997/pgcurrent/cmd/pgcurrent@latest
```

pgcurrent needs PostgreSQL 15 or later with `wal_level = logical`; it is
tested with 15, 16, 17 and 18.

## Documentation

- [Quickstart](docs/tutorials/quickstart.md): the demo above, step by
  step, and the stream with `curl`
- [Stream your own table](docs/tutorials/your-own-table.md): your own
  PostgreSQL, channel and secret
- How-to guides: [set up PostgreSQL](docs/how-to/postgres-setup.md),
  [authenticate clients](docs/how-to/authentication.md),
  [keep a page's rows up to date](docs/how-to/browser-client.md),
  [serve it behind a reverse proxy](docs/how-to/reverse-proxy.md),
  [deploy it](docs/how-to/deploy.md), and the
  [production checklist](docs/how-to/production-checklist.md)
- [Command line](docs/reference/cli.md): flags, HTTPS, and the transactions
  written to stdout
- [Health endpoint](docs/reference/health.md): `GET /healthz`, for load
  balancers and monitoring
- [Configuration](docs/reference/configuration.md): channels, filters and
  authentication
- [Events](docs/reference/events.md): the stream clients receive, and
  reconnecting
- [Data types](docs/reference/data-types.md): how column values become JSON
- [How it works](docs/explanation/how-it-works.md) and
  [the replication slot](docs/explanation/replication-slot.md)
- [Performance](docs/performance.md): load test results, and how to run them

All of it is indexed in [`docs/`](docs/README.md).

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md) to set up the development database,
run the tests and send changes.

## License

Copyright 2026 The pgcurrent Authors.

pgcurrent is licensed under the [Apache License, Version 2.0](LICENSE).
The logo uses the Lucide database icon; see [NOTICE](NOTICE).
