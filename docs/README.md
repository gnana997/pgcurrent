# pgcurrent documentation

## Tutorials

Start here: each one takes you from nothing to a working stream.

- [Quickstart](tutorials/quickstart.md): run pgcurrent with a sample
  database, watch two users' orders change live, and read the stream with
  `curl`
- [Stream your own table](tutorials/your-own-table.md): set up your own
  PostgreSQL, define a channel that sends each user their own rows, and
  sign tokens with your own secret

## How-to guides

Recipes for one task each, once you know the basics.

- [Set up PostgreSQL](how-to/postgres-setup.md): logical replication, the
  WAL limit, a role, the publication, replica identity, and watching the
  slot
- [Authenticate clients](how-to/authentication.md): your identity
  provider's keys or a shared secret, claims, cookies, and refreshing
  tokens
- [Keep a page's rows up to date](how-to/browser-client.md): a small
  `EventSource` client that handles every event
- [Serve pgcurrent behind a reverse proxy](how-to/reverse-proxy.md):
  nginx and Caddy, on your application's origin, without buffering
- [Deploy pgcurrent](how-to/deploy.md): containers, systemd, restarts,
  upgrades, several instances, and sizing
- [Production checklist](how-to/production-checklist.md): what to check
  before serving real users

## Reference

Every setting, event and format, for looking things up.

- [Command line](reference/cli.md): flags and their environment variables,
  serving HTTPS, and the transactions written to stdout with `-stdout`
- [Health endpoint](reference/health.md): `GET /healthz`
- [Configuration](reference/configuration.md): the configuration file's
  channels, filters and authentication
- [Events](reference/events.md): the event stream, from a client's first
  rows to each change, and how clients reconnect and resume
- [Data types](reference/data-types.md): how each PostgreSQL type is
  written in JSON

## Explanation

How pgcurrent works, and why.

- [How it works](explanation/how-it-works.md): logical replication, how a
  client's first rows meet the stream of changes, and how values are
  formatted
- [The replication slot](explanation/replication-slot.md): what it records,
  reconnecting to PostgreSQL, failovers, and the WAL it keeps

## Performance

- [Performance](performance.md): load test results up to 20,000 clients,
  their setup and limits, and how to run the tests
