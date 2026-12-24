# Production checklist

What to check before pgcurrent serves real users. Each item links to how.

## PostgreSQL

- [ ] `wal_level` is `logical`.
      ([Set up PostgreSQL](postgres-setup.md#turn-on-logical-replication))
- [ ] `max_slot_wal_keep_size` is set, so a stopped pgcurrent cannot fill
      the disk with WAL; pgcurrent warns at startup when it is not.
      ([Limit the WAL its slot can keep](postgres-setup.md#limit-the-wal-its-slot-can-keep))
- [ ] pgcurrent connects as its own role, with `REPLICATION` and `SELECT`
      on its tables only: not a superuser, and not your application's role.
      ([Create a role](postgres-setup.md#create-a-role))
- [ ] Each filtered channel's table has the replica identity it needs;
      pgcurrent refuses to start otherwise.
      ([Set each table's replica identity](postgres-setup.md#set-each-tables-replica-identity))
- [ ] Your monitoring watches the slot: how far behind it is, and how
      close to its limit.
      ([Watch the slot](postgres-setup.md#watch-the-slot))
- [ ] Every slot belongs to a running instance; slots of removed or
      renamed instances are dropped.
      ([Remove pgcurrent](postgres-setup.md#remove-pgcurrent))

## Authentication

- [ ] pgcurrent does not log the warning about the published development
      secret: tokens are verified with your identity provider's keys, or
      a secret of your own of at least 32 bytes.
      ([Choose how tokens are verified](authentication.md#choose-how-tokens-are-verified))
- [ ] With `jwks_url`, `issuer` and `audience` are set.
      ([Verify your identity provider's tokens](authentication.md#verify-your-identity-providers-tokens))
- [ ] Tokens are short-lived, and your pages refresh them before they
      expire.
      ([Keep long streams signed in](authentication.md#keep-long-streams-signed-in))
- [ ] Browsers get their token in an `HttpOnly`, `Secure` cookie.
      ([Send the token from a browser](authentication.md#send-the-token-from-a-browser))
- [ ] Every channel sends only columns clients may see, and rows they may
      see: a channel without a filter sends every row of its table to
      every client allowed to subscribe.
      ([Configuration](../reference/configuration.md))

## Network

- [ ] Clients reach pgcurrent through a reverse proxy that serves HTTPS
      and HTTP/2, and passes the stream on unbuffered and uncompressed.
      ([Serve pgcurrent behind a reverse proxy](reverse-proxy.md))
- [ ] pgcurrent's own port is reachable only from the proxy.
- [ ] The demo page is off: `-demo=false`.

## Running

- [ ] pgcurrent restarts on failure, and has at least 5 seconds to stop.
      ([Restarts](deploy.md#restarts))
- [ ] Its open file limit covers the clients you expect, and so does the
      proxy's connection limit.
      ([Run with systemd](deploy.md#run-with-systemd),
      [nginx](reverse-proxy.md#nginx))
- [ ] Each instance has its own slot, and upgrades stop the old process
      before the new one takes its slot.
      ([Upgrades](deploy.md#upgrades))
- [ ] Your load balancer or orchestrator checks `/healthz`, and your
      monitoring alerts when it answers `503` for long.
      ([Check that it runs](deploy.md#check-that-it-runs))
- [ ] It has memory for the clients you expect: about 54 KB per stream,
      plus the first rows of clients starting.
      ([Size it](deploy.md#size-it))

## Limits

- [ ] `-snapshot-max-rows` is above the most rows one client may see in a
      channel, or clients with more are refused with `too-many-rows`.
      ([Too many rows](../reference/events.md#too-many-rows))
- [ ] `-resume-window` and `-resume-transactions` cover how long clients
      are typically away, as on a flaky mobile connection, so that they
      resume rather than start over.
      ([Reconnecting](../reference/events.md#reconnecting))
- [ ] Your pages handle `too-many-rows` and a refused token.
      ([Keep a page's rows up to date](browser-client.md))
