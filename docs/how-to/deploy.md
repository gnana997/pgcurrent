# Deploy pgcurrent

How to run pgcurrent for real: as a container or a systemd service, with
restarts, upgrades, several instances, and enough memory. Before you
start, [set up PostgreSQL](postgres-setup.md), and put pgcurrent behind a
[reverse proxy](reverse-proxy.md) that serves HTTPS.

pgcurrent is one process with no state on disk: what it needs to carry
on after a restart is in its replication slot, on the PostgreSQL server.
It takes its settings from flags and environment variables, and its
channels from the [configuration file](../reference/configuration.md).
Turn the demo page off with `-demo=false` outside development.

## Run the container

```bash
docker run -d --name pgcurrent \
  -e PGCURRENT_DB='postgres://pgcurrent:password@db.internal:5432/appdb' \
  -e PGCURRENT_CONFIG=/etc/pgcurrent/pgcurrent.yaml \
  -e PGCURRENT_JWT_SECRET \
  -v ./pgcurrent.yaml:/etc/pgcurrent/pgcurrent.yaml:ro \
  -p 127.0.0.1:8080:8080 \
  --restart unless-stopped \
  ghcr.io/gnana997/pgcurrent:v0.1.0 -demo=false
```

The image runs pgcurrent as an unprivileged user, listening on port 8080
on all of the container's interfaces. Publish the port only to the
reverse proxy, as `127.0.0.1:8080` does here. Pin a version tag rather
than `latest`, so that an upgrade is a change you make.

`docker stop` sends SIGTERM: pgcurrent sends each client its final
position, ends every stream within 5 seconds, and exits.

## Run with systemd

`/etc/systemd/system/pgcurrent.service`:

```ini
[Unit]
Description=pgcurrent: PostgreSQL changes over Server-Sent Events
Wants=network-online.target
After=network-online.target

[Service]
ExecStart=/usr/local/bin/pgcurrent -config /etc/pgcurrent/pgcurrent.yaml -demo=false
EnvironmentFile=/etc/pgcurrent/env
DynamicUser=yes
Restart=on-failure
RestartSec=5s
# pgcurrent ends every stream within 5 seconds of SIGTERM.
TimeoutStopSec=15s
LimitNOFILE=65536
NoNewPrivileges=yes
ProtectSystem=strict
ProtectHome=yes
PrivateTmp=yes

[Install]
WantedBy=multi-user.target
```

Keep the connection URL and the secret in `/etc/pgcurrent/env`, readable
only by root; systemd reads it before starting pgcurrent as its own
unprivileged user:

```bash
PGCURRENT_DB=postgres://pgcurrent:password@db.internal:5432/appdb
PGCURRENT_JWT_SECRET=...
```

Then:

```bash
sudo systemctl enable --now pgcurrent
journalctl -u pgcurrent -f
```

`LimitNOFILE` matters: each client holds a connection, and so a file
descriptor, open for as long as it streams.

## Restarts

pgcurrent rides out what it can: when its connection to PostgreSQL drops,
or PostgreSQL restarts, it reconnects, waiting up to 30 seconds between
attempts, and clients stay connected meanwhile. It exits only on what it
cannot fix by itself, with the reason in its last log line:

- a configuration or channel that fails its checks at startup;
- a slot that another process streams from, or that PostgreSQL
  invalidated (see [Limit the WAL its slot can keep](postgres-setup.md#limit-the-wal-its-slot-can-keep));
- PostgreSQL unreachable when it first starts.

Restart it on failure, as both setups above do, so that it carries on
once the cause is fixed.

## Upgrades

Only one process can stream from a slot at a time. A new pgcurrent started
while the old one still holds the slot waits up to 10 seconds for it, then
exits. So, to upgrade an instance:

- stop the old one, then start the new one; or
- start the new one, and stop the old one within those 10 seconds.

Either way, clients reconnect and resume with what they missed. On
Kubernetes, give the Deployment `strategy: Recreate`, so the old pod
stops before the new one starts.

## Several instances

Run several instances to spread clients, each with its own slot
(`-slot`), behind a load balancer. Each instance streams the whole
publication, and holds up to 5 PostgreSQL connections.

A client that reconnects to another instance resumes there if that
instance streams the same database and still has the changes the client
missed. If not, it starts over with new rows. Either way it misses
nothing, so the load balancer needs no sticky sessions.

Remember to drop the slot of an instance you remove, or PostgreSQL keeps
WAL for it until the limit.

## Size it

From the [load tests](../performance.md):

- **Memory:** about 54 KB per open stream, so about 1 GB for 20,000.
  Add, while a client starts, its first rows, which pgcurrent holds in
  memory until sent: at most `-snapshot-max-rows` (100,000 by default)
  per channel.
- **CPU:** about 40 µs per event delivered to a client. A channel that
  sends each change to every client costs CPU in proportion to clients
  times changes; one that sends each user only their own rows costs
  little however many clients there are.
- **PostgreSQL:** 5 connections per instance at most, however many
  clients.

## Check that it runs

pgcurrent logs to stderr, one line per entry, as `key=value` pairs; `-v`
adds client connections and disconnections, and why tokens are refused.

`GET /healthz` answers `200 OK` while pgcurrent streams from PostgreSQL,
and `503 Service Unavailable` while it starts or reconnects (see
[Health endpoint](../reference/health.md)). Use it to send clients only
to instances that stream, as for a Kubernetes readiness probe:

```yaml
readinessProbe:
  httpGet:
    path: /healthz
    port: 8080
  periodSeconds: 10
livenessProbe:
  tcpSocket:
    port: 8080
```

Check liveness on the port rather than `/healthz`: while PostgreSQL is
down, pgcurrent reconnects by itself, and restarting it would not help.

The endpoint tells whether pgcurrent streams, not whether it keeps up.
For that, watch its slot from PostgreSQL (see
[Watch the slot](postgres-setup.md#watch-the-slot)).
