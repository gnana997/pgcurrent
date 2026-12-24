# Health endpoint

`GET /healthz` reports whether pgcurrent is streaming from PostgreSQL, for
load balancers, orchestrators and monitoring:

```bash
curl http://127.0.0.1:8080/healthz
```

```json
{
  "status": "streaming",
  "since": "2026-12-24T10:43:53.380478154Z",
  "version": "v0.1.0",
  "uptime_seconds": 3600,
  "clients": 42,
  "slot": "pgcurrent",
  "last_transaction": {
    "lsn": "0/1A2B3C48",
    "commit_time": "2026-12-24T11:43:51.204117Z"
  }
}
```

It answers `200 OK` while pgcurrent streams, and
`503 Service Unavailable` otherwise, with the same body. It needs no
token. `HEAD /healthz` answers with the status code alone.

| Field | Description |
|-------|-------------|
| `status` | `starting` until streaming first starts; `streaming` while it streams; `reconnecting` once its replication connection is lost, until it streams again |
| `since` | when `status` last changed |
| `version` | pgcurrent's version, as `-version` prints it |
| `uptime_seconds` | seconds since pgcurrent started |
| `clients` | open event streams |
| `slot` | the replication slot it streams from |
| `last_transaction` | the last transaction streamed: its commit's WAL position (`lsn`) and `commit_time`. Absent until the first one |

While `reconnecting`, clients stay connected and miss nothing: their
changes arrive once streaming resumes. A `503` says this instance cannot
deliver changes now, so a load balancer may send new clients elsewhere
meanwhile. pgcurrent also reports `reconnecting` while it shuts down.

`last_transaction` tells how recently changes arrived, not whether
pgcurrent keeps up: a quiet database has an old `commit_time` too. To
tell whether pgcurrent falls behind, watch its slot from PostgreSQL (see
[Watch the slot](../how-to/postgres-setup.md#watch-the-slot)).

The endpoint is served on pgcurrent's own address, next to `/events`.
The [reverse proxy](../how-to/reverse-proxy.md) configurations forward
only `/events`, so it stays private; one that forwards a whole path
prefix to pgcurrent forwards `/healthz` too. The version, slot name and
client count are not secret, but are no business of the public either.
