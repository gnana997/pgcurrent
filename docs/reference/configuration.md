# Configuration

The YAML file named by `-config`, or `$PGCURRENT_CONFIG`, defines the
channels clients can subscribe to and, in an optional `auth` section, how
clients authenticate. The development setup's
[`pgcurrent.yaml`](../../pgcurrent.yaml) is an example.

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
- pgcurrent's role can use the table's schema and select from the table,
  to read new clients' first rows;
- its replica identity is `DEFAULT` or `FULL`, so deletes carry the key;
- each of its columns is published.

If any check fails, it refuses to start and lists every problem.

## Filters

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

When the token expires, 30 seconds after `exp`, pgcurrent ends the stream.
`EventSource` reconnects, and with the expired token is refused with
`401 Unauthorized`, which ends it for good: refresh the cookie before
`exp`, or reconnect with a new token. A client that reconnects with a new
token resumes where it left off, if its claims allow the same channels and
filter values.

| Status | When |
|--------|------|
| `400 Bad Request` | an unknown channel, or a filter parameter that is invalid or missing |
| `401 Unauthorized` | no token, or one that is invalid or expired |
| `403 Forbidden` | the token's claims do not allow a requested channel or filter value |

[TOAST]: https://www.postgresql.org/docs/current/storage-toast.html
