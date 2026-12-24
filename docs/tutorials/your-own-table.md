# Stream your own table

In this tutorial you connect pgcurrent to a PostgreSQL server of your own,
stream a table to two users who each see only their own rows, and sign
their tokens with a secret of your own. The example table is a to-do list,
`tasks`; to stream one of your tables instead, use its name and columns
wherever `tasks` appears.

You need:

- PostgreSQL 15 or later, on a server where you can change settings and
  restart it, and a superuser to connect as with `psql`;
- pgcurrent, [installed](../../README.md#install);
- `openssl` and `curl`.

## Turn on logical replication

pgcurrent reads changes from PostgreSQL's logical replication stream,
which needs `wal_level` set to `logical`. Check it:

```sql
SHOW wal_level;
```

If it is `replica`, the default, change it:

```sql
ALTER SYSTEM SET wal_level = logical;
```

Then restart PostgreSQL, the way you run it: for example
`sudo systemctl restart postgresql`, or `docker restart` for a container.
`SHOW wal_level;` now says `logical`.

## Create the table

```sql
CREATE TABLE tasks (
    id    bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    owner text NOT NULL,
    title text NOT NULL,
    done  boolean NOT NULL DEFAULT false
);

INSERT INTO tasks (owner, title) VALUES
    ('alice', 'Write the launch post'),
    ('alice', 'Review the pricing page'),
    ('bob', 'Fix the login bug');
```

pgcurrent identifies rows by their primary key, so a table it streams
needs one.

## Let pgcurrent read it

pgcurrent connects as a role of its own, which needs to stream changes and
read the table:

```sql
CREATE ROLE pgcurrent WITH LOGIN REPLICATION PASSWORD 'change-me';
GRANT SELECT ON tasks TO pgcurrent;
```

Choose a password of your own. `REPLICATION` lets the role create a
replication slot and stream changes; `SELECT` lets pgcurrent read each new
client's current rows.

Next, a publication tells PostgreSQL which tables' changes to stream.
pgcurrent uses the one named `pgcurrent` unless you give it another with
`-publication`:

```sql
CREATE PUBLICATION pgcurrent FOR TABLE tasks;
```

Each user will see only the tasks they own, so pgcurrent needs to know
whose a task was before an update, to tell when one moves from one user
to another. By default, PostgreSQL sends only the primary key of the row
before an update. Make it send the whole row:

```sql
ALTER TABLE tasks REPLICA IDENTITY FULL;
```

A table filtered only on primary key columns does not need this.

## Define a channel

Clients never name tables: they subscribe to channels, which you define.
Save this as `pgcurrent.yaml`:

```yaml
auth:
  jwt:
    hs256_secret_env: PGCURRENT_JWT_SECRET

channels:
  my_tasks:
    table: tasks
    columns: [id, title, done]
    filter:
      owner: { claim: sub }
```

- `my_tasks` sends the `id`, `title` and `done` columns of `tasks`.
  Columns not listed, like `owner`, are never sent.
- The filter sends each client only the rows whose `owner` is the `sub`
  claim of the client's token.
- `auth` makes every client present a JSON Web Token, signed with the
  secret in the environment variable `PGCURRENT_JWT_SECRET`.

## Start pgcurrent

Make a secret of your own, and start pgcurrent with your database's
connection URL:

```bash
export PGCURRENT_JWT_SECRET=$(openssl rand -hex 32)
pgcurrent -config pgcurrent.yaml -db 'postgres://pgcurrent:change-me@localhost:5432/yourdb'
```

On its first start, pgcurrent checks the channel against the database,
creates its replication slot, and starts streaming:

```
level=INFO msg="serving events" url=http://127.0.0.1:8080/events channels=[my_tasks] authenticated=true
level=INFO msg="created slot" slot=pgcurrent temporary=false consistentPoint=0/153E370
level=INFO msg="streaming started" from=0/153E370
```

If a check fails, as for a missing grant, a table not in the publication,
or a filter column without `REPLICA IDENTITY FULL`, pgcurrent lists every
problem, with how to fix it, and stops. If it cannot connect, as with `no pg_hba.conf entry`, allow the
`pgcurrent` role to connect to the database in `pg_hba.conf`, as you would
any other role.

## Sign a token

In your application, your login code signs the tokens. To try pgcurrent
now, sign one in the shell. In a new terminal, set `PGCURRENT_JWT_SECRET`
to the same secret, and define this function (for bash or zsh):

```bash
# token SUB prints a token for SUB, valid for an hour, signed with
# $PGCURRENT_JWT_SECRET.
token() {
  b64url() { openssl base64 -A | tr '+/' '-_' | tr -d '='; }
  local header payload signature
  header=$(printf '{"alg":"HS256","typ":"JWT"}' | b64url)
  payload=$(printf '{"sub":"%s","exp":%d}' "$1" $(($(date +%s) + 3600)) | b64url)
  signature=$(printf '%s.%s' "$header" "$payload" |
    openssl dgst -sha256 -hmac "$PGCURRENT_JWT_SECRET" -binary | b64url)
  printf '%s.%s.%s\n' "$header" "$payload" "$signature"
}
```

A token has three parts: a header naming the algorithm, the claims, and a
signature over both. pgcurrent requires the `exp` claim, the time the
token expires.

## Stream alice's tasks

Open alice's stream, sending her token in an `Authorization` header:

```bash
curl -N -H "Authorization: Bearer $(token alice)" \
  'http://127.0.0.1:8080/events?channels=my_tasks'
```

It starts with her tasks, and no one else's:

```
id:
event: reset
data: {"channel":"my_tasks"}

event: snapshot
data: {"channel":"my_tasks","rows":[{"pk":{"id":"1"},"row":{"done":false,"id":"1","title":"Write the launch post"}},{"pk":{"id":"2"},"row":{"done":false,"id":"2","title":"Review the pricing page"}}]}

event: snapshot-end
data: {"channel":"my_tasks"}

id: 0/153E3A7.5f7de9c56a3659b1

```

Leave it running. In `psql`, finish a task, add one, and hand one over to
bob:

```sql
UPDATE tasks SET done = true WHERE title = 'Write the launch post';
INSERT INTO tasks (owner, title) VALUES ('alice', 'Plan the next release');
UPDATE tasks SET owner = 'bob' WHERE title = 'Review the pricing page';
```

Each change reaches alice's stream as it is committed. The task handed to
bob leaves her view, so for her it is a `delete`:

```
id: 0/153E440:0.5f7de9c56a3659b1
event: update
data: {"channel":"my_tasks","pk":{"id":"1"},"row":{"done":true,"id":"1","title":"Write the launch post"},"commit_time":"2026-12-24T09:18:59.20086Z"}

id: 0/153E510:0.5f7de9c56a3659b1
event: insert
data: {"channel":"my_tasks","pk":{"id":"4"},"row":{"done":false,"id":"4","title":"Plan the next release"},"commit_time":"2026-12-24T09:18:59.203374Z"}

id: 0/153E5D8:0.5f7de9c56a3659b1
event: delete
data: {"channel":"my_tasks","pk":{"id":"2"},"commit_time":"2026-12-24T09:18:59.203902Z"}

```

Without a token, or with one signed with another secret, pgcurrent refuses
the stream with `401 Unauthorized`.

## See it in a browser

pgcurrent's demo page shows any channel, and takes a token from the end of
its address. Print a link for bob:

```bash
echo "http://127.0.0.1:8080/?channels=my_tasks#token=$(token bob)"
```

Open it: the page stores the token in a cookie and shows bob's tasks, the
login bug and the pricing page he was handed. Change his tasks in `psql`
and watch them update.

## Connect your application

To stream to your application's pages:

- **Sign tokens where users log in**, with your auth library, and the
  claims your channels filter on. With an identity provider, verify its
  tokens with `jwks_url` instead of a shared secret: see
  [Authentication](../reference/configuration.md#authentication).
- **Set the token in a cookie** from your server, `HttpOnly` and `Secure`.
  Browsers' `EventSource` cannot send headers, so pages send the cookie.
- **Serve pgcurrent from your application's origin**, for example at
  `/events` behind the same reverse proxy, so pages reach it with
  `new EventSource("/events?channels=my_tasks")` and their cookie is sent.
  pgcurrent does not answer cross-origin requests. See
  [Serve pgcurrent behind a reverse proxy](../how-to/reverse-proxy.md).
- **Serve HTTPS**, and keep pgcurrent's port private: see
  [Command line](../reference/cli.md#https).

[Keep a page's rows up to date](../how-to/browser-client.md) has a small
client for your pages, and
[Authenticate clients](../how-to/authentication.md) covers tokens in depth.

## Clean up

pgcurrent's replication slot keeps PostgreSQL's WAL until pgcurrent reads
it, including while pgcurrent is stopped. So when you are done, stop
pgcurrent with Ctrl-C, and drop the slot and the publication:

```sql
SELECT pg_drop_replication_slot('pgcurrent');
DROP PUBLICATION pgcurrent;
```

To try things without leaving a slot behind, run pgcurrent with
`-temporary-slot`, which drops the slot when it stops.
[The replication slot](../explanation/replication-slot.md) explains what
it keeps, and for how long.
