# Quickstart

In this tutorial you run pgcurrent with a sample database, watch two users'
orders change live in the browser, then read the same stream with `curl`,
and see a client pick up where it left off after a dropped connection. It
takes about ten minutes, and needs only Docker with Compose.

## Start pgcurrent and PostgreSQL

```bash
git clone https://github.com/gnana997/pgcurrent.git
cd pgcurrent
docker compose up
```

Compose starts two containers:

- **PostgreSQL 17**, with logical replication on, and an `orders` table
  holding four orders: two of alice's and two of bob's.
- **pgcurrent**, built from the repository, with the channels in
  [`pgcurrent.yaml`](../../pgcurrent.yaml) and its demo page on
  port 8080.

pgcurrent logs a warning that it verifies tokens with the published
development secret. That is expected here: anyone can sign tokens with
that secret, so the demo page offers to sign you in as anyone. You never
use it outside your own machine.

## Watch alice's orders

Open http://localhost:8080/?channels=my_orders, and choose
**Sign in as alice**.

The `my_orders` channel sends each user only their own orders: it filters
rows by the `sub` claim of the user's token. The page shows a *snapshot*:
alice's current orders, Mechanical keyboard and USB-C hub. Then its status
turns **Live**: from now on, every change to alice's orders appears as it
is committed.

Now open http://127.0.0.1:8080/?channels=my_orders in a second window, and
sign in as bob. It is the same server, but browsers keep separate cookies
for `localhost` and `127.0.0.1`, so the two windows stay signed in as two
users. Put them side by side.

## Change the data

Open a `psql` shell on the database, in a new terminal:

```bash
docker compose exec postgres psql -U postgres -d app
```

Give alice a new order:

```sql
INSERT INTO orders (user_id, item, amount) VALUES ('alice', 'Notebook', 4.50);
```

It appears in alice's window as an `insert`, and not in bob's. Ship it:

```sql
UPDATE orders SET status = 'shipped' WHERE item = 'Notebook';
```

alice's window shows the `update`. Now give one of alice's orders to bob:

```sql
UPDATE orders SET user_id = 'bob' WHERE id = 1;
```

One `UPDATE` in the database, but each user sees what it means for them:
alice receives a `delete`, because the order has left her view, and bob an
`insert`, because it has entered his. A page that applies each event to
the rows it holds always has exactly the rows its user may see.

## Read the stream with curl

The page is one client of an ordinary HTTP endpoint, `/events`. Sign in
with `curl`, keeping the cookie the server sets:

```bash
curl -c cookies.txt -d sub=alice http://127.0.0.1:8080/sign-in
```

Then open the stream (`-N` turns off `curl`'s buffering, so events print
as they arrive):

```bash
curl -N -b cookies.txt 'http://127.0.0.1:8080/events?channels=my_orders'
```

It starts with alice's current rows:

```
id:
event: reset
data: {"channel":"my_orders"}

event: snapshot
data: {"channel":"my_orders","rows":[{"pk":{"id":"2"},"row":{"amount":"35.50","id":"2","item":"USB-C hub","status":"shipped","updated_at":"2026-12-24T09:20:04.906066Z"}},{"pk":{"id":"5"},"row":{"amount":"4.50","id":"5","item":"Notebook","status":"shipped","updated_at":"2026-12-24T09:20:06.815348Z"}}]}

event: snapshot-end
data: {"channel":"my_orders"}

id: 0/194FB57.490f3b36957c0e80

```

- `reset` tells the client to discard whatever rows it held for the
  channel.
- `snapshot` carries the current rows, each with its primary key (`pk`).
  A large channel's rows come in several `snapshot` events.
- `snapshot-end` says the rows are complete.
- An event with only an `id` marks the client's place in the stream.

Leave it running, and delete alice's notebook in `psql`:

```sql
DELETE FROM orders WHERE item = 'Notebook';
```

The change arrives at once:

```
id: 0/194FBC8:0.490f3b36957c0e80
event: delete
data: {"channel":"my_orders","pk":{"id":"5"},"commit_time":"2026-12-24T09:20:08.792951Z"}

```

Values such as `id` and `amount` are strings: PostgreSQL's `bigint` and
`numeric` can hold numbers that JavaScript would round, so pgcurrent never
sends them as JSON numbers. [Data types](../reference/data-types.md) lists
every type.

## Pick up where you left off

Stop `curl` with Ctrl-C, and note the `id` of the last event it printed.
While it is disconnected, change one of alice's orders:

```sql
UPDATE orders SET status = 'delivered' WHERE id = 2;
```

Reconnect, sending that ID in a `Last-Event-ID` header, as a browser's
`EventSource` does by itself when a connection drops:

```bash
curl -N -b cookies.txt -H 'Last-Event-ID: 0/194FBC8:0.490f3b36957c0e80' \
  'http://127.0.0.1:8080/events?channels=my_orders'
```

There is no snapshot this time: pgcurrent sends only the change the client
missed, then the live ones:

```
id: 0/194FCA8:0.490f3b36957c0e80
event: update
data: {"channel":"my_orders","pk":{"id":"2"},"row":{"amount":"35.50","id":"2","item":"USB-C hub","status":"delivered","updated_at":"2026-12-24T09:20:04.906066Z"},"commit_time":"2026-12-24T09:20:19.101784Z"}

```

A client that has been away longer than pgcurrent keeps changes for (five
minutes by default) starts over with a new snapshot instead. Either way it
misses nothing and receives nothing twice.

## Clean up

Stop Compose with Ctrl-C. `docker compose down` removes the containers and
keeps the database; `docker compose down -v` removes the database too.

## Next steps

- [Stream your own table](your-own-table.md) from your own PostgreSQL,
  with a secret of your own.
- [Events](../reference/events.md) describes every event in the stream.
- [Configuration](../reference/configuration.md) shows how the
  `my_orders` channel and its filter are defined.
