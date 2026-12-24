# Events

`GET /events?channels=orders,order_status` streams those channels as
[Server-Sent Events](https://html.spec.whatwg.org/multipage/server-sent-events.html):
first the rows the client may see, then every change to them, in commit
order. Without `channels`, the client receives every channel its
[claims](configuration.md#authentication) allow; an unknown channel name
is answered with `400 Bad Request`.

## The first rows

A stream starts with a `reset` event for each channel, then the channels'
current rows, in `snapshot` events of up to 500 rows each, ordered by
primary key. After the last one, a `snapshot-end` event for each channel
says its rows are complete:

```
id:
event: reset
data: {"channel":"my_orders"}

event: snapshot
data: {"channel":"my_orders","rows":[{"pk":{"id":"1"},"row":{"id":"1","item":"Keyboard","status":"shipped"}},{"pk":{"id":"2"},"row":{"id":"2","item":"USB-C hub","status":"delivered"}}]}

event: snapshot-end
data: {"channel":"my_orders"}

```

Each row has the same `pk` and `row` as an `insert` would, with the same
values. Changes follow without a gap and without repeats: each change is
either already in the rows or sent after them, never both. A client keeps
a map from key to row: it adds the snapshot's rows, then applies each
change.

The resets matter to a client that reconnects: whatever it holds, even
part of a snapshot, the new rows replace it. To a new client, they are
harmless. Their empty `id:` clears the client's last event ID, so that it
cannot [resume](#reconnecting) from an earlier stream's ID while it holds
only part of these rows.

### Too many rows

A client's first rows are held in memory until they are sent, so pgcurrent
reads at most `-snapshot-max-rows` rows of each channel for one client. A
client with more of a channel's rows is sent none: after the resets, a
`too-many-rows` event names the channel and the limit, and the stream ends.

```
event: too-many-rows
data: {"channel":"orders","limit":100000}

```

Reconnecting would only meet the same answer, so a client should stop,
with `close()`, and ask for fewer rows: other channels, or a filter that
narrows them (see [Filters](configuration.md#filters)). The event is not called `error`,
which `EventSource` also fires when the connection fails.

## Changes

Each change is one event, named after what happened:

```
id: 0/1D79C18:0.9472a584faa0b692
event: update
data: {"channel":"order_status","pk":{"id":"7"},"old_pk":{"id":"6"},"row":{"id":"7","status":"paid","updated_at":"2026-12-23T15:49:47.113051Z"},"commit_time":"2026-12-23T15:49:47.117139Z"}

```

| Event    | Sent when | Data |
|----------|-----------|------|
| `insert` | a row is inserted | `pk` and `row` |
| `update` | a row is updated | `pk` and `row`; `old_pk` if the key changed; `unchanged` if some columns were not sent |
| `delete` | a row is deleted | `pk` |
| `reset`  | the table is truncated: discard every row of the channel | nothing more |

Every change's data has:
- `channel`;
- `commit_time`, the time its transaction was committed.

`row` holds only the channel's columns. For an update, PostgreSQL does not
send a large (TOASTed) value that did not change, so `unchanged` names the
columns missing from `row`: keep their previous values. An `insert` always
has every column, even when it is an update that moved the row into the
client's filter. Values follow the
[data types](data-types.md) rules.

The event ID marks the client's place in the stream, for
[reconnecting](#reconnecting): treat it as opaque. A transaction's events
are sent together, in order; a change on a table with several requested
channels is sent once for each. In a browser:

```js
const events = new EventSource("http://127.0.0.1:8080/events?channels=order_status");
const rows = new Map(); // by channel and key
const keyOf = (channel, pk) => channel + " " + JSON.stringify(pk);

events.addEventListener("snapshot", (e) => {
  const { channel, rows: snapshot } = JSON.parse(e.data);
  for (const { pk, row } of snapshot) rows.set(keyOf(channel, pk), row);
});
events.addEventListener("snapshot-end", (e) => console.log(JSON.parse(e.data).channel, "ready"));
for (const name of ["insert", "update"]) {
  events.addEventListener(name, (e) => {
    const c = JSON.parse(e.data);
    const before = keyOf(c.channel, c.old_pk ?? c.pk); // where the row was
    const old = rows.get(before);
    rows.delete(before);
    rows.set(keyOf(c.channel, c.pk), c.unchanged ? { ...old, ...c.row } : c.row);
  });
}
events.addEventListener("delete", (e) => {
  const c = JSON.parse(e.data);
  rows.delete(keyOf(c.channel, c.pk));
});
events.addEventListener("reset", (e) => {
  const { channel } = JSON.parse(e.data);
  for (const key of rows.keys()) if (key.startsWith(channel + " ")) rows.delete(key);
});
```

Named events reach only listeners for their name, never `onmessage`.
[Keep a page's rows up to date](../how-to/browser-client.md) has a
complete client, which also handles truncates, new rows after a
reconnect, and refusals.

When a stream is quiet, a `: ping` comment is sent every 15 seconds so that
proxies keep the connection open; `EventSource` ignores comments.

A client that falls 64 transactions behind, because it reads more slowly
than changes arrive, catches up in the same stream: it receives the
transactions it missed, from those kept for [reconnecting](#reconnecting),
or, if it fell further behind than that, resets and new first rows. A
client that falls that far behind while its first rows are read, or that
receives more than 4,096 transactions meanwhile, cannot keep up: its stream
ends, and `EventSource` reconnects. So does one that takes more than 10
seconds to accept a write. When pgcurrent stops, every stream ends.

## Reconnecting

When a stream ends, `EventSource` reconnects by itself, sending the ID of
the last event it received in a `Last-Event-ID` header. If pgcurrent still
has every transaction since, the client resumes: the new stream has no
resets and no snapshot, only the changes the client missed, then the live
ones. Otherwise it starts over, with resets (without a `commit_time`,
unlike a truncate's) and a new snapshot. Either way the client ends up with
the current rows, without a change missed or applied twice.

pgcurrent keeps the latest `-resume-transactions` transactions, for at most
`-resume-window`. A client can resume only with the same channels and
filter values as before; a new token whose claims allow other values
starts over.

Clients also resume across a restart of pgcurrent: when it stops, it sends
each client the ID of its final position, and when it starts again, it
continues from that position in the [replication slot](../explanation/replication-slot.md),
so a client that reconnects receives what was committed in between. Clients
that connect while pgcurrent is starting wait until it is streaming. A
client never resumes across a [failover](../explanation/replication-slot.md): its ID
is of the history it was in, and in another it starts over.

Events carry an ID only once the client's rows are exactly those of a place
in the stream. Changes sent while a snapshot is being caught up with have
none, and a client that reconnects then starts over. When a client receives
no change for a while, an event with only an ID moves its place forward:

```
id: 0/1D7A2F0.9472a584faa0b692

```

`EventSource` takes the ID without dispatching an event.
