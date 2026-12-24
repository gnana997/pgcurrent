# Keep a page's rows up to date

How to show live rows in a browser with `EventSource`, and no library: a
small module, `live.js`, that applies each event to the rows it holds,
and a page that renders them. It handles every event pgcurrent sends: new
rows after a reconnect, truncates, too many rows, and a refused token.
[Events](../reference/events.md) describes each one.

The page must be served from pgcurrent's origin, through a
[reverse proxy](reverse-proxy.md), with the token in a cookie: see
[Send the token from a browser](authentication.md#send-the-token-from-a-browser).

## The module

```js
// live keeps the rows of a pgcurrent stream up to date, and calls
// onChange(channel, rows) whenever a channel's rows change. rows is a Map
// from each row's primary key, as JSON, to the row.
export function live(url, { onChange, onStop }) {
  const rows = new Map(); // channel -> Map(key -> row)
  const pending = new Map(); // channel -> rows of a snapshot being received
  const keyOf = (pk) => JSON.stringify(pk);
  const changed = (channel) => onChange(channel, rows.get(channel) ?? new Map());
  const data = (e) => JSON.parse(e.data);

  const events = new EventSource(url);

  events.addEventListener("reset", (e) => {
    const { channel, commit_time } = data(e);
    if (commit_time) {
      // The table was truncated: no rows are left.
      rows.set(channel, new Map());
      changed(channel);
    } else {
      // New rows follow: collect them, and show them once complete.
      pending.set(channel, new Map());
    }
  });
  events.addEventListener("snapshot", (e) => {
    const { channel, rows: batch } = data(e);
    const next = pending.get(channel);
    for (const { pk, row } of batch) next.set(keyOf(pk), row);
  });
  events.addEventListener("snapshot-end", (e) => {
    const { channel } = data(e);
    rows.set(channel, pending.get(channel));
    pending.delete(channel);
    changed(channel);
  });

  const upsert = (e) => {
    const c = data(e);
    const table = rows.get(c.channel);
    const before = keyOf(c.old_pk ?? c.pk); // where the row was
    const old = table.get(before);
    table.delete(before);
    // unchanged lists columns PostgreSQL did not send: keep their values.
    table.set(keyOf(c.pk), c.unchanged ? { ...old, ...c.row } : c.row);
    changed(c.channel);
  };
  events.addEventListener("insert", upsert);
  events.addEventListener("update", upsert);
  events.addEventListener("delete", (e) => {
    const c = data(e);
    rows.get(c.channel).delete(keyOf(c.pk));
    changed(c.channel);
  });

  events.addEventListener("too-many-rows", (e) => {
    events.close(); // reconnecting would get the same answer
    onStop(`too many rows in ${data(e).channel}`);
  });
  events.addEventListener("error", () => {
    // While CONNECTING, EventSource reconnects by itself, and resumes.
    if (events.readyState === EventSource.CLOSED) onStop("refused: sign in again");
  });

  return events;
}
```

How it handles each event:

- **`reset` without a `commit_time`** starts a channel's rows over: on
  the first connection, and when a client that reconnects cannot resume.
  The new rows come in `snapshot` events, and `snapshot-end` says they
  are complete. The module collects them apart, and swaps them in at
  `snapshot-end`, so the page never shows an empty or half-filled list
  while they arrive.
- **`reset` with a `commit_time`** is a truncate: the channel has no
  rows left.
- **`insert` and `update`** both put the row at its key. An update that
  changed the key carries the old one in `old_pk`, and one that left out
  large unchanged values lists them in `unchanged`. A row that an update
  moves into a client's view arrives as an `insert`, with every column.
- **`delete`** removes the row, including when an update moves it out of
  the client's view.
- **`too-many-rows`** means the channel has more rows for this client
  than pgcurrent sends one client (`-snapshot-max-rows`). Reconnecting
  would get the same answer, so the module closes the stream.
- **`error`** fires each time the connection drops. `EventSource`
  reconnects by itself, sending the ID of the last event it received, and
  pgcurrent sends only the changes it missed. Only when pgcurrent refuses
  the reconnect, as for an expired token, does `EventSource` stop, in
  the `CLOSED` state.

Rows' values follow [Data types](../reference/data-types.md): `bigint` and
`numeric` values, keys among them, are strings, so convert them to sort or
compare them as numbers, with `BigInt` for `bigint`s beyond 2^53.

## The page

A list of a chat room's messages, from a channel `room` filtered by a
`room` parameter:

```html
<!doctype html>
<meta charset="utf-8">
<title>#general</title>
<p id="status">Connecting…</p>
<ul id="messages"></ul>
<script type="module">
  import { live } from "./live.js";

  const list = document.getElementById("messages");
  const status = document.getElementById("status");

  live("/events?channels=room&room=general", {
    onChange(channel, rows) {
      status.textContent = "Live";
      const sorted = [...rows.values()].sort((a, b) => Number(a.id) - Number(b.id));
      list.replaceChildren(...sorted.map((m) => {
        const li = document.createElement("li");
        li.textContent = m.body;
        return li;
      }));
    },
    onStop(reason) {
      status.textContent = "Stopped: " + reason;
    },
  });
</script>
```

The page renders the whole list on each change, which suits a few
hundred rows. For more, change the module to pass the key of the row that
changed to `onChange`, and update only that row.

## Several channels

Request several channels in one stream, `/events?channels=orders,stores`,
rather than one stream each: browsers open at most six HTTP/1.1
connections to a site, shared by all its tabs, and each stream holds one.
Over HTTP/2, which the [reverse proxy](reverse-proxy.md) serves, the
limit does not apply. `onChange` receives the channel's name, so one
module serves them all.

## Stop and start again

To change channels or filter values, close the stream and open a new one:

```js
let events = live(url, handlers);
// later
events.close();
events = live(newUrl, handlers);
```

A new stream starts with new rows. To start again after a refused token,
see [Keep long streams signed in](authentication.md#keep-long-streams-signed-in).
