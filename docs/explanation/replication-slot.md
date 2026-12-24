# The replication slot

pgcurrent streams from a replication slot (`pgcurrent` by default), which
it creates on its first run. The slot records how far pgcurrent got: when
pgcurrent stops, it records its final position, and when it starts again,
it continues from there, so changes made while it was stopped are delivered
too. Only one pgcurrent at a time can stream from a slot; give each
instance its own with `-slot`. A slot in use is often still held by the
previous run for a moment after it stopped, so pgcurrent waits up to 10
seconds for it before giving up.

If its connection to PostgreSQL is lost, or PostgreSQL restarts,
pgcurrent reconnects, waiting longer after each failed attempt, up to 30
seconds, and continues from the last transaction it sent: clients stay
connected, and miss nothing. A connection on which PostgreSQL stays silent
for 30 seconds, as when the network fails without closing it, counts as
lost.

If pgcurrent cannot be sure it continues the same history, it starts
over: when the server is another one or on another timeline, as after a
failover, or when the slot is gone or has moved past the last transaction
sent. It streams from the slot as it finds it, or a new one, and every
client starts over in its stream, with resets and a new snapshot. Changes
clients had that the new server lacks, as with asynchronous replication,
are gone from their rows, and changes committed while there was no slot
are in them. IDs from before do not resume.

While pgcurrent is stopped, PostgreSQL keeps all WAL written since, so that
pgcurrent can catch up. Set `max_slot_wal_keep_size` to bound it: past that
size, PostgreSQL invalidates the slot to free the disk, and pgcurrent
refuses to start until it is dropped. When you stop using pgcurrent, or
change its `-slot`, drop the slot it no longer uses, or it keeps WAL
forever:

```sql
SELECT pg_drop_replication_slot('pgcurrent');
```

With `-temporary-slot`, the slot is dropped when pgcurrent stops, and each
run starts from the present: it never keeps WAL while pgcurrent is stopped,
but clients start over after a restart.
