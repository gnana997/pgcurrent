# How it works

pgcurrent connects to PostgreSQL as a logical replication client using the
built-in `pgoutput` plugin and a publication (`pgcurrent` by default). It
receives committed changes in commit order and reports its progress back to
the server so that WAL can be recycled.

A transaction's position is confirmed to the server only once pgcurrent has
passed the transaction on. Writes to tables outside the publication produce
no output, but their WAL is still confirmed, so it does not accumulate on the
server.

A new client's first rows are read in a `REPEATABLE READ` transaction, on a
pool of at most `-snapshot-conns` connections, after locking the channels'
tables in `ACCESS SHARE` mode, as any read does: `TRUNCATE` does not keep
old rows for earlier snapshots, so it waits until the rows have been read;
other writes do not wait. Every row is read before the first is sent, and
the transaction ended, so a client that reads slowly holds neither a
connection nor the lock: memory holds its rows instead, at most
`-snapshot-max-rows` of each channel. Clients beyond the pool's size wait
their turn, so many connecting at once cannot overload the database.
Meanwhile, the changes the client would receive are held. The snapshot's
transaction IDs (`pg_current_snapshot()`) tell which of them the rows
already contain: those are skipped, and the rest are sent after the rows.
The WAL insert position, read after the snapshot is taken, bounds where
that check is needed, so it stays exact however long the client stays.

Clients that reconnect are served from the latest transactions, kept in
memory as they are streamed. Since PostgreSQL can stream a transaction
before new snapshots see it, a client that starts over also checks the kept
transactions against its snapshot, and receives those the snapshot does
not contain.

PostgreSQL formats column values according to the session's settings.
pgcurrent sets `DateStyle`, `IntervalStyle`, `TimeZone` and
`extra_float_digits` on its replication connection and on the connections
reading first rows, so values do not depend on server, database or role
defaults, and a row reads the same in a snapshot as in a change. Other
sessions are not affected.
