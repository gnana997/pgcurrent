# Set up PostgreSQL for pgcurrent

What a PostgreSQL server needs before pgcurrent can stream from it: logical
replication, a limit on the WAL pgcurrent's slot can hold, a role, a
publication, and the right replica identity on each table. It needs
PostgreSQL 15 or later. For a guided first run on a test table, see
[Stream your own table](../tutorials/your-own-table.md).

The examples stream a table `app.messages`; use your own schema and table
names.

## Turn on logical replication

```sql
ALTER SYSTEM SET wal_level = logical;
```

`wal_level` takes effect only after PostgreSQL restarts. Check it after the
restart with `SHOW wal_level;`. Until then, pgcurrent refuses to start:

```
check database: wal_level is "replica", and logical replication needs "logical": set wal_level = logical and restart PostgreSQL
```

Each running pgcurrent uses one replication slot and one WAL sender
process. The defaults, 10 of each (`max_replication_slots` and
`max_wal_senders`), are enough unless other replication uses most of them.

## Limit the WAL its slot can keep

pgcurrent's replication slot makes PostgreSQL keep every WAL file
pgcurrent has not yet read, including while pgcurrent is stopped, so that
it misses nothing when it starts again. Without a limit, a pgcurrent
stopped for long enough fills the server's disk. Set one:

```sql
ALTER SYSTEM SET max_slot_wal_keep_size = '10GB';
SELECT pg_reload_conf();
```

Without a limit, pgcurrent warns at startup:

```
max_slot_wal_keep_size is -1, so PostgreSQL keeps all WAL for the slot while pgcurrent is stopped or behind, until its disk is full: set a limit, as with ALTER SYSTEM SET max_slot_wal_keep_size = '10GB' and SELECT pg_reload_conf()
```

Choose a size the disk can spare, and that covers the longest pgcurrent may
be stopped: the WAL written in that time, at your busiest. Past the limit,
PostgreSQL invalidates the slot and frees the WAL, and pgcurrent refuses to
start:

```
slot "pgcurrent" was invalidated, because the server removed WAL it needed (see max_slot_wal_keep_size): drop it with SELECT pg_drop_replication_slot('pgcurrent') to start again from the present
```

Dropping the slot lets pgcurrent create a new one, from the present.
Changes made between the two are not delivered, and clients start over
with new snapshots.

## Create a role

pgcurrent connects as a role that can stream changes and read the
channels' tables:

```sql
CREATE ROLE pgcurrent WITH LOGIN REPLICATION PASSWORD 'choose-a-password';
GRANT USAGE ON SCHEMA app TO pgcurrent;
GRANT SELECT ON app.messages TO pgcurrent;
```

- `REPLICATION` lets it create its slot and stream changes. It does not
  need to be a superuser.
- `USAGE` on each schema and `SELECT` on each table let it read new
  clients' first rows. pgcurrent checks both at startup, and names the
  `GRANT` for anything missing. A table's owner can grant them.

pgcurrent holds one replication connection, and opens up to
`-snapshot-conns` (4 by default) more to read new clients' first rows: 5
connections at most, however many clients there are.

Let the role connect in `pg_hba.conf` as you would any other, with a line
for its database. Logical replication connections match lines for their
database; the `replication` keyword applies only to physical replication.

```
host    appdb    pgcurrent    10.0.0.0/8    scram-sha-256
```

## Create the publication

A publication lists the tables whose changes PostgreSQL streams. pgcurrent
uses the one named `pgcurrent`, or another named with `-publication`:

```sql
CREATE PUBLICATION pgcurrent FOR TABLE app.messages;
```

To create it, a role must own the tables and have `CREATE` on the
database; `FOR ALL TABLES` takes a superuser. Every channel's table must be
in it: pgcurrent checks this at startup.

To stream another table later, add it, define its channel, and restart
pgcurrent:

```sql
ALTER PUBLICATION pgcurrent ADD TABLE app.rooms;
```

A publication can list only some columns of a table, but with
`REPLICA IDENTITY FULL` it must list them all, or PostgreSQL refuses every
update and delete on the table. Choose a channel's columns in the
[configuration](../reference/configuration.md#channels) instead.

## Set each table's replica identity

The replica identity decides what PostgreSQL writes about a row's old
version when it is updated or deleted. The default, the primary key, is
enough for a channel without a filter, or with filters only on primary key
columns.

A channel with a filter on any other column needs every column of the old
row, to tell when an update moves a row into or out of a client's view:

```sql
ALTER TABLE app.messages REPLICA IDENTITY FULL;
```

`FULL` also writes the whole old row to the WAL on every update and
delete, so it adds WAL in proportion to row size. pgcurrent checks at
startup that each filtered channel's table has what it needs:
[Filters](../reference/configuration.md#filters) has the rules.

## Watch the slot

How far behind pgcurrent's slot is, and how much more WAL it may hold
before PostgreSQL invalidates it:

```sql
SELECT slot_name, active, wal_status,
       pg_size_pretty(pg_wal_lsn_diff(pg_current_wal_lsn(), confirmed_flush_lsn)) AS behind,
       pg_size_pretty(safe_wal_size) AS until_lost
FROM pg_replication_slots
WHERE slot_type = 'logical';
```

```
 slot_name | active | wal_status | behind  | until_lost
-----------+--------+------------+---------+------------
 pgcurrent | t      | reserved   | 0 bytes | 10 GB
```

While pgcurrent runs, `behind` stays small: it confirms each transaction
once it has passed it on. A `behind` that keeps growing while `active` is
`true` means pgcurrent is not keeping up; while `active` is `false`,
pgcurrent is stopped. `wal_status` turns from `reserved` to `extended` and
`unreserved` as the slot nears the limit, and to `lost` once it is
invalidated.

## Remove pgcurrent

A slot nobody streams from keeps WAL until the limit, so when you stop
using pgcurrent, or give an instance another `-slot`, drop the slot it no
longer uses:

```sql
SELECT pg_drop_replication_slot('pgcurrent');
DROP PUBLICATION pgcurrent;
DROP OWNED BY pgcurrent;  -- revokes its grants, so that the role can go
DROP ROLE pgcurrent;
```

Drop the slot only while no pgcurrent is streaming from it.
