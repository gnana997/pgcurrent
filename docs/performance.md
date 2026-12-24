# Performance

How pgcurrent behaves as clients are added: latency, the load it puts on
PostgreSQL, and the CPU and memory it uses, measured with
[k6](https://k6.io) from 100 to 20,000 clients. Whether every client
receives exactly the rows it should, through restarts, failovers and slow
clients, is checked separately, by a property test (see
[Correctness](#correctness)).

In short, on one machine:

- **PostgreSQL connections stay at 5**: one replication connection and
  `-snapshot-conns` (4) for first rows, from 100 to 20,000 clients.
- **Per-user streams stay under 2 ms p99** from commit to browser, from
  100 to 20,000 clients. Routing 1,000 changes a second to the right one of 20,000
  clients takes pgcurrent about a quarter of one core.
- **Sending every change to every client** has a p99 of 12 ms at 1,000
  clients, 67 ms at 10,000 and 174 ms at 20,000.
- **No change was lost**: of 4.2 million events, every client received
  every change it should.
- **Each open stream takes about 54 KB** of memory.

All numbers are for the setup described [below](#setup), with its
[limits](#limits). Every run's raw results are in
[`performance/data`](performance/data), and the charts are drawn from them.

## Results

The runs stream one of two channels of a table of orders, one row per
transaction, written at a fixed rate:

- **all**: every client receives every row, at 2 rows a second: 40,000
  events a second at 20,000 clients.
- **mine**: each client receives only its own user's rows, at 1,000 rows a
  second spread over as many users as clients.

### Latency

![Latency from commit to browser by number of clients](performance/latency.svg)

Latency is from the transaction's commit time to the change's arrival in
the client. At many clients, the k6 process running them spends so long
reading 20,000 streams that its own delay dominates what it measures (the
gray line). So, alongside it, a second k6 process runs 10 more clients
whose latency is pgcurrent's alone. These **probe** clients give the
latency of all. For mine, the k6 process is not busy (1,000 events a
second in all), and the latency is of every client.

![Histogram of latency from commit to browser](performance/histogram.svg)

At 20,000 clients on all, the probe clients received most changes within
20 to 100 ms. A change written to 20,000 streams at once arrives in some
later than in others: the 40 µs or so of CPU each delivery takes,
multiplied by 20,000, spreads over the machine's cores.

### PostgreSQL

![PostgreSQL connections by number of clients](performance/db-connections.svg)

Clients share one replication stream. The first rows of new clients are
read on a pool of at most `-snapshot-conns` connections, so the number of
connections does not grow with the number of clients, nor does the load of
reading first rows when many connect at once:

![Streams open and PostgreSQL connections over time while clients connect](performance/connect.svg)

All 20,010 clients connected within two seconds. The table was empty at
the start of each run, so their first rows were quick to read.

### CPU and memory

![pgcurrent's CPU use by number of clients](performance/cpu.svg)

For all, CPU grows with the number of events sent: 40,000 a second at
20,000 clients, at about 40 µs each. For mine, pgcurrent finds a change's
clients by its filter value rather than checking each client, so CPU
barely grows with the number of clients.

![pgcurrent's memory by number of clients](performance/memory.svg)

Memory grows with the number of open streams, about 54 KB each, whichever
the channel.

### Numbers

All, 2 rows a second (probe clients' latency):

| Clients | p50 | p95 | p99 | PostgreSQL connections | Memory | CPU (of one core) |
|--------:|----:|----:|----:|-----:|-------:|-----:|
| 100     | 2.5 ms | 3.7 ms | 5.7 ms | 5 | 27 MB | 1% |
| 1,000   | 5.4 ms | 8.3 ms | 12.4 ms | 5 | 77 MB | 8% |
| 5,000   | 12.7 ms | 30.2 ms | 65.7 ms | 5 | 288 MB | 35% |
| 10,000  | 21.4 ms | 50.0 ms | 66.6 ms | 5 | 553 MB | 65% |
| 20,000  | 43.2 ms | 128.6 ms | 173.6 ms | 5 | 1,069 MB | 155% |

Mine, 1,000 rows a second (every client's latency):

| Clients | p95 | p99 | PostgreSQL connections | Memory | CPU (of one core) |
|--------:|----:|----:|-----:|-------:|-----:|
| 100     | 0.5 ms | 0.9 ms | 5 | 66 MB | 21% |
| 1,000   | 0.5 ms | 0.9 ms | 5 | 114 MB | 21% |
| 5,000   | 0.5 ms | 0.9 ms | 5 | 323 MB | 22% |
| 10,000  | 0.5 ms | 1.0 ms | 5 | 558 MB | 24% |
| 20,000  | 0.6 ms | 1.7 ms | 5 | 1,022 MB | 28% |

k6 reads the time in whole milliseconds, so latencies near 1 ms are
approximate. Each run's `results.csv` has more columns, among them the
busy k6's own latency and resources and the replication slot's lag.

## Setup

Everything ran on one machine:

| | |
|---|---|
| CPU | AMD Ryzen AI 9 HX 370, 24 threads |
| Memory | 29 GB |
| OS | Linux 7.0 |
| PostgreSQL | 17.12, the development database's ([`compose.yaml`](../compose.yaml)) |
| pgcurrent | default flags, with the channels in [`loadtest/pgcurrent.yaml`](../loadtest/pgcurrent.yaml) and a temporary slot |
| Load | k6 v2.4.0 with [xk6-sse](https://github.com/phymbert/xk6-sse), and pgbench writing at a fixed rate |

Each step starts pgcurrent afresh on an empty table, opens all of its
clients, then writes for 60 seconds once every client is streaming, and
ends 5 seconds after the last write. A client is a k6 virtual user with
one stream and a token of its own. The resources of pgcurrent and k6, and
pgcurrent's connections to PostgreSQL, are sampled every second.

## Limits

- **One machine.** k6, pgcurrent and PostgreSQL shared its cores, and
  connections went over loopback: there was no network latency, and the
  kernel's work for both ends of each connection counts in pgcurrent's
  CPU.
- **20,000 clients.** Each k6 virtual user takes about 0.5 MB, so k6, not
  pgcurrent, set the most clients one machine could run.
- **Small changes.** Each transaction inserts one row of five columns.
  Larger rows and transactions, updates and deletes, several channels per
  client, and TLS are not covered.
- **Empty tables.** Clients connected to an empty table, so reading first
  rows was quick. How long many clients take to connect to large tables
  depends on their size and on `-snapshot-conns`.

## Correctness

The load tests count every change each client receives. That every client
receives exactly the right changes, in every circumstance, is what
`make handoff-test` checks. It generates random histories: writers commit,
hold transactions open while clients read their first rows and roll them
back, move rows between users, change keys and truncate; clients connect,
fall behind, and reconnect as browsers do; pgcurrent stops, cleanly or as if
it crashed, and starts again from its slot; its replication connection is
lost; and the database's history changes under it, as in a failover. After
each history, every client must have exactly the rows it may see, and no
event may have repeated or skipped a change.

One run of 10,000 histories (about 5 minutes) covered:

| | |
|---|---|
| Clients reconnecting with an event ID | 2,654 resumed, 180 started over |
| pgcurrent stopped | 656 times |
| pgcurrent crashed | 641 times |
| Replication connection lost | 1,825 times |
| Database history changed | 363 times |
| Clients that fell behind | 1,257 caught up, 324 started over, 77 had their stream ended |

All 10,000 histories passed.

## Running the tests

The load tests run against the development database, and need Go, Docker
and [xk6](https://github.com/grafana/xk6) (`go install
go.k6.io/xk6/cmd/xk6@latest`) to build k6 with the SSE extension:

```bash
make db-up
CLIENTS="100 1000 5000 10000 20000" CHANNEL=all  RATE=2    OUT=docs/performance/data/all  ./loadtest/run.sh
CLIENTS="100 1000 5000 10000 20000" CHANNEL=mine RATE=1000 OUT=docs/performance/data/mine ./loadtest/run.sh
make charts
```

The two runs take about 25 minutes. [`loadtest/run.sh`](../loadtest/run.sh)
describes its settings; `make loadtest` runs it with smaller defaults. It
works on its own table and publication, `loadtest_orders` and
`pgcurrent_loadtest`, and drops them when it ends. For results that mean
something, close other busy programs first: everything shares the
machine's cores.
