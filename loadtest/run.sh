#!/usr/bin/env bash
# Load test pgcurrent against the development database: for each number of
# clients, stream one channel to that many k6 clients, write rows at a
# fixed rate with pgbench, and record latency, delivery, and the resources
# pgcurrent, k6 and Postgres used. Each step starts from an empty table and
# a new pgcurrent.
#
# Usage: make loadtest  (or loadtest/run.sh), configured by the environment:
#   CLIENTS   numbers of clients, one step each (default "100 1000")
#   CHANNEL   all: every client receives every row; mine: each client
#             receives only its own user's rows (default all)
#   RATE      rows written per second (default 10)
#   MEASURE   seconds of writes per step (default 60)
#   PROBE     clients in a second, lightly loaded k6 (default 10; 0 for
#             none): the latency they see is pgcurrent's, where the main
#             k6's, at many clients, is also its own delay in reading
#   OUT       directory for results (default loadtest/results/<time>)
#
# It needs Docker Compose's postgres service running (make db-up), Go, and
# xk6 (go install go.k6.io/xk6/cmd/xk6@latest), and it builds bin/pgcurrent
# and bin/k6. Results: one line per step in $OUT/results.csv, and each
# step's k6 summary, samples and logs beside it.
set -euo pipefail
cd "$(dirname "$0")/.."

CLIENTS=${CLIENTS:-"100 1000"}
CHANNEL=${CHANNEL:-all}
RATE=${RATE:-10}
MEASURE=${MEASURE:-60}
PROBE=${PROBE:-10}
OUT=${OUT:-loadtest/results/$(date +%Y%m%d-%H%M%S)}
ADDR=127.0.0.1:8090
K6_VERSION=v2.4.0
XK6_SSE=github.com/phymbert/xk6-sse@v0.2.1
export PGCURRENT_JWT_SECRET=${PGCURRENT_JWT_SECRET:-pgcurrent-development-secret-not-for-production}

case $CHANNEL in all | mine) ;; *) echo "CHANNEL must be all or mine" >&2; exit 2 ;; esac

psql() { docker compose exec -T postgres psql -U postgres -d app -qAtX -v ON_ERROR_STOP=1 "$@"; }

# rss_cpu PID: resident memory in MB and CPU seconds used so far.
rss_cpu() {
  awk -v tck="$(getconf CLK_TCK)" '
    FILENAME ~ /status$/ && $1 == "VmRSS:" { rss = $2 / 1024 }
    FILENAME ~ /stat$/ { sub(/.*\) /, ""); split($0, f, " "); cpu = (f[12] + f[13]) / tck }
    END { printf "%.0f %.2f\n", rss, cpu }' "/proc/$1/status" "/proc/$1/stat" 2>/dev/null || echo "0 0"
}

# sample PGCURRENT K6 FILE: once a second until stopped, the resources in use.
sample() {
  echo "time,pgcurrent_mb,pgcurrent_cpu_s,k6_mb,k6_cpu_s,streams,db_connections,slot_lag_bytes" >"$3"
  while :; do
    local db
    db=$(psql -F, -c "SELECT (SELECT count(*) FROM pg_stat_activity WHERE usename = 'pgcurrent'),
      (SELECT coalesce(max(pg_current_wal_lsn() - confirmed_flush_lsn), 0) FROM pg_replication_slots WHERE slot_name = 'pgcurrent_loadtest')" 2>/dev/null || echo ",")
    echo "$(date +%s),$(rss_cpu "$1" | tr ' ' ,),$(rss_cpu "$2" | tr ' ' ,),$(streams),$db" >>"$3"
    sleep 1
  done
}

# streams: the connections open to pgcurrent.
streams() { ss -Htn state established "( sport = :${ADDR##*:} )" | wc -l; }

# metric NAME FIELD [SUMMARY]: a value from a k6 summary of the current
# step, the main k6's by default.
metric() { jq -r --arg m "$1" --arg f "$2" '.metrics[$m][$f] // 0 | . * 10 | round / 10' "${3:-$dir/k6-summary.json}"; }

# histogram: the current step's changes by latency, from its k6 summary, as
# lines of the bucket's upper bound in milliseconds ("inf" for the last)
# and its count.
histogram() {
  jq -r '.metrics | to_entries[] | select(.key | startswith("latency_"))
    | [(.key | ltrimstr("latency_le_") | rtrimstr("ms") | sub("latency_over"; "inf")), .value.count] | @csv' \
    "$dir/k6-summary.json" | tr -d '"' | sort -t, -k1,1g
}

# environment: what the results depend on, for publishing beside them.
environment() {
  echo "date: $(date -u +%Y-%m-%dT%H:%M:%SZ)"
  echo "cpu: $(lscpu | sed -n 's/^Model name: *//p'), $(nproc) threads"
  echo "memory: $(free -g | awk '/^Mem:/ { print $2 }') GB"
  echo "os: $(uname -sr)"
  echo "postgres: $(psql -c 'SHOW server_version')"
  echo "pgcurrent: $(git describe --always --dirty 2>/dev/null || echo unknown)"
  echo "$(go version)"
  echo "k6: $(bin/k6 version | head -1)"
  echo "settings: CHANNEL=$CHANNEL RATE=$RATE MEASURE=$MEASURE PROBE=$PROBE CLIENTS=\"$CLIENTS\""
}

# summarize FILE NAME OP: the max, or the mean, of a samples column.
summarize() {
  awk -F, -v name="$2" -v op="$3" '
    NR == 1 { for (i = 1; i <= NF; i++) if ($i == name) c = i; next }
    $c != "" { n++; s += $c; if ($c > m) m = $c }
    END { if (op == "max") printf "%.0f", m; else printf "%.0f", (n ? s / n : 0) }' "$1"
}

# cpu_pct FILE NAME: CPU used over a samples file, from a column of CPU
# seconds, as a share of one core.
cpu_pct() {
  awk -F, -v name="$2" '
    NR == 1 { for (i = 1; i <= NF; i++) if ($i == name) c = i; next }
    NR == 2 { t0 = $1; c0 = $c }
    { t = $1; cpu = $c }
    END { printf "%.0f", (t > t0 ? 100 * (cpu - c0) / (t - t0) : 0) }' "$1"
}

# probe_latency: the probe's p50, p95, p99 and max, or nothing without one.
probe_latency() {
  [ "$PROBE" -gt 0 ] || { echo ",,,"; return; }
  local f=$dir/probe-summary.json
  echo "$(metric change_latency med "$f"),$(metric change_latency 'p(95)' "$f"),$(metric change_latency 'p(99)' "$f"),$(metric change_latency max "$f")"
}

pids=()
cleanup() {
  for p in "${pids[@]}"; do kill "$p" 2>/dev/null || true; done
  wait 2>/dev/null || true
  psql -f - <loadtest/drop.sql >/dev/null 2>&1 || true
}
trap cleanup EXIT

go build -o bin/pgcurrent ./cmd/pgcurrent
if ! bin/k6 version 2>/dev/null | grep -q "$K6_VERSION"; then
  xk6 build "$K6_VERSION" --with "$XK6_SSE" --output bin/k6
fi
mkdir -p "$OUT"
environment >"$OUT/env.txt"
echo "clients,channel,rate,rows,expected,received,p50_ms,p95_ms,p99_ms,max_ms,streams_ended,db_connections,slot_lag_max_kb,pgcurrent_mb,pgcurrent_cpu_pct,k6_mb,k6_cpu_pct,probe_p50_ms,probe_p95_ms,probe_p99_ms,probe_max_ms" >"$OUT/results.csv"

for clients in $CLIENTS; do
  dir="$OUT/$CHANNEL-$clients"
  mkdir -p "$dir"
  echo "== $clients clients on $CHANNEL, $RATE rows/s for ${MEASURE}s"

  psql -f - <loadtest/drop.sql >/dev/null 2>&1
  psql -f - <loadtest/schema.sql >/dev/null

  bin/pgcurrent -config loadtest/pgcurrent.yaml -addr "$ADDR" -publication pgcurrent_loadtest \
    -slot pgcurrent_loadtest -temporary-slot >"$dir/pgcurrent.log" 2>&1 &
  pg=$!
  pids=("$pg")
  until grep -q "streaming started" "$dir/pgcurrent.log"; do
    kill -0 "$pg" 2>/dev/null || { cat "$dir/pgcurrent.log" >&2; exit 1; }
    sleep 0.2
  done

  # The probe connects first: its clients are users 1 to PROBE, as are
  # the main k6's first.
  if [ "$PROBE" -gt 0 ]; then
    bin/k6 run -q --summary-export "$dir/probe-summary.json" \
      -e PGCURRENT_URL="http://$ADDR" -e CHANNEL="$CHANNEL" -e CLIENTS="$PROBE" -e DURATION=24h \
      loadtest/stream.js >"$dir/probe.log" 2>&1 &
    probe=$!
    pids+=("$probe")
  fi

  # Spread over several source addresses: one has about 28,000 ports for
  # connections to one address and port, some still held by the last step.
  ips=$(((clients + 9999) / 10000))
  bin/k6 run -q --summary-export "$dir/k6-summary.json" --local-ips "127.0.0.1-127.0.0.$ips" \
    -e PGCURRENT_URL="http://$ADDR" -e CHANNEL="$CHANNEL" -e CLIENTS="$clients" -e DURATION=24h \
    loadtest/stream.js >"$dir/k6.log" 2>&1 &
  k6=$!
  pids+=("$k6")
  sample "$pg" "$k6" "$dir/samples.csv" &
  sampler=$!
  pids+=("$sampler")

  # Write only once every client is streaming: a row read in a client's
  # first rows is not a change, and is not counted.
  deadline=$((SECONDS + 300))
  until [ "$(streams)" -ge $((clients + PROBE)) ]; do
    [ $SECONDS -lt $deadline ] || { echo "only $(streams) of $((clients + PROBE)) clients connected" >&2; exit 1; }
    sleep 1
  done
  sleep 2
  start=$(date +%s)

  docker compose exec -T postgres pgbench -U postgres -d app -n -f /dev/stdin -D users="$clients" \
    --rate "$RATE" -T "$MEASURE" -c 4 -j 2 <loadtest/writes.sql >"$dir/pgbench.log" 2>&1
  # Let the last rows arrive, then end the run as at a deadline.
  sleep 5
  end=$(date +%s)
  kill -INT "$k6" ${probe:+"$probe"}
  wait "$k6" ${probe:+"$probe"} || true
  kill "$sampler" "$pg" 2>/dev/null || true
  wait 2>/dev/null || true
  pids=()

  rows=$(psql -c "SELECT count(*) FROM loadtest_orders")
  if [ "$CHANNEL" = all ]; then expected=$((rows * clients)); else expected=$rows; fi
  # Resources while rows were written: CPU as a share of one core.
  awk -F, -v s="$start" -v e="$end" 'NR == 1 || ($1 >= s && $1 <= e)' "$dir/samples.csv" >"$dir/measured.csv"

  histogram >"$dir/histogram.csv"
  received=$(awk -F, '{ n += $2 } END { print n + 0 }' "$dir/histogram.csv")

  echo "$clients,$CHANNEL,$RATE,$rows,$expected,$received\
,$(metric change_latency med),$(metric change_latency 'p(95)'),$(metric change_latency 'p(99)'),$(metric change_latency max)\
,$(metric streams_ended count),$(summarize "$dir/measured.csv" db_connections max)\
,$(($(summarize "$dir/measured.csv" slot_lag_bytes max) / 1024)),$(summarize "$dir/measured.csv" pgcurrent_mb max)\
,$(cpu_pct "$dir/measured.csv" pgcurrent_cpu_s),$(summarize "$dir/measured.csv" k6_mb max),$(cpu_pct "$dir/measured.csv" k6_cpu_s)\
,$(probe_latency)" \
    | tee -a "$OUT/results.csv"
done

column -ts, "$OUT/results.csv"
