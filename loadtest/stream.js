// k6 script: each virtual user is one client, which opens a stream of one
// channel and keeps it open until the test ends, recording how long after
// its commit each change arrives. Run it with loadtest/run.sh, which builds
// k6 with the SSE extension and starts what it streams from.
//
// Environment:
//   PGCURRENT_URL         pgcurrent's base URL (default http://127.0.0.1:8090)
//   PGCURRENT_JWT_SECRET  the HS256 secret pgcurrent verifies tokens with
//   CHANNEL               the channel to stream (default all)
//   CLIENTS               clients, one stream each (default 100)
//   USERS                 users the clients are spread over, in turn (default CLIENTS)
//   DURATION              how long the streams stay open (default 60s)

import sse from "k6/x/sse";
import crypto from "k6/crypto";
import encoding from "k6/encoding";
import exec from "k6/execution";
import { Counter, Trend } from "k6/metrics";

const base = (__ENV.PGCURRENT_URL || "http://127.0.0.1:8090").replace(/\/$/, "");
const secret = __ENV.PGCURRENT_JWT_SECRET;
const channel = __ENV.CHANNEL || "all";
const clients = parseInt(__ENV.CLIENTS || "100", 10);
const users = parseInt(__ENV.USERS || String(clients), 10);

if (!secret) {
  throw new Error("PGCURRENT_JWT_SECRET is not set");
}

export const options = {
  scenarios: {
    streams: {
      executor: "constant-vus",
      vus: clients,
      duration: __ENV.DURATION || "60s",
      gracefulStop: "0s", // streams never end by themselves
    },
  },
  summaryTrendStats: ["avg", "min", "med", "p(90)", "p(95)", "p(99)", "max"],
  // One time series per metric, however many clients.
  systemTags: ["status", "error"],
};

// From a change's commit to its arrival, in milliseconds.
const latency = new Trend("change_latency", true);

// Changes counted by latency, for a histogram: latency_le_<bound>ms counts
// those above the bound before it and at most bound milliseconds late,
// latency_over counts the rest. One counter per change, in place of a
// count of all changes: their sum is the changes received.
const bounds = [1, 2, 5, 10, 20, 50, 100, 200, 500, 1000, 2000, 5000, 10000];
const buckets = bounds.map((b) => new Counter(`latency_le_${b}ms`));
buckets.push(new Counter("latency_over"));

function bucket(ms) {
  const i = bounds.findIndex((b) => ms <= b);
  return buckets[i < 0 ? bounds.length : i];
}
const snapshotRows = new Counter("snapshot_rows_received");
const streams = new Counter("streams_opened");
const ended = new Counter("streams_ended");

// token returns an HS256 JWT for user sub, valid for a day.
function token(sub) {
  const part = (v) => encoding.b64encode(JSON.stringify(v), "rawurl");
  const now = Math.floor(Date.now() / 1000);
  const unsigned = `${part({ alg: "HS256", typ: "JWT" })}.${part({ sub, iat: now, exp: now + 86400 })}`;
  const signature = crypto.hmac("sha256", secret, unsigned, "base64rawurl");
  return `${unsigned}.${signature}`;
}

// commitMillis returns a commit_time, as RFC 3339 with up to nanoseconds,
// in milliseconds since the epoch, keeping the fraction: Date.parse may
// drop digits after the milliseconds.
function commitMillis(text) {
  const m = /^(.+T\d\d:\d\d:\d\d)(\.\d+)?(Z|[+-]\d\d:\d\d)$/.exec(text);
  if (m === null) return NaN;
  return Date.parse(m[1] + m[3]) + (m[2] ? parseFloat("0" + m[2]) * 1000 : 0);
}

export default function () {
  const vu = exec.vu.idInTest; // from 1
  const sub = `user-${((vu - 1) % users) + 1}`;
  const url = `${base}/events?channels=${encodeURIComponent(channel)}`;

  sse.open(url, { headers: { Authorization: `Bearer ${token(sub)}` } }, (client) => {
    client.on("open", () => streams.add(1));
    client.on("event", (event) => {
      switch (event.name) {
        case "insert": {
          const ms = Date.now() - commitMillis(JSON.parse(event.data).commit_time);
          latency.add(ms);
          bucket(ms).add(1);
          break;
        }
        case "snapshot":
          snapshotRows.add(JSON.parse(event.data).rows.length);
          break;
      }
    });
    client.on("error", (e) => console.warn(`client ${vu}: ${e.error()}`));
  });
  ended.add(1); // only before the test ends: the stream ended, and the client reconnects
}
