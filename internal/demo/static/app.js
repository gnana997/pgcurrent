// Shows the rows a stream starts with, then the changes streamed from
// ./events as they arrive, grouped by transaction, newest first. The rows
// arrive in snapshot events, ended by a snapshot-end event for each channel.
// Each change is an event named after its operation, with an ID of the
// transaction's LSN and the change's index in it: events with the same LSN
// belong to the same transaction.
//
// Row values are data from the database: they are only ever inserted as
// text, never as HTML.
"use strict";

const MAX_SHOWN = 200; // older transactions are removed from the page
const MAX_HELD = 500; // transactions kept while paused
const MAX_VALUE = 160; // longer values are cut, with the full value on hover
const MAX_SNAPSHOT_ROWS = 100; // rows shown of the rows a stream starts with

const statusEl = document.getElementById("status");
const countEl = document.getElementById("count");
const filterEl = document.getElementById("filter");
const pauseEl = document.getElementById("pause");
const clearEl = document.getElementById("clear");
const listEl = document.getElementById("transactions");
const emptyEl = document.getElementById("empty");
const noMatchEl = document.getElementById("no-match");

let received = 0;
let paused = false;
let held = [];

function el(tag, className, text) {
  const node = document.createElement(tag);
  if (className) node.className = className;
  if (text !== undefined) node.textContent = text;
  return node;
}

// keepNumberText is a JSON.parse reviver that keeps a number's text when a
// JavaScript number cannot hold it exactly: integers beyond 2^53 and
// decimals like 1.10 keep the digits the server sent. Browsers without
// JSON.rawJSON show the nearest JavaScript number instead.
function keepNumberText(key, value, context) {
  if (typeof value === "number" && context && String(value) !== context.source) {
    return JSON.rawJSON(context.source);
  }
  return value;
}
const reviver = typeof JSON.rawJSON === "function" ? keepNumberText : undefined;

// A value's display text and kind. Strings are shown as they are, so that a
// string "null" and SQL NULL stay distinguishable by style.
function display(value) {
  if (value === null) return { text: "null", kind: "null" };
  if (typeof value === "string") return { text: value, kind: "string" };
  return { text: JSON.stringify(value), kind: "json" };
}

function renderValues(row) {
  const dl = el("dl", "values");
  for (const [name, value] of Object.entries(row)) {
    const { text, kind } = display(value);
    const pair = el("div");
    const dd = el("dd", kind, text.length > MAX_VALUE ? text.slice(0, MAX_VALUE) + "…" : text);
    if (text.length > MAX_VALUE) dd.title = text;
    pair.append(el("dt", "", name), dd);
    dl.append(pair);
  }
  return dl;
}

// keyText returns a primary key as text: "id 7", or "org 3, id 7".
function keyText(key) {
  return Object.entries(key)
    .map(([name, value]) => name + " " + display(value).text)
    .join(", ");
}

function renderChange(change) {
  const li = el("li", "event op-" + change.op);
  li.dataset.match = change.channel.toLowerCase();

  const head = el("div", "event-head");
  head.append(el("span", "op", change.op), el("span", "channel", change.channel));
  if (change.pk) head.append(el("span", "key", keyText(change.pk)));
  li.append(head);

  if (change.row) li.append(renderValues(change.row));
  if (change.old_pk) {
    const before = el("div", "before");
    before.append(el("span", "", "key before"), renderValues(change.old_pk));
    li.append(before);
  }
  if (change.unchanged && change.unchanged.length > 0) {
    li.append(el("p", "note", "Not sent because unchanged: " + change.unchanged.join(", ")));
  }
  if (change.op === "reset") {
    // A truncate has a commit time; a reset that starts a stream does not.
    const note = change.commit_time === undefined
      ? "Reconnected: the rows that follow replace the channel's rows."
      : "The table was truncated: every row is gone.";
    li.append(el("p", "note", note));
  }
  return li;
}

function formatTime(iso) {
  const date = new Date(iso);
  if (Number.isNaN(date.getTime())) return iso;
  const time = date.toLocaleTimeString([], { hour: "2-digit", minute: "2-digit", second: "2-digit", hour12: false });
  return time + "." + String(date.getMilliseconds()).padStart(3, "0");
}

// headText describes a transaction's changes, or the rows of a snapshot.
function headText(tx) {
  if (!tx.snapshot) return tx.changes.length === 1 ? "1 change" : tx.changes.length + " changes";
  const rows = tx.rows === 1 ? "1 row" : tx.rows + " rows";
  return tx.rows > MAX_SNAPSHOT_ROWS ? rows + ", the first " + MAX_SNAPSHOT_ROWS + " shown" : rows;
}

// renderTransaction returns tx's article, and keeps it on tx so that changes
// arriving later can be added to it.
function renderTransaction(tx) {
  const article = el("article", "tx");

  const where = el("div", "where");
  const time = el("time", "", formatTime(tx.commitTime));
  time.dateTime = tx.commitTime;
  time.title = tx.commitTime;
  where.append(el("span", "lsn", tx.lsn), time);

  const flow = el("div", "flow");
  const head = el("p", "tx-head");
  head.append(el("span", "", headText(tx)));
  const events = el("ol", "events");
  for (const change of tx.changes) events.append(renderChange(change));
  flow.append(head, events);

  article.append(where, flow);
  tx.article = article;
  return article;
}

// addChange adds a change to its transaction's article, already on the page.
function addChange(tx, change) {
  tx.article.querySelector(".events").append(renderChange(change));
  tx.article.querySelector(".tx-head span").textContent = headText(tx);
  applyFilter(tx.article);
  updateNoMatch();
}

// Hides the changes, and the transactions left with none, whose channel
// does not contain the filter text.
function applyFilter(article) {
  const filter = filterEl.value.trim().toLowerCase();
  let shown = 0;
  for (const li of article.querySelectorAll(".event")) {
    li.hidden = filter !== "" && !li.dataset.match.includes(filter);
    if (!li.hidden) shown++;
  }
  article.hidden = shown === 0;
}

// Says so when transactions are shown but the filter hides all of them.
function updateNoMatch() {
  const anyShown = Array.from(listEl.children).some((article) => !article.hidden);
  noMatchEl.hidden = listEl.childElementCount === 0 || anyShown;
}

function show(tx) {
  const article = renderTransaction(tx);
  applyFilter(article);
  article.classList.add("arrived");
  article.addEventListener("animationend", () => article.classList.remove("arrived"), { once: true });
  listEl.prepend(article);
  while (listEl.childElementCount > MAX_SHOWN) listEl.lastElementChild.remove();
  emptyEl.hidden = true;
  updateNoMatch();
}

function updateCount() {
  countEl.textContent = received === 1 ? "1 transaction" : received + " transactions";
}

function updatePause() {
  pauseEl.setAttribute("aria-pressed", String(paused));
  if (!paused) pauseEl.textContent = "Pause";
  else if (held.length === 0) pauseEl.textContent = "Resume";
  else pauseEl.textContent = "Resume (" + held.length + " waiting)";
}

function setStatus(state, text) {
  statusEl.dataset.state = state;
  statusEl.textContent = text;
}

// The cookie pgcurrent reads a browser's token from, unless its
// configuration names another.
const TOKEN_COOKIE = "pgcurrent_token";

// signIn stores a token given in the page's URL fragment, as in
// /#token=eyJ..., in the token cookie, then removes it from the address
// bar. Browsers never send the fragment to servers, so the token stays out
// of their logs.
function signIn() {
  const token = new URLSearchParams(location.hash.slice(1)).get("token");
  if (!token || !/^[\w-]+\.[\w-]+\.[\w-]+$/.test(token)) return;
  let cookie = TOKEN_COOKIE + "=" + token + "; Path=/; SameSite=Strict";
  if (location.protocol === "https:") cookie += "; Secure";
  document.cookie = cookie;
  history.replaceState(null, "", location.pathname + location.search);
}

// signedInAs returns the subject of the token in the cookie, to show who is
// signed in. It does not verify the token: the server does.
function signedInAs() {
  const prefix = TOKEN_COOKIE + "=";
  const cookie = document.cookie.split("; ").find((c) => c.startsWith(prefix));
  if (!cookie) return null;
  try {
    const payload = cookie.slice(prefix.length).split(".")[1].replace(/-/g, "+").replace(/_/g, "/");
    // atob returns one character per byte; the payload is UTF-8.
    const bytes = Uint8Array.from(atob(payload), (c) => c.charCodeAt(0));
    const sub = JSON.parse(new TextDecoder().decode(bytes)).sub;
    return typeof sub === "string" ? sub : null;
  } catch {
    return null;
  }
}

// signOut removes the token cookie and starts again, signed out.
function signOut() {
  document.cookie = TOKEN_COOKIE + "=; Path=/; Max-Age=0; SameSite=Strict";
  location.reload();
}

// Names offered on the sign-in panel: the users of the development data.
const SIGN_IN_NAMES = ["alice", "bob", "carol"];

// signInOffered reports whether the server signs browsers in, as it does
// only with the published development secret.
async function signInOffered() {
  try {
    return (await fetch("sign-in", { cache: "no-store" })).status === 204;
  } catch {
    return false;
  }
}

// signInAs asks the server to sign this browser in as sub: it sets the
// token cookie, and the page starts again.
async function signInAs(sub) {
  const errorEl = document.getElementById("sign-in-error");
  errorEl.hidden = true;
  let response;
  try {
    response = await fetch("sign-in", { method: "POST", body: new URLSearchParams({ sub }) });
  } catch {
    response = null;
  }
  if (response !== null && response.ok) {
    location.reload();
    return;
  }
  errorEl.textContent = response === null
    ? "Could not reach the server to sign in."
    : "Could not sign in: " + (await response.text()).trim();
  errorEl.hidden = false;
}

function showSignIn() {
  const whoEl = document.getElementById("who");
  for (const name of SIGN_IN_NAMES) {
    const button = el("button", "", "Sign in as " + name);
    button.type = "button";
    button.addEventListener("click", () => signInAs(name));
    whoEl.append(button);
  }
  document.getElementById("sign-in-form").addEventListener("submit", (event) => {
    event.preventDefault();
    signInAs(new FormData(event.target).get("sub").trim());
  });
  emptyEl.hidden = true;
  document.getElementById("sign-in").hidden = false;
}

signIn();
const user = signedInAs();
if (user !== null) {
  const userEl = document.getElementById("user");
  const signOutEl = el("button", "sign-out", "Sign out");
  signOutEl.type = "button";
  signOutEl.addEventListener("click", signOut);
  userEl.append("Signed in as ", el("strong", "", user), signOutEl);
  userEl.hidden = false;
}

// With the development secret, a browser not yet signed in is offered to.
let canSignIn = false;
const offered = signInOffered().then((ok) => {
  canSignIn = ok;
  if (ok && user === null) showSignIn();
});

// The page's own query, such as ?channels=my_orders, chooses the channels.
const source = new EventSource("events" + location.search);

let opened = 0; // streams opened, counting reconnects

// A stream that resumes sends only the changes missed: it is live at once.
// One that starts over begins with resets, then rows.
source.onopen = () => {
  opened++;
  setStatus("live", "Live");
};

source.onerror = async () => {
  if (source.readyState === EventSource.CLOSED) {
    await offered;
    if (user === null && canSignIn) {
      setStatus("closed", "Not signed in");
    } else if (user === null) {
      setStatus("closed", "Disconnected. The server stopped or refused the stream: if it needs a token, open this page with a link that carries one, ending in #token=…");
    } else {
      setStatus("closed", "Disconnected. The server stopped or refused the stream: reload to reconnect, or sign in again if your token expired.");
    }
  } else {
    setStatus("reconnecting", "Reconnecting");
  }
};

// The newest transaction: { lsn, commitTime, changes, article }. Its article
// is null until it is shown.
let current = null;

// The rows the stream starts with, while they arrive, shown like a
// transaction: { snapshot: true, lsn, commitTime, changes, rows, article }.
let snapshot = null;

function parse(message) {
  try {
    return JSON.parse(message.data, reviver);
  } catch {
    return null;
  }
}

// add adds change to group, a transaction or the snapshot, and shows it,
// or holds a new group while paused.
function add(group, change, isNew) {
  if (isNew && paused) {
    held.push(group);
    if (held.length > MAX_HELD) held.shift();
  }
  group.changes.push(change);
  if (group.article !== null) addChange(group, change);
  else if (paused) updatePause();
  else show(group);
}

function addToSnapshot(change) {
  const isNew = snapshot === null;
  if (isNew) {
    const now = new Date().toISOString();
    snapshot = { snapshot: true, lsn: "snapshot", commitTime: now, changes: [], rows: 0, article: null };
    current = null;
  }
  if (change.op === "row" && ++snapshot.rows > MAX_SNAPSHOT_ROWS) {
    if (snapshot.article !== null) snapshot.article.querySelector(".tx-head span").textContent = headText(snapshot);
    return;
  }
  add(snapshot, change, isNew);
}

function receive(message) {
  const change = parse(message);
  if (change === null) return;
  change.op = message.type;
  if (change.op === "reset" && change.commit_time === undefined) {
    // Every stream that starts over begins with these; only after a
    // reconnect is there anything to replace.
    setStatus("connecting", "Loading rows");
    if (opened > 1) addToSnapshot(change);
    return;
  }
  // The ID starts with the transaction's commit LSN. Changes sent while the
  // rows are caught up with have none: their transactions are told apart
  // by commit time.
  const id = message.lastEventId;
  const lsn = id === "" ? "" : id.slice(0, id.indexOf(":"));

  const isNew = current === null || current.lsn !== lsn || current.commitTime !== change.commit_time;
  if (isNew) {
    current = { lsn, commitTime: change.commit_time, changes: [], article: null };
    received++;
    updateCount();
  }
  add(current, change, isNew);
}

for (const name of ["insert", "update", "delete", "reset"]) {
  source.addEventListener(name, receive);
}

source.addEventListener("snapshot", (message) => {
  const data = parse(message);
  if (data === null) return;
  for (const { pk, row } of data.rows) addToSnapshot({ op: "row", channel: data.channel, pk, row });
});

// The server refuses a stream with more rows than it reads at once, and
// would refuse it again: stop reconnecting.
source.addEventListener("too-many-rows", (message) => {
  source.close();
  const data = parse(message);
  const what = data === null ? "A channel" : `Channel ${data.channel}`;
  const limit = data === null ? "" : ` (more than ${data.limit.toLocaleString()})`;
  setStatus("closed", `${what} has too many rows for you${limit}. Choose fewer channels with ?channels=, or raise -snapshot-max-rows.`);
});

source.addEventListener("snapshot-end", () => {
  snapshot = null; // a reconnected stream starts a new one
  setStatus("live", "Live");
});

pauseEl.addEventListener("click", () => {
  paused = !paused;
  if (!paused) {
    for (const tx of held) show(tx);
    held = [];
  }
  updatePause();
});

clearEl.addEventListener("click", () => {
  listEl.replaceChildren();
  held = [];
  emptyEl.hidden = false;
  updateNoMatch();
  updatePause();
});

filterEl.addEventListener("input", () => {
  for (const article of listEl.children) applyFilter(article);
  updateNoMatch();
});
