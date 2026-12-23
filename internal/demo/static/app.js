// Shows the transactions streamed from ./events as they arrive, newest first.
//
// Row values are data from the database: they are only ever inserted as
// text, never as HTML.
"use strict";

const MAX_SHOWN = 200; // older transactions are removed from the page
const MAX_HELD = 500; // transactions kept while paused
const MAX_VALUE = 160; // longer values are cut, with the full value on hover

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

function renderEvent(event) {
  const table = event.schema + "." + event.table;
  const li = el("li", "event op-" + event.op);
  li.dataset.match = (event.channel + " " + table).toLowerCase();

  const head = el("div", "event-head");
  head.append(el("span", "op", event.op), el("span", "channel", event.channel), el("span", "table", table));
  li.append(head);

  if (event.new) li.append(renderValues(event.new));
  if (event.old && event.op === "delete") {
    li.append(renderValues(event.old));
  } else if (event.old) {
    const before = el("div", "before");
    before.append(el("span", "", "before"), renderValues(event.old));
    li.append(before);
  }
  if (event.unchanged && event.unchanged.length > 0) {
    li.append(el("p", "note", "Not sent because unchanged: " + event.unchanged.join(", ")));
  }
  return li;
}

function formatTime(iso) {
  const date = new Date(iso);
  if (Number.isNaN(date.getTime())) return iso;
  const time = date.toLocaleTimeString([], { hour: "2-digit", minute: "2-digit", second: "2-digit", hour12: false });
  return time + "." + String(date.getMilliseconds()).padStart(3, "0");
}

function renderTransaction(tx) {
  const article = el("article", "tx");

  const where = el("div", "where");
  const time = el("time", "", formatTime(tx.commit_time));
  time.dateTime = tx.commit_time;
  time.title = tx.commit_time;
  where.append(el("span", "lsn", tx.lsn), time);

  const flow = el("div", "flow");
  const head = el("p", "tx-head");
  const n = tx.changes.length;
  head.append(el("span", "", n === 1 ? "1 change" : n + " changes"));
  const events = el("ol", "events");
  for (const event of tx.changes) events.append(renderEvent(event));
  flow.append(head, events);

  article.append(where, flow);
  return article;
}

// Hides the changes, and the transactions left with none, whose channel and
// table do not contain the filter text.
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

const source = new EventSource("events");

source.onopen = () => setStatus("live", "Live");

source.onerror = () => {
  if (source.readyState === EventSource.CLOSED) {
    setStatus("closed", "Disconnected. Reload the page to reconnect.");
  } else {
    setStatus("reconnecting", "Reconnecting");
  }
};

source.onmessage = (message) => {
  let tx;
  try {
    tx = JSON.parse(message.data, reviver);
  } catch {
    return;
  }
  received++;
  updateCount();
  if (paused) {
    held.push(tx);
    if (held.length > MAX_HELD) held.shift();
    updatePause();
    return;
  }
  show(tx);
};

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
