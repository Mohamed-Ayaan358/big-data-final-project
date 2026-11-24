"use strict";

// All data is rendered with textContent or createElement; nothing from the API is parsed as HTML.
const REFRESH_MS = 15000;
const SVG_NS = "http://www.w3.org/2000/svg";
const ENDPOINTS = {
  summary: "/api/summary",
  events: "/api/events",
  matches: "/api/matches",
  quotes: "/api/quotes",
  comparisons: "/api/comparisons",
  live: "/api/live",
};
const state = {};

const $ = (id) => document.getElementById(id);

function el(tag, className, ...children) {
  const node = document.createElement(tag);
  if (className) node.className = className;
  node.append(...children.filter((child) => child !== null && child !== undefined && child !== ""));
  return node;
}

function svgNode(tag, attrs, text) {
  const node = document.createElementNS(SVG_NS, tag);
  for (const [name, value] of Object.entries(attrs)) node.setAttribute(name, value);
  if (text) node.textContent = text;
  return node;
}

const rowsOf = (name) => (state[name] && state[name].rows) || [];
const cents = (price) => (price == null ? "—" : `${+(price * 100).toFixed(2)}¢`);
const num = (value, digits = 2) =>
  value == null ? "—" : Number(value).toLocaleString(undefined, { maximumFractionDigits: digits });
const money = (value) => (value == null ? "—" : `$${Number(value).toFixed(2)}`);
const when = (iso) => (iso ? new Date(iso).toLocaleString() : "—");
const titleCase = (text) => {
  const str = String(text ?? "");
  return str ? str.charAt(0).toUpperCase() + str.slice(1) : "—";
};

function ago(iso) {
  if (!iso) return "";
  const seconds = Math.max(0, (Date.now() - Date.parse(iso)) / 1000);
  if (seconds < 60) return `${Math.round(seconds)} s ago`;
  if (seconds < 3600) return `${Math.round(seconds / 60)} min ago`;
  if (seconds < 86400) return `${Math.round(seconds / 3600)} h ago`;
  return `${Math.round(seconds / 86400)} d ago`;
}

// Live rows carry tracker timestamps in epoch seconds.
function ageOfEpoch(seconds) {
  if (seconds == null) return "—";
  const date = new Date(seconds * 1000);
  return Number.isNaN(date.getTime()) ? "—" : ago(date.toISOString());
}

async function getJson(path) {
  const response = await fetch(path, { cache: "no-store", headers: { Accept: "application/json" } });
  if (!response.ok) throw new Error(`HTTP ${response.status}`);
  return response.json();
}

let refreshing = false;
// Skips a call while one is in flight, so auto-refresh and the button cannot overlap.
async function refresh() {
  if (refreshing) return;
  refreshing = true;
  try {
    await loadAndRender();
  } finally {
    refreshing = false;
  }
}

async function loadAndRender() {
  const names = Object.keys(ENDPOINTS);
  const results = await Promise.allSettled(names.map((name) => getJson(ENDPOINTS[name])));
  let failed = 0;
  results.forEach((result, index) => {
    if (result.status === "fulfilled") state[names[index]] = result.value;
    else failed += 1;
  });
  render(); // Fills the candidate list first, so the history request below knows the selection.

  const key = $("contract").value;
  if (key) {
    try {
      state.history = await getJson(`/api/live/history?candidate=${encodeURIComponent(key)}`);
      state.historyKey = key;
    } catch (error) {
      failed += 1;
    }
    renderHistory();
  }
  setError(failed ? "Some data could not be refreshed. Showing the last good data." : "");
  if (!failed) $("refreshed").textContent = `Last refreshed: ${new Date().toLocaleTimeString()}`;
}

function setError(message) {
  $("error").textContent = message;
  $("error").hidden = !message;
}

function drawTable(table, columns, rows, emptyText, rowClass = () => "") {
  const head = el("tr", null, ...columns.map((column) => {
    const th = el("th", null, column.label);
    th.scope = "col";
    return th;
  }));
  const body = el("tbody");
  if (!rows.length) {
    const cell = el("td", "empty", emptyText);
    cell.colSpan = columns.length;
    body.append(el("tr", null, cell));
  }
  for (const row of rows) {
    body.append(el("tr", rowClass(row), ...columns.map((column) => el("td", column.cls, column.get(row)))));
  }
  table.replaceChildren(el("thead", null, head), body);
}

function renderPipeline() {
  const summary = state.summary;
  for (const stage of document.querySelectorAll(".stage")) {
    const source = stage.dataset.source;
    const info = !summary ? null : source === "live" ? summary.live : summary.sources[source];
    const count = stage.querySelector(".count");
    const fresh = stage.querySelector(".fresh");
    const note = stage.querySelector(".note");
    if (!info) {
      count.textContent = "…";
      fresh.textContent = "";
      note.textContent = "";
      continue;
    }
    count.textContent = `${num(info.rows, 0)} ${source === "live" ? "candidates" : "rows"}`;
    fresh.textContent = info.available ? ago(info.modified_at) : "";
    if (source === "comparisons") {
      const label = summary.candidates === 1 ? "candidate" : "candidates";
      fresh.textContent = `${num(summary.candidates, 0)} ${label} · ${fresh.textContent}`;
    }
    if (info.state === "connecting") note.textContent = "connecting…";
    else note.textContent = info.error ? "could not read — see server log" : info.available ? "" : stage.dataset.hint;
  }
}

function freshBadge(row) {
  if (row.recent_snapshot == null) return "—";
  return el("span", row.recent_snapshot ? "badge fresh" : "badge stale", row.recent_snapshot ? "fresh" : "stale");
}

function contract(title, label) {
  return el("div", "contract", el("div", null, title || "—"), el("div", "label", label || ""));
}

function renderLive() {
  const live = state.live;
  const badge = $("live-badge");
  const status = live ? live.state : "…";
  const badgeClass = { connected: "fresh", disconnected: "stale", unavailable: "stale" }[status] || "";
  badge.textContent = status;
  badge.className = `badge ${badgeClass}`.trim();
  drawTable($("live"), [
    { label: "Candidate", get: (r) => r.candidate },
    { label: "Poly YES buy", cls: "num", get: (r) => cents(r.polymarket.yes_buy) },
    { label: "Poly NO buy", cls: "num", get: (r) => cents(r.polymarket.no_buy) },
    { label: "Kalshi YES buy", cls: "num", get: (r) => cents(r.kalshi.yes_buy) },
    { label: "Kalshi NO buy", cls: "num", get: (r) => cents(r.kalshi.no_buy) },
    { label: "Poly YES + Kalshi NO", cls: "num", get: (r) => cents(r.yes_poly_no_kalshi) },
    { label: "Kalshi YES + Poly NO", cls: "num", get: (r) => cents(r.yes_kalshi_no_poly) },
    { label: "Poly internal", cls: "num", get: (r) => cents(r.poly_internal) },
    { label: "Best spread", cls: "num", get: (r) => cents(r.best_spread) },
    { label: "Last update", get: (r) => ageOfEpoch(r.ts) },
    { label: "Legs", get: (r) => (r.stale ? el("span", "badge stale", "stale") : el("span", "badge fresh", "fresh")) },
  ], rowsOf("live"),
  live && live.available
    ? "No live prices yet. Waiting for the first message from the tracker."
    : "Live feed is off. Start the dashboard with --kafka-broker and --live-topic.",
  (r) => (r.is_candidate ? "candidate" : ""));
}

function renderOpportunities() {
  const onlyCandidates = $("candidates-only").checked;
  const minSimilarity = parseFloat($("min-sim").value);
  const query = $("search").value.trim().toLowerCase();
  const all = rowsOf("comparisons");
  const score = (row) => (row.spread_after_buffer == null ? -Infinity : row.spread_after_buffer);
  const shown = all
    .filter((row) => !onlyCandidates || row.is_candidate)
    .filter((row) => Number.isNaN(minSimilarity) || (row.cosine_similarity != null && row.cosine_similarity >= minSimilarity))
    .filter((row) => !query || [row.kalshi_title, row.kalshi_yes_label, row.polymarket_title, row.polymarket_yes_label]
      .filter(Boolean).join(" ").toLowerCase().includes(query))
    .sort((a, b) => (score(a) === score(b) ? 0 : score(a) < score(b) ? 1 : -1));
  $("opp-count").textContent = `Showing ${shown.length} of ${all.length} directions, best spread first`;
  drawTable($("opportunities"), [
    { label: "Kalshi contract", get: (r) => contract(r.kalshi_title, r.kalshi_yes_label) },
    { label: "Polymarket contract", get: (r) => contract(r.polymarket_title, r.polymarket_yes_label) },
    { label: "Direction", get: (r) => `YES ${titleCase(r.buy_yes_exchange)} / NO ${titleCase(r.buy_no_exchange)}` },
    { label: "YES ask", cls: "num", get: (r) => cents(r.buy_yes_ask) },
    { label: "NO ask (implied)", cls: "num", get: (r) => cents(r.buy_no_ask) },
    { label: "Total cost", cls: "num", get: (r) => cents(r.total_cost) },
    { label: "Gross spread", cls: "num", get: (r) => cents(r.gross_spread) },
    { label: "Top size", cls: "num", get: (r) => num(r.top_size, 2) },
    { label: "Gross profit", cls: "num", get: (r) => money(r.gross_profit_at_top_size) },
    { label: "Similarity", cls: "num", get: (r) => num(r.cosine_similarity, 3) },
    { label: "Snapshot", get: freshBadge },
    { label: "Status", get: (r) => r.match_status || "—" },
  ], shown, "No opportunities yet. Run prod/quotes.py.", (r) => (r.is_candidate ? "candidate" : ""));
}

function renderQuotes() {
  drawTable($("quotes"), [
    { label: "Exchange", get: (r) => titleCase(r.exchange) },
    { label: "Contract ID", cls: "id", get: (r) => r.contract_id },
    { label: "Bid", cls: "num", get: (r) => cents(r.bid) },
    { label: "Ask", cls: "num", get: (r) => cents(r.ask) },
    { label: "Bid size", cls: "num", get: (r) => num(r.bid_size, 2) },
    { label: "Ask size", cls: "num", get: (r) => num(r.ask_size, 2) },
    { label: "Fetched at", get: (r) => when(r.fetched_at) },
    { label: "Error", get: (r) => r.error || "—" },
  ], rowsOf("quotes"), "No quotes yet. Run prod/quotes.py.", (r) => (r.error ? "warning" : ""));
}

function renderEvents() {
  drawTable($("events"), [
    { label: "Kalshi event", get: (r) => contract(r.kalshi_title, r.kalshi_event_id) },
    { label: "Polymarket event", get: (r) => contract(r.polymarket_title, r.polymarket_event_id) },
    { label: "Similarity", cls: "num", get: (r) => num(r.cosine_similarity, 3) },
    { label: "Review status", get: (r) => r.review_status || "—" },
  ], rowsOf("events"), "No matched events yet. Run prod/events.py.");
}

function renderHistorySelect() {
  const select = $("contract");
  const current = select.value;
  const names = [...new Set(rowsOf("live").map((row) => row.candidate))].sort();
  select.replaceChildren(...names.map((name) => {
    const option = el("option", null, name);
    option.value = name;
    return option;
  }));
  if (names.includes(current)) select.value = current;
}

function renderHistory() {
  const svg = $("chart");
  const note = $("history-note");
  const key = $("contract").value;
  svg.replaceChildren();
  if (!key) {
    note.textContent = "No live candidates yet. Start the live feed (see the pipeline strip).";
    return;
  }
  const loaded = state.historyKey === key;
  const points = (loaded ? rowsOf("history") : [])
    .filter((row) => row.ts != null)
    .sort((a, b) => a.ts - b.ts);
  note.textContent = loaded ? `${points.length} points for ${key}` : `Loading ${key}…`;
  const prices = points.flatMap((p) => [p.poly_yes, p.kalshi_yes]).filter((v) => v != null).map((v) => v * 100);
  if (points.length < 2 || !prices.length) return;

  const W = 640, H = 260, PAD = 36;
  const times = points.map((p) => p.ts * 1000);
  const t0 = Math.min(...times), t1 = Math.max(...times) || t0 + 1;
  const lo = Math.min(...prices) - 1, hi = Math.max(...prices) + 1;
  const x = (t) => PAD + ((t - t0) / (t1 - t0 || 1)) * (W - 2 * PAD);
  const y = (cents) => H - PAD - ((cents - lo) / (hi - lo)) * (H - 2 * PAD);

  svg.append(
    svgNode("line", { class: "axis", x1: PAD, y1: PAD, x2: PAD, y2: H - PAD }),
    svgNode("line", { class: "axis", x1: PAD, y1: H - PAD, x2: W - PAD, y2: H - PAD }),
    svgNode("text", { class: "tick", x: 4, y: PAD + 4 }, `${hi.toFixed(0)}¢`),
    svgNode("text", { class: "tick", x: 4, y: H - PAD }, `${lo.toFixed(0)}¢`),
    svgNode("text", { class: "tick", x: PAD, y: H - 8 }, new Date(t0).toLocaleString()),
    svgNode("text", { class: "tick", x: W - PAD, y: H - 8, "text-anchor": "end" }, new Date(t1).toLocaleString()),
  );
  for (const [field, cls] of [["poly_yes", "poly"], ["kalshi_yes", "kalshi"]]) {
    const coords = points
      .filter((p) => p[field] != null)
      .map((p) => `${x(p.ts * 1000).toFixed(1)},${y(p[field] * 100).toFixed(1)}`);
    if (coords.length) svg.append(svgNode("polyline", { class: cls, points: coords.join(" ") }));
  }
}

function render() {
  // One failing section must not stop the others from rendering.
  for (const section of [renderPipeline, renderLive, renderOpportunities, renderQuotes, renderEvents,
    renderHistorySelect, renderHistory]) {
    try {
      section();
    } catch (error) {
      console.error(section.name, error);
    }
  }
}

let timer = null;
function setAutoRefresh() {
  clearInterval(timer);
  timer = $("auto").checked ? setInterval(refresh, REFRESH_MS) : null;
}

$("auto").addEventListener("change", setAutoRefresh);
$("refresh").addEventListener("click", refresh);
for (const id of ["candidates-only", "min-sim", "search"]) {
  $(id).addEventListener("input", renderOpportunities);
}
// Show the loading note at once; refresh() fetches the new candidate's history.
$("contract").addEventListener("change", () => {
  renderHistory();
  refresh();
});

refresh();
setAutoRefresh();
