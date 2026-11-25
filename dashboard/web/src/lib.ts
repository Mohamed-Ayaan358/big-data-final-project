import { useCallback, useEffect, useRef, useState } from "react";
import { comparisonPriority, sortComparisons } from "./quoteSorting";

// Shapes follow dashboard/server.py. Every field can be null: the pipeline writes partial rows.
export type Venue = { yes_buy: number | null; no_buy: number | null; ts: number | null;
  yes_ts?: number | null; no_ts?: number | null;
  yes_stream_connected?: boolean | null; no_stream_connected?: boolean | null;
  yes_checked_at?: number | null; no_checked_at?: number | null;
};
export type LiveRow = {
  candidate: string; match_id?: string; section?: string;
  kalshi_title?: string | null; polymarket_title?: string | null; kalshi_yes_label?: string | null;
  kalshi_contract_id?: string | null; polymarket_contract_id?: string | null;
  kalshi_trade_url?: string | null; polymarket_trade_url?: string | null;
  best_direction?: string; ts: number | null; polymarket: Venue; kalshi: Venue;
  yes_poly_no_kalshi: number | null; yes_kalshi_no_poly: number | null; poly_internal: number | null;
  best_spread: number | null; best_leg_age_seconds: number | null; stale: boolean; is_candidate: boolean;
};
export type Comparison = {
  match_id: string; kalshi_title: string | null; kalshi_yes_label: string | null;
  polymarket_title: string | null; polymarket_yes_label: string | null; cosine_similarity: number | null;
  match_status: string | null; buy_yes_exchange: string; buy_no_exchange: string;
  buy_yes_ask: number | null; buy_no_ask: number | null; total_cost: number | null;
  gross_spread: number | null; spread_after_buffer: number | null; top_size: number | null;
  gross_profit_at_top_size: number | null; recent_snapshot: boolean | null; is_candidate: boolean;
  uses_websocket_health?: boolean; max_health_age_seconds?: number | null;
  max_fetch_age_seconds?: number | null; fetch_gap_seconds?: number | null; quote_error: string | null;
  section?: string | null; kalshi_trade_url?: string | null; polymarket_trade_url?: string | null;
  fresh?: boolean; live_candidate?: boolean;  // Computed by the server: fresh data, and candidate on fresh data.
};
/** Prefer the spread after the cost buffer; older files only have the gross one. */
export const spreadOf = (r: Comparison) => r.spread_after_buffer ?? r.gross_spread;
/** Server-computed: stream health for WebSockets, snapshot age for REST. */
export const isStale = (r: Comparison) => r.fresh !== true;
export type Quote = {
  exchange: string; contract_id: string; bid: number | null; ask: number | null;
  bid_size: number | null; ask_size: number | null; fetched_at: string | null; error: string | null;
  stream_connected?: boolean | null; stream_checked_at?: string | null;
};
export type EventRow = {
  kalshi_title: string | null; kalshi_event_id: string | null; polymarket_title: string | null;
  polymarket_event_id: string | null; cosine_similarity: number | null; review_status: string | null;
};
export type MatchedPair = {
  match_id: string; section?: string;
  kalshi_title?: string | null; polymarket_title?: string | null;
  kalshi_yes_label?: string | null; cosine_similarity?: number | null;
  kalshi_trade_url?: string | null; polymarket_trade_url?: string | null;
};
type Source<T> = { available: boolean; modified_at: string | null; total: number; rows: T[]; candidates: number; error: boolean };
export type Summary = {
  sources: Record<"events" | "matches" | "quotes" | "comparisons", { available: boolean; rows: number; modified_at: string | null; error: boolean }>;
  live: { available: boolean; state: string; rows: number; modified_at: string | null; error: boolean };
  candidates: number; errors: number;
};
export type Live = { available: boolean; reason: string | null; state: string; last_message_at: string | null; rows: LiveRow[]; error: boolean };
export type HistoryPoint = { ts: number | null; poly_yes: number | null; poly_no: number | null; kalshi_yes: number | null; kalshi_no: number | null };

export type Board = {
  summary: Summary | null; live: Live | null; events: EventRow[]; matches: MatchedPair[]; quotes: Quote[]; comparisons: Comparison[];
  failed: boolean; refreshedAt: Date | null; loaded: boolean; matchesLoaded: boolean; refresh: () => void;
};

async function getJson<T>(path: string): Promise<T> {
  const response = await fetch(path, { cache: "no-store", headers: { Accept: "application/json" } });
  if (!response.ok) throw new Error(`HTTP ${response.status}`);
  return response.json() as Promise<T>;
}

export const REFRESH_MS = 15000;

/** Polls every API source; one failing source keeps its last good data. */
export function useBoard(auto = true): Board {
  const [state, setState] = useState<Omit<Board, "refresh">>({
    summary: null, live: null, events: [], matches: [], quotes: [], comparisons: [], failed: false, refreshedAt: null, loaded: false, matchesLoaded: false,
  });
  const busy = useRef(false);
  const refresh = useCallback(async () => {
    if (busy.current) return;
    busy.current = true;
    try {
      const all = await Promise.allSettled([
        getJson<Summary>("/api/summary"), getJson<Live>("/api/live"), getJson<Source<EventRow>>("/api/events"),
        getJson<Source<Quote>>("/api/quotes"), getJson<Source<Comparison>>("/api/comparisons"),
        getJson<Source<MatchedPair>>("/api/matches"),
      ]);
      const [summary, live, events, quotes, comparisons, matches] = all as [
        PromiseSettledResult<Summary>, PromiseSettledResult<Live>, PromiseSettledResult<Source<EventRow>>,
        PromiseSettledResult<Source<Quote>>, PromiseSettledResult<Source<Comparison>>,
        PromiseSettledResult<Source<MatchedPair>>];
      setState((prev) => ({
        summary: summary.status === "fulfilled" ? summary.value : prev.summary,
        live: live.status === "fulfilled" ? live.value : prev.live,
        events: events.status === "fulfilled" ? events.value.rows : prev.events,
        quotes: quotes.status === "fulfilled" ? quotes.value.rows : prev.quotes,
        comparisons: comparisons.status === "fulfilled" ? comparisons.value.rows : prev.comparisons,
        matches: matches.status === "fulfilled" && !matches.value.error ? matches.value.rows : prev.matches,
        matchesLoaded: (matches.status === "fulfilled" && !matches.value.error) || prev.matchesLoaded,
        failed: !all.every((r) => r.status === "fulfilled") || (matches.status === "fulfilled" && matches.value.error),
        refreshedAt: all.some((r) => r.status === "fulfilled") ? new Date() : prev.refreshedAt,
        loaded: true,
      }));
    } finally {
      busy.current = false;
    }
  }, []);
  useEffect(() => {
    void refresh();
    if (!auto) return;
    const timer = setInterval(() => void refresh(), REFRESH_MS);
    return () => clearInterval(timer);
  }, [refresh, auto]);
  return { ...state, refresh };
}

export function useHistory(candidate: string | null, tick: Date | null): HistoryPoint[] | null {
  const [points, setPoints] = useState<{ key: string; rows: HistoryPoint[] } | null>(null);
  useEffect(() => {
    if (!candidate) return;
    let live = true;
    getJson<{ rows: HistoryPoint[] }>(`/api/live/history?candidate=${encodeURIComponent(candidate)}`)
      .then((r) => live && setPoints({ key: candidate, rows: r.rows }))
      .catch(() => undefined);
    return () => { live = false; };
  }, [candidate, tick]);
  return points && points.key === candidate ? points.rows : null;
}

// Formatting. Prices are 0..1 dollars; the UI speaks cents.
export const toCents = (p: number | null | undefined) => (p == null ? null : p * 100);
export const cents = (p: number | null | undefined, digits = 1) => {
  const c = toCents(p);
  return c == null ? "—" : `${+c.toFixed(digits)}¢`;
};
export const signed = (p: number | null | undefined) => {
  const c = toCents(p);
  if (c == null) return "—";
  const v = +c.toFixed(1);
  return `${v > 0 ? "+" : v < 0 ? "−" : ""}${Math.abs(v)}¢`;
};
export const num = (v: number | null | undefined, digits = 2) =>
  v == null ? "—" : Number(v).toLocaleString(undefined, { maximumFractionDigits: digits });
export const money = (v: number | null | undefined) => (v == null ? "—" : `${v < 0 ? "−" : ""}$${Math.abs(v).toFixed(2)}`);
export const title = (t: string | null | undefined) => (t ? t.charAt(0).toUpperCase() + t.slice(1) : "—");

export function agoSeconds(s: number) {
  if (s < 60) return `${Math.round(s)} s`;
  if (s < 3600) return `${Math.round(s / 60)} min`;
  if (s < 86400) return `${Math.round(s / 3600)} h`;
  return `${Math.round(s / 86400)} d`;
}
export function ago(iso: string | null | undefined, now = Date.now()) {
  if (!iso) return "";
  return agoSeconds(Math.max(0, (now - Date.parse(iso)) / 1000));
}

export type Pairing = { key: string; short: string; yes: number | null; no: number | null; spread: number | null };
export function pairings(row: LiveRow): Pairing[] {
  const { polymarket: p, kalshi: k } = row;
  const gap = (a: number | null, b: number | null) => (a == null || b == null ? null : 1 - (a + b));
  return [
    { key: "yes_poly_no_kalshi", short: "Polymarket YES + Kalshi NO", yes: p.yes_buy, no: k.no_buy, spread: gap(p.yes_buy, k.no_buy) },
    { key: "yes_kalshi_no_poly", short: "Kalshi YES + Polymarket NO", yes: k.yes_buy, no: p.no_buy, spread: gap(k.yes_buy, p.no_buy) },
    { key: "poly_internal", short: "Polymarket YES + NO", yes: p.yes_buy, no: p.no_buy, spread: gap(p.yes_buy, p.no_buy) },
  ];
}
export const liveTitle = (row: LiveRow) => row.kalshi_title || row.polymarket_title || row.candidate;

export function bestPairing(row: LiveRow): Pairing | null {
  if (row.best_direction) return pairings(row).find(p => p.key === row.best_direction) ?? null;
  const known = pairings(row).filter((p) => p.spread != null);
  return known.length ? known.reduce((a, b) => (b.spread! > a.spread! ? b : a)) : null;
}

/** The pair the page leads with: best spread among fresh legs, else best overall (flagged stale). */
export function headline(live: Live | null) {
  const rows = (live?.rows ?? []).filter((r) => r.best_spread != null && bestPairing(r));
  if (!rows.length) return null;
  const fresh = rows.filter((r) => !r.stale);
  const pool = fresh.length ? fresh : rows;
  const row = pool.reduce((a, b) => (b.best_spread! > a.best_spread! ? b : a));
  return { row, pair: bestPairing(row)!, stale: row.stale };
}

export function useNow(ms = 1000) {
  const [now, setNow] = useState(() => Date.now());
  useEffect(() => {
    const t = setInterval(() => setNow(Date.now()), ms);
    return () => clearInterval(t);
  }, [ms]);
  return now;
}

export const REPO_URL = "https://github.com/Mohamed-Ayaan358/big-data-final-project";

// Tiny pathname router: no dependency, history.pushState.
export function navigate(path: string) {
  if (location.pathname !== path) history.pushState({}, "", path);
  window.dispatchEvent(new PopStateEvent("popstate"));
  window.scrollTo(0, 0);
}
export function usePath() {
  const [path, setPath] = useState(location.pathname);
  useEffect(() => {
    const on = () => setPath(location.pathname);
    window.addEventListener("popstate", on);
    return () => window.removeEventListener("popstate", on);
  }, []);
  return path;
}

/** What the page leads with: the live headline pair, else the best pair from the last quotes run. */
export type Lead = {
  value: number | null; name: string; pairLine: string; candidate: boolean; yes: number | null; no: number | null; stale: boolean;
  source: "live" | "quotes"; age: number | null; spreadKey: string;
  kalshi_trade_url?: string | null; polymarket_trade_url?: string | null;
};
export function leadOf(board: Pick<Board, "live" | "comparisons">): Lead | null {
  const fromLive = liveLead(board.live);
  const fromQuotes = quotesLead(board.comparisons);
  const real = (l: Lead | null) => !!l && !l.stale && (l.value ?? 0) > 0;
  // A real spread from either source wins; between two real ones the larger. Otherwise the live feed leads.
  if (real(fromLive) && real(fromQuotes)) return fromQuotes!.value! > fromLive!.value! ? fromQuotes : fromLive;
  if (real(fromQuotes) && !real(fromLive)) return fromQuotes;
  return fromLive ?? fromQuotes;
}

function liveLead(liveBoard: Board["live"]): Lead | null {
  const live = headline(liveBoard);
  if (!live) return null;
  const { row, pair } = live;
  return {
    kalshi_trade_url: row.kalshi_trade_url, polymarket_trade_url: row.polymarket_trade_url,
    value: row.best_spread, name: liveTitle(row), candidate: row.is_candidate, stale: live.stale, source: "live", age: row.best_leg_age_seconds,
    yes: toCents(pair.yes), no: toCents(pair.no), spreadKey: pair.key,
    pairLine: `${pair.short}: ${cents(pair.yes)} + ${cents(pair.no)} = ${cents(pair.yes! + pair.no!)}`,
  };
}

function quotesLead(comparisons: Comparison[]): Lead | null {
  const rows = sortComparisons(comparisons).filter((row) => comparisonPriority(row) < 2);
  if (!rows.length) return null;
  const snap = rows[0];
  return {
    kalshi_trade_url: snap.kalshi_trade_url, polymarket_trade_url: snap.polymarket_trade_url,
    value: spreadOf(snap), candidate: snap.live_candidate === true, name: snap.kalshi_title ?? snap.polymarket_title ?? "Matched contract",
    stale: isStale(snap), source: "quotes", age: snap.max_fetch_age_seconds ?? null,
    yes: toCents(snap.buy_yes_ask), no: toCents(snap.buy_no_ask), spreadKey: "snapshot",
    pairLine: `YES ${title(snap.buy_yes_exchange)} ${cents(snap.buy_yes_ask)} + NO ${title(snap.buy_no_exchange)} ${cents(snap.buy_no_ask)}`,
  };
}
