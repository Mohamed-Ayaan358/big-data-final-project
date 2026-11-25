import { useState } from "react";
import { motion, useReducedMotion } from "motion/react";
import { Bar, BarLegend } from "./Bar";
import { PipelineControls } from "./PipelineControls";
import { PipelineStages } from "./PipelineStages";
import { Pairs, spreadTone } from "./Pairs";
import { TradeLinks } from "./TradeLinks";
import { sortComparisons, sortQuotes } from "../quoteSorting";
import {
  type Board, type Comparison, type MatchedPair, agoSeconds, cents, isStale, leadOf, liveTitle, navigate, num, signed, spreadOf, title,
  useBoard,
} from "../lib";

const DISCLAIMER =
  "Similarity is not settlement verification. Spreads are gross: fees excluded. NO prices use the separate Polymarket NO book and Kalshi opposing bids. Live prices are best asks from the WebSocket feed; fees excluded. Analysis only. No orders are placed.";

function Wordmark() {
  return (
    <a href="/" onClick={(e) => { e.preventDefault(); navigate("/"); }} className="inline-flex min-h-[44px] items-center font-heading text-[26px] italic leading-none">
      Spreadboard
    </a>
  );
}

function Lead({ board }: { board: Board }) {
  const reduced = !!useReducedMotion();
  const lead = leadOf(board);
  const stale = lead?.stale ?? false;
  const value = lead?.value ?? null;
  let verdict = "";
  let heading = "Best spread right now";

  if (lead?.source === "live") {
    heading = stale || (value ?? 0) <= 0 ? "Closest pair to $1 on the live feed" : "Best spread on the live feed";
    if (stale) {
      verdict = "Waiting for a valid book or connection-health confirmation. An unchanged price alone does not make a book stale.";
    } else if ((value ?? 0) > 0) {
      verdict = "Potential candidate. Both books are tracked on healthy WebSocket connections.";
    } else {
      verdict = `Nothing open. The closest pair costs ${cents(-(value ?? 0))} more than $1.`;
    }
  } else if (lead) {
    heading = stale || (value ?? 0) <= 0 ? "Closest pair to $1 in the last quotes run" : "Best cross-exchange spread right now";
    if (stale) {
      verdict = "From the last quotes run. Not a live candidate (old or not flagged), so not trusted.";
    } else if (lead.candidate) {
      verdict = "Potential candidate. Fresh prices passed the pipeline screening checks.";
    } else {
      verdict = "No trade passes the pipeline screening checks.";
    }
  }
  const text = value == null ? "—" : signed(value);
  const tone = value == null ? "text-white/40" : spreadTone(value, stale);

  return (
    <section aria-label="Best spread right now" className="wrap pt-8 md:pt-14">
      <p className="label">{heading}</p>
      <div className="lead-summary mt-3">
        <div className="min-w-0">
          <p className={`lead-value font-heading ${tone}`}>{text}</p>
          <p className="mt-2 text-sm text-white/60">Price gap per paired share, before fees</p>
        </div>
        <div className="min-w-0">
          {lead ? (
            <>
              <div className="text-xl font-medium leading-7 md:text-2xl">{lead.name}</div>
              <div className="mt-2 text-white/65">{lead.pairLine}</div>
              <TradeLinks row={lead} />
              <div className="mt-4 flex items-start gap-3">
                <span
                  aria-hidden
                  className={`mt-[7px] h-2.5 w-2.5 shrink-0 rounded-full ${stale ? "border border-white/50" : "bg-gap"}`}
                  style={stale ? undefined : { boxShadow: "0 0 12px var(--color-gap)" }}
                />
                <p className="text-[17px] leading-6">{verdict}</p>
              </div>
            </>
          ) : (
            <p className="text-lg text-white/70">
              {board.loaded
                ? "No priced pairs yet. Run the pipeline, or start the live feed, and the best spread lands here."
                : "Loading prices…"}
            </p>
          )}
        </div>
      </div>
      <div className="mt-8 md:mt-10">
        <motion.div initial={reduced ? false : { opacity: 0 }} animate={{ opacity: 1 }} transition={{ duration: 0.4 }}>
          <Bar yes={lead?.yes ?? null} no={lead?.no ?? null} stale={stale} height={64} line label={lead ? `${lead.name}: ${lead.pairLine}` : "No pair yet"} />
          <div className="relative mt-3 h-5 text-[13px] text-white/65" aria-hidden>
            <span className="absolute left-0">0¢</span>
            <span className="absolute -translate-x-1/2 whitespace-nowrap font-medium text-white" style={{ left: `${(100 / 110) * 100}%` }}>$1 payout</span>
          </div>
        </motion.div>
      </div>
      <BarLegend />
      <p className="mt-6 max-w-[900px] text-[13px] leading-5 text-white/65" role="note">{DISCLAIMER}</p>
    </section>
  );
}

function Heading({ children, note }: { children: string; note?: string }) {
  return (
    <div className="mb-6 flex flex-col gap-1 md:mb-8 md:flex-row md:items-baseline md:justify-between md:gap-8">
      <h2 className="text-[34px] leading-none md:text-[44px]">{children}</h2>
      {note && <p className="max-w-[460px] text-[15px] leading-5 text-white/60 md:text-right">{note}</p>}
    </div>
  );
}

function Empty({ children }: { children: string }) {
  return <p className="rule-t py-10 text-white/65">{children}</p>;
}

function Contracts({ rows, matches }: { rows: Comparison[]; matches: MatchedPair[] }) {
  const [all, setAll] = useState(false);
  const pricedIds = new Set(rows.map((row) => row.match_id));
  const pending = matches.filter((pair) => !pricedIds.has(pair.match_id));
  const pendingShown = all ? pending : pending.slice(0, 12);
  const sorted = sortComparisons(rows);
  const shown = all ? sorted : sorted.slice(0, 12);
  const cols = "md:grid-cols-[minmax(0,1fr)_90px_90px_70px_70px_80px_80px_80px]";
  return (
    <section className="wrap mt-24 md:mt-36">
      <Heading note="Saved pairs appear before prices arrive. Priced rows show the trading directions.">Matched contracts</Heading>
      {!rows.length && !pending.length ? <Empty>No matched contracts yet. Use Refresh contracts to find pairs.</Empty> : (
        <>
          {pending.length > 0 && (
            <div className="mb-6">
              <p className="mb-3 text-sm text-white/65">{pending.length} matched pairs awaiting prices. Start live updates if stopped; otherwise the initial price fetch is still running.</p>
              <ul aria-label="Contracts awaiting prices">
                {pendingShown.map((pair) => (
                  <li key={pair.match_id} className="rule-b py-4 text-[15px]">
                    <div className="flex flex-wrap justify-between gap-2">
                      <span className="font-medium">{pair.kalshi_title || "Kalshi contract"}</span>
                      <span className="text-sm text-white/60">Awaiting prices</span>
                    </div>
                    <p className="mt-1 text-white/60">Polymarket: {pair.polymarket_title || "—"}</p>
                    <p className="mt-1 text-sm text-white/60">{pair.kalshi_yes_label ? `Outcome: ${pair.kalshi_yes_label} · ` : ""}Similarity {num(pair.cosine_similarity, 3)} · Pair {pair.match_id.slice(0, 8)}</p>
                    <TradeLinks row={pair} />
                  </li>
                ))}
              </ul>
            </div>
          )}
          {rows.length > 0 && <div className={`hidden gap-x-4 pb-3 label md:grid ${cols}`}>
            <span>Contract</span><span>YES on</span><span>NO on</span><span className="text-right">YES</span><span className="text-right">NO</span>
            <span className="text-right">Total</span><span className="text-right">Spread</span><span className="text-right">Similarity</span>
          </div>}
          <ul>
            {shown.map((r) => {
              const stale = isStale(r);
              return (
                <li key={`${r.match_id}-${r.buy_yes_exchange}`} className={`rule-b py-4 ${stale ? "text-white/45" : ""}`}>
                  <div className={`grid grid-cols-2 gap-x-4 gap-y-1 text-[15px] md:items-baseline ${cols}`}>
                    <span className="min-w-0 max-md:col-span-2">
                      <span className="block truncate font-medium" title={r.kalshi_title ?? undefined}>{r.kalshi_title ?? "—"}</span>
                      <span className="block truncate text-[13px] text-white/55" title={r.polymarket_title ?? undefined}>{r.polymarket_title ?? "—"}</span>
                    </span>
                    <span><span className="md:hidden">YES on </span>{title(r.buy_yes_exchange)}</span>
                    <span><span className="md:hidden">NO on </span>{title(r.buy_no_exchange)}</span>
                    <span className="md:text-right"><span className="md:hidden">YES </span>{cents(r.buy_yes_ask)}</span>
                    <span className="md:text-right"><span className="md:hidden">NO </span>{cents(r.buy_no_ask)}</span>
                    <span className="md:text-right"><span className="md:hidden">Total </span>{cents(r.total_cost)}</span>
                    <span className="md:text-right"><span className="md:hidden">Spread </span>{stale ? "stale" : signed(spreadOf(r))}</span>
                    <span className="text-white/60 md:text-right"><span className="md:hidden">Similarity </span>{num(r.cosine_similarity, 3)}</span>
                  </div>
                  {r.quote_error && <p className="mt-2 flex items-center gap-2 text-[14px] text-cost"><span className="h-2 w-2 rounded-full bg-cost" aria-hidden />{r.quote_error}</p>}
                </li>
              );
            })}
          </ul>
          {(rows.length > 12 || pending.length > 12) && (
            <button type="button" className="pill-btn mt-6" onClick={() => setAll(!all)}>{all ? "Show fewer" : "Show all contracts"}</button>
          )}
        </>
      )}
    </section>
  );
}

// Polymarket token ids run to ~77 digits; keep the column stable and put the full id in the tooltip.
const midTrunc = (id: string) => (id.length > 14 ? `${id.slice(0, 6)}…${id.slice(-4)}` : id);

function Quotes({ rows }: { rows: Board["quotes"] }) {
  const [all, setAll] = useState(false);
  const sorted = sortQuotes(rows);
  const shown = all ? sorted : sorted.slice(0, 10);
  const errors = rows.filter((r) => r.error).length;
  return (
    <section className="wrap mt-24 md:mt-36">
      <Heading note={rows.length ? `${errors} of ${rows.length} quotes failed. Usable quotes first; failed or missing quotes last.` : undefined}>Quotes</Heading>
      {!rows.length ? <Empty>No quotes yet. Run prod/quotes.py.</Empty> : (
        <>
          <div className="hidden grid-cols-[110px_minmax(0,1fr)_80px_80px_90px_90px_200px] gap-x-4 pb-3 label md:grid">
            <span>Exchange</span><span>Contract</span><span className="text-right">Bid</span><span className="text-right">Ask</span>
            <span className="text-right">Bid size</span><span className="text-right">Ask size</span><span>Fetched</span>
          </div>
          <ul>
            {shown.map((r, i) => (
              <li key={`${r.exchange}-${r.contract_id}-${i}`} className="rule-b py-4">
                <div className="grid grid-cols-2 gap-x-4 gap-y-1 text-[15px] md:grid-cols-[110px_minmax(0,1fr)_80px_80px_90px_90px_200px] md:items-baseline">
                  <span className="font-medium">{title(r.exchange)}</span>
                  <span className="truncate text-white/65 max-md:col-span-2 max-md:order-last" title={r.contract_id}>{midTrunc(r.contract_id)}</span>
                  <span className="md:text-right"><span className="md:hidden">Bid </span>{cents(r.bid)}</span>
                  <span className="text-right"><span className="md:hidden">Ask </span>{cents(r.ask)}</span>
                  <span className="text-white/60 md:text-right">{num(r.bid_size, 2)}</span>
                  <span className="text-right text-white/60 md:text-right">{num(r.ask_size, 2)}</span>
                  <span className="text-white/60 max-md:col-span-2">{r.fetched_at ? new Date(r.fetched_at).toLocaleString() : "—"}</span>
                </div>
                {r.error && <p className="mt-2 flex items-center gap-2 text-[14px] text-cost"><span className="h-2 w-2 rounded-full bg-cost" aria-hidden />{r.error}</p>}
              </li>
            ))}
          </ul>
          {rows.length > 10 && (
            <button type="button" className="pill-btn mt-6" onClick={() => setAll(!all)}>{all ? "Show fewer" : `Show all ${rows.length}`}</button>
          )}
        </>
      )}
    </section>
  );
}

function Events({ rows }: { rows: Board["events"] }) {
  return (
    <section className="wrap mt-24 md:mt-36">
      <Heading note="Event pairs the first stage scored by title similarity. Review each before trusting its contracts.">Matched events</Heading>
      {!rows.length ? <Empty>No matched events yet. Run prod/events.py.</Empty> : (
        <ul>
          {rows.map((r, i) => (
            <li key={i} className="rule-b grid gap-x-8 gap-y-2 py-5 md:grid-cols-[minmax(0,1fr)_minmax(0,1fr)_110px_130px] md:items-baseline">
              <div className="min-w-0"><div className="label">Kalshi</div><div className="text-[17px] leading-6">{r.kalshi_title ?? "—"}</div><div className="text-[13px] text-white/65">{r.kalshi_event_id}</div></div>
              <div className="min-w-0"><div className="label">Polymarket</div><div className="text-[17px] leading-6">{r.polymarket_title ?? "—"}</div><div className="text-[13px] text-white/65">{r.polymarket_event_id}</div></div>
              <div className="md:text-right"><div className="label">Similarity</div><div className="text-[22px] font-light">{num(r.cosine_similarity, 3)}</div></div>
              <div className="md:text-right"><div className="label">Review</div><div className="text-[15px]">{r.review_status ?? "—"}</div></div>
            </li>
          ))}
        </ul>
      )}
    </section>
  );
}

export default function Dashboard() {
  const [section, setSection] = useState("all");
  const board = useBoard();
  const visibleComparisons = board.comparisons.filter(
    (comparison) => section === "all" || comparison.section === section
  );
  const visibleMatches = board.matches.filter(
    (pair) => section === "all" || pair.section === section
  );
  const visibleLive = board.live ? { ...board.live, rows: board.live.rows.filter(
    (row) => section === "all" || row.section === section
  ) } : null;
  const filteredBoard = { ...board, comparisons: visibleComparisons, live: visibleLive };
  const [selected, setSelected] = useState<string | null>(null);
  const [allPairs, setAllPairs] = useState(false);
  const liveRows = visibleLive?.rows ?? [];
  const state = board.live?.state ?? "…";
  const stateOk = state === "connected";

  return (
    <div className="min-h-screen pb-24">
      <header className="rule-b">
        <div className="wrap flex min-h-[64px] items-center justify-between gap-4">
          <Wordmark />
          <div className="flex items-center gap-3 text-sm md:gap-6">
            <span className="flex items-center gap-2 text-white/75" aria-live="polite">
              <span aria-hidden className={`h-2 w-2 rounded-full ${stateOk ? "bg-gap" : "border border-white/50"}`} style={stateOk ? { boxShadow: "0 0 10px var(--color-gap)" } : undefined} />
              <span className="hidden sm:inline">Live feed </span>{state}
            </span>
            <span className="hidden text-white/65 md:inline">
              {board.refreshedAt ? `Refreshed ${board.refreshedAt.toLocaleTimeString()}` : "Not refreshed yet"}
            </span>
            <span className="text-white/60">Screen refresh every 15 s</span>
          </div>
        </div>
      </header>
      {board.failed && <p role="status" className="wrap pt-4 text-sm text-cost">Some data could not be refreshed. Showing the last good data.</p>}

      <main>
        <h1 className="sr-only">Spreadboard live board</h1>
        <PipelineControls section={section} onSection={setSection} matches={board.matches} matchesLoaded={board.matchesLoaded} onDiscoveryFinished={board.refresh} />
        <Lead board={filteredBoard} />
        <PipelineStages summary={board.summary} />

        <section className="wrap mt-24 md:mt-36" aria-labelledby="h-pairs">
          <Heading note="Each bar is YES plus NO against the $1 line. Open the pair for all three pairings and the raw asks.">Live pairs</Heading>
          <span id="h-pairs" className="sr-only">Live pairs</span>
          {liveRows.length ? (
            <>
              <Pairs rows={liveRows} limit={allPairs ? undefined : 12} selected={selected} onSelect={(c) => setSelected(selected === c ? null : c)} />
              {liveRows.length > 12 && (
                <button type="button" className="pill-btn mt-6" onClick={() => setAllPairs(!allPairs)}>
                  {allPairs ? "Show the top 12" : `Show all ${liveRows.length}`}
                </button>
              )}
            </>
          ) : (
            <Empty>
              {board.live?.available
                ? "No live prices yet. Waiting for the first message from the tracker."
                : "Start live updates to connect the WebSocket tracker."}
            </Empty>
          )}
        </section>

        <Contracts rows={visibleComparisons} matches={visibleMatches} />

        <Quotes rows={board.quotes} />
        <Events rows={board.events} />
      </main>
    </div>
  );
}

