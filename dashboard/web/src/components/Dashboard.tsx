import { useState } from "react";
import { motion, useReducedMotion } from "motion/react";
import { Bar, BarLegend } from "./Bar";
import { Chart } from "./Chart";
import { PipelineControls } from "./PipelineControls";
import { PipelineStages } from "./PipelineStages";
import { Pairs, spreadTone } from "./Pairs";
import {
  type Board, type Comparison, agoSeconds, cents, headline, isStale, leadOf, money, navigate, num, signed, spreadOf, title,
  toCents, useBoard, useHistory,
} from "../lib";

const DISCLAIMER =
  "Similarity is not settlement verification. Spreads are gross: fees excluded, NO asks implied from YES bids. Live prices are best asks from the WebSocket feed; fees excluded. Analysis only. No orders are placed.";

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
    const ageText = lead.age == null ? "unknown age" : `${agoSeconds(Math.max(0, lead.age))} old`;
    heading = stale || (value ?? 0) <= 0 ? "Closest pair to $1 on the live feed" : "Best spread on the live feed";
    if (stale) {
      verdict = `Not trusted. Oldest leg is ${ageText}; the tracker sends only on a price change.`;
    } else if ((value ?? 0) > 0) {
      verdict = `Potential candidate. Both legs priced within ${agoSeconds(Math.max(5, lead.age ?? 0))}.`;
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

/** Server-vetted https links to the market pages. No orders; pick the outcome on the exchange. */
function TradeLinks({ row }: { row: Comparison }) {
  const links = [["Kalshi", row.kalshi_trade_url], ["Polymarket", row.polymarket_trade_url]].filter(([, url]) => url);
  if (!links.length) return null;
  return (
    <div className="mt-2 flex gap-4 text-[13px]">
      {links.map(([name, url]) => (
        <a key={name} href={url!} target="_blank" rel="noopener noreferrer" className="underline decoration-white/30 underline-offset-4 hover:decoration-white">Open on {name}</a>
      ))}
    </div>
  );
}

function Contracts({ rows }: { rows: Comparison[] }) {
  const [only, setOnly] = useState(false);
  const [minSim, setMinSim] = useState("");
  const [query, setQuery] = useState("");
  const [all, setAll] = useState(false);
  const min = parseFloat(minSim);
  const q = query.trim().toLowerCase();
  const score = (r: Comparison) => spreadOf(r) ?? -Infinity;
  const shown = rows
    .filter((r) => !only || r.live_candidate === true)
    .filter((r) => Number.isNaN(min) || (r.cosine_similarity != null && r.cosine_similarity >= min))
    .filter((r) => !q || [r.kalshi_title, r.kalshi_yes_label, r.polymarket_title, r.polymarket_yes_label].filter(Boolean).join(" ").toLowerCase().includes(q))
    .sort((a, b) => (score(a) === score(b) ? 0 : score(a) < score(b) ? 1 : -1));
  const visible = all ? shown : shown.slice(0, 12);
  return (
    <section className="wrap mt-24 md:mt-36" aria-labelledby="h-contracts">
      <Heading note="Latest comparisons from Kafka backups, one row per direction, best spread first.">Matched contracts</Heading>
      <span id="h-contracts" className="sr-only">Matched contracts</span>
      <div className="mb-6 flex flex-wrap items-end gap-x-6 gap-y-4">
        <button type="button" className="pill-btn" aria-pressed={only} onClick={() => setOnly(!only)}>Candidates only</button>
        <label className="flex flex-col gap-1.5">
          <span className="label">Min similarity</span>
          <input className="field w-[140px]" type="number" min={0} max={1} step={0.01} inputMode="decimal" value={minSim} onChange={(e) => setMinSim(e.target.value)} />
        </label>
        <label className="flex min-w-[220px] flex-1 flex-col gap-1.5 md:max-w-[420px]">
          <span className="label">Search</span>
          <input className="field" type="search" placeholder="Contract title or label" value={query} onChange={(e) => setQuery(e.target.value)} />
        </label>
        <p className="pb-3 text-[13px] text-white/65" aria-live="polite">Showing {visible.length} of {rows.length} directions</p>
      </div>
      {!visible.length ? (
        <Empty>{rows.length ? "No direction matches these filters." : "No opportunities yet. Run prod/quotes.py."}</Empty>
      ) : (
        <ul>
          {visible.map((r, i) => {
            const stale = isStale(r);
            const spread = spreadOf(r);
            return (
              <li key={`${r.match_id}-${r.buy_yes_exchange}`} className="rule-b grid gap-x-8 gap-y-4 py-6 md:grid-cols-[minmax(0,5fr)_minmax(0,6fr)_minmax(110px,1fr)] md:items-center">
                <div className="min-w-0">
                  <div className="flex items-center gap-2 text-[17px] font-medium leading-6">
                    {r.live_candidate === true && <span className="h-2 w-2 shrink-0 rounded-full bg-gap" style={{ boxShadow: "0 0 8px var(--color-gap)" }} aria-label="Live candidate" />}
                    <span className="truncate">{r.kalshi_title ?? "—"}</span>
                    {r.section && <span className="shrink-0 text-[12px] font-normal uppercase tracking-wide text-white/50">{r.section}</span>}
                  </div>
                  <div className="mt-1 truncate text-sm text-white/60">{r.polymarket_title ?? "—"}</div>
                  <div className="mt-2 text-[13px] text-white/65">
                    {stale ? "STALE" : r.live_candidate ? "YES — potential candidate" : "NO — checks not met"} · YES {title(r.buy_yes_exchange)}, NO {title(r.buy_no_exchange)} · similarity {num(r.cosine_similarity, 3)} · {r.match_status ?? "—"}
                  </div>
                  <TradeLinks row={r} />
                </div>
                <div>
                  <Bar yes={toCents(r.buy_yes_ask)} no={toCents(r.buy_no_ask)} stale={stale} height={20} delay={Math.min(i, 8) * 0.05} label={`${r.kalshi_title}: YES ${cents(r.buy_yes_ask)} plus NO ${cents(r.buy_no_ask)}, ${stale ? "stale snapshot" : "fresh snapshot"}`} />
                  <div className="mt-2 text-[13px] text-white/65">
                    {cents(r.buy_yes_ask)} + {cents(r.buy_no_ask)} = {cents(r.total_cost)} · {stale ? "stale snapshot" : "fresh snapshot"}
                    {r.quote_error ? ` · ${r.quote_error}` : ""}
                  </div>
                  {stale && (
                    <p className="mt-2 text-[13px] leading-5 text-white/65">
                      Greyed out: quotes failed freshness checks, including a 120-second age limit. This saved spread isn’t a current candidate.
                    </p>
                  )}
                </div>
                <div className="md:text-right">
                  <div className={`font-heading text-[34px] italic leading-none ${spreadTone(spread, stale)}`}>{signed(spread)}</div>
                  <div className="mt-1.5 text-[13px] text-white/65">
                    {r.top_size == null ? "no size" : `${num(r.top_size, 2)} at top, ${money(r.gross_profit_at_top_size)}`}
                  </div>
                </div>
              </li>
            );
          })}
        </ul>
      )}
      {shown.length > 12 && (
        <button type="button" className="pill-btn mt-6" onClick={() => setAll(!all)}>
          {all ? "Show the top 12" : `Show all ${shown.length}`}
        </button>
      )}
    </section>
  );
}

// Polymarket token ids run to ~77 digits; keep the column stable and put the full id in the tooltip.
const midTrunc = (id: string) => (id.length > 14 ? `${id.slice(0, 6)}…${id.slice(-4)}` : id);

function Quotes({ rows }: { rows: Board["quotes"] }) {
  const [all, setAll] = useState(false);
  // Errors first: a quote that failed is the thing to read before trusting a spread.
  const sorted = [...rows].sort((a, b) => Number(!!b.error) - Number(!!a.error));
  const shown = all ? sorted : sorted.slice(0, 10);
  const errors = rows.filter((r) => r.error).length;
  return (
    <section className="wrap mt-24 md:mt-36">
      <Heading note={rows.length ? `${errors} of ${rows.length} quotes failed. Failed quotes come first.` : undefined}>Quotes</Heading>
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
  const filteredBoard = { ...board, comparisons: visibleComparisons };
  const [selected, setSelected] = useState<string | null>(null);
  const liveRows = board.live?.rows ?? [];
  const lead = headline(board.live);
  const chosen = selected ?? lead?.row.candidate ?? liveRows[0]?.candidate ?? null;
  const history = useHistory(chosen, board.refreshedAt);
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
            <span className="text-white/60">Updates every 15 s</span>
          </div>
        </div>
      </header>
      {board.failed && <p role="status" className="wrap pt-4 text-sm text-cost">Some data could not be refreshed. Showing the last good data.</p>}

      <main>
        <h1 className="sr-only">Spreadboard live board</h1>
        <PipelineControls section={section} onSection={setSection} />
        <Lead board={filteredBoard} />
        <PipelineStages summary={board.summary} />

        <section className="wrap mt-24 md:mt-36" aria-labelledby="h-pairs">
          <Heading note="Each bar is YES plus NO against the $1 line. Open the pair for all three pairings and the raw asks.">Live pairs</Heading>
          <span id="h-pairs" className="sr-only">Live pairs</span>
          {liveRows.length ? (
            <Pairs rows={liveRows} selected={selected} onSelect={(c) => setSelected(selected === c ? null : c)} />
          ) : (
            <Empty>
              {board.live?.available
                ? "No live prices yet. Waiting for the first message from the tracker."
                : "Live feed is off. Start the dashboard with --kafka-broker and --live-topic."}
            </Empty>
          )}
        </section>

        <Contracts rows={visibleComparisons} />

        <section className="wrap mt-24 md:mt-36">
          <Heading note="Tracker prices for the chosen candidate. Move over the chart to read a moment.">History</Heading>
          {liveRows.length ? (
            <>
              <div className="mb-6 flex flex-wrap gap-2" role="group" aria-label="Candidate">
                {liveRows.map((r) => (
                  <button key={r.candidate} type="button" className="pill-btn" aria-pressed={chosen === r.candidate} onClick={() => setSelected(r.candidate)}>
                    {r.candidate}
                  </button>
                ))}
              </div>
              {chosen && <Chart points={history ?? []} candidate={chosen} />}
            </>
          ) : <Empty>No live candidates yet. Start the live feed.</Empty>}
        </section>

        <Quotes rows={board.quotes} />
        <Events rows={board.events} />
      </main>
    </div>
  );
}

