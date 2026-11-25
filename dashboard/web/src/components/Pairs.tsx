import { useState } from "react";
import { AnimatePresence, LayoutGroup, motion, useReducedMotion } from "motion/react";
import { Bar, Ticker } from "./Bar";
import { TradeLinks } from "./TradeLinks";
import { type LiveRow, agoSeconds, bestPairing, liveTitle, cents, pairings, signed, toCents, useNow } from "../lib";

const COLS = "md:grid md:grid-cols-[minmax(150px,230px)_minmax(0,1fr)_minmax(110px,150px)] md:items-center md:gap-x-8";

export function spreadTone(spread: number | null, stale: boolean): string {
  if (spread == null || stale) return "text-white/60";
  if (spread > 0) return "text-gap";
  if (spread < 0) return "text-cost";
  return "text-white/70";
}

/** The shared ruler: 0, 25, 50, 75 cents and the $1 payout line, aligned with every bar's track. */
export function Ruler() {
  const marks = [0, 25, 50, 75];
  return (
    <div className={`hidden ${COLS} pb-3`} aria-hidden>
      <span />
      <div className="relative h-4 text-[13px] text-white/65">
        {marks.map((m) => (
          <span key={m} className="absolute -translate-x-1/2 first:translate-x-0" style={{ left: `${(m / 110) * 100}%` }}>
            {m}¢
          </span>
        ))}
        <span className="absolute -translate-x-1/2 whitespace-nowrap font-medium text-white" style={{ left: `${(100 / 110) * 100}%` }}>
          $1 payout
        </span>
      </div>
      <span />
    </div>
  );
}

const noKalshi = (row: LiveRow) => row.kalshi.yes_buy == null && row.kalshi.no_buy == null;

function legLine(row: LiveRow) {
  const best = bestPairing(row);
  if (!best) return "No complete pair yet";
  return `${best.short}: ${cents(best.yes)} + ${cents(best.no)} = ${cents(best.yes! + best.no!)}${noKalshi(row) ? " · no Kalshi feed" : ""}`;
}

function Detail({ row, now }: { row: LiveRow; now: number }) {
  const list = pairings(row);
  const venueAge = (ts: number | null) => (ts == null ? "no feed" : `${agoSeconds(Math.max(0, now / 1000 - ts))} since book update`);
  return (
    <div className="pb-8 pt-2 md:pl-[262px] md:pr-[182px]">
      <p className="mb-4 break-all text-xs text-white/50">Kalshi ID: {row.kalshi_contract_id ?? "—"}<br />Polymarket YES ID: {row.polymarket_contract_id ?? "—"}</p>
      <div className="grid gap-5">
        {list.map((p) => (
          <div key={p.key}>
            <div className="mb-2 flex flex-wrap items-baseline justify-between gap-x-4 text-sm">
              <span className="font-medium text-white/85">{p.short}</span>
              <span className="text-white/60">
                {p.spread == null ? "no price on one leg" : `${cents(p.yes)} + ${cents(p.no)} → ${signed(p.spread)}`}
              </span>
            </div>
            <Bar yes={toCents(p.yes)} no={toCents(p.no)} stale={row.stale} height={14} label={`${p.short}, spread ${signed(p.spread)}`} />
          </div>
        ))}
      </div>
      <dl className="mt-6 grid grid-cols-2 gap-x-6 gap-y-3 text-sm sm:grid-cols-4">
        {[
          ["Polymarket YES", cents(row.polymarket.yes_buy), venueAge(row.polymarket.yes_ts ?? row.polymarket.ts)],
          ["Polymarket NO", cents(row.polymarket.no_buy), venueAge(row.polymarket.no_ts ?? row.polymarket.ts)],
          ["Kalshi YES", cents(row.kalshi.yes_buy), venueAge(row.kalshi.yes_ts ?? row.kalshi.ts)],
          ["Kalshi NO", cents(row.kalshi.no_buy), venueAge(row.kalshi.no_ts ?? row.kalshi.ts)],
        ].map(([k, v, age]) => (
          <div key={k}>
            <dt className="label">{k} ask</dt>
            <dd className="text-lg font-medium">{v}</dd>
            <dd className="text-[13px] text-white/65">{age}</dd>
          </div>
        ))}
      </dl>
    </div>
  );
}


/** Works out matching share counts for both legs and opens both exchange pages. It never places an order. */
function OrderLauncher({ row }: { row: LiveRow }) {
  const [amount, setAmount] = useState("10");
  const [note, setNote] = useState("");
  const best = bestPairing(row);
  if (!best || best.yes == null || best.no == null || !row.kalshi_trade_url || !row.polymarket_trade_url) return null;
  const cost = best.yes + best.no;
  const dollars = parseFloat(amount);
  const shares = cost > 0 && dollars > 0 ? Math.floor(dollars / cost) : 0;
  const yesOnPoly = best.key !== "yes_kalshi_no_poly";
  const legs = best.key === "poly_internal"
    ? `Polymarket: buy ${shares} YES at ${cents(best.yes)} and ${shares} NO at ${cents(best.no)}`
    : yesOnPoly
      ? `Polymarket: buy ${shares} YES at ${cents(best.yes)} · Kalshi: buy ${shares} NO at ${cents(best.no)}`
      : `Kalshi: buy ${shares} YES at ${cents(best.yes)} · Polymarket: buy ${shares} NO at ${cents(best.no)}`;
  const open = async () => {
    if (!shares) return;
    try { await navigator.clipboard.writeText(String(shares)); } catch { /* clipboard unavailable */ }
    const urls = best.key === "poly_internal" ? [row.polymarket_trade_url!] : [row.polymarket_trade_url!, row.kalshi_trade_url!];
    const tabs = urls.map((u) => window.open(u, "_blank"));
    tabs.forEach((w) => { if (w) w.opener = null; });
    const blocked = tabs.some((w) => w === null);
    setNote(`${shares} copied. ${legs}${blocked && urls.length > 1 ? " · If only one page opened, allow pop-ups for this site." : ""}`);
  };
  return (
    <div className="flex flex-col items-end gap-2 text-[13px]">
      <div className="flex items-center gap-2">
        <label className="flex items-center gap-1.5 text-white/65">
          $
          <input className="field w-[80px] py-1" type="number" min={1} step={1} inputMode="decimal" value={amount} onChange={(e) => setAmount(e.target.value)} aria-label="Dollars to spend on the pair" />
        </label>
        <button type="button" className="pill-btn" disabled={!shares} onClick={open}>Open both · {shares} shares</button>
      </div>
      <p className="max-w-[420px] text-right text-white/55" aria-live="polite">{note || `${legs} · ${cents(cost)} per pair, fees excluded`}</p>
    </div>
  );
}

type Props = {
  rows: LiveRow[];
  limit?: number;
  selected?: string | null;
  onSelect?: (candidate: string) => void;
  barHeight?: number;
};

/** One $1 bar per candidate, best spread first. Rows re-order with a layout animation. */
export function Pairs({ rows, limit, selected = null, onSelect, barHeight = 28 }: Props) {
  const reduced = !!useReducedMotion();
  const now = useNow(1000);
  const shown = limit ? rows.slice(0, limit) : rows;
  const interactive = !!onSelect;
  return (
    <LayoutGroup>
      <Ruler />
      <ul>
        {shown.map((row, i) => {
          const best = bestPairing(row);
          const open = interactive && selected === row.candidate;
          const age = row.best_leg_age_seconds;
          const state = row.stale ? "stale" : "fresh";
          const inner = (
            <div className={`py-5 ${COLS}`}>
              <div className="flex items-baseline justify-between gap-4 md:block">
                <div className="min-w-0">
                  <div className="break-words text-lg font-medium leading-6">{liveTitle(row)}</div>
                  {row.polymarket_title && row.polymarket_title !== row.kalshi_title && <div className="mt-1 text-sm text-white/65">Polymarket: {row.polymarket_title}</div>}
                  <div className="mt-1 text-xs text-white/50">{row.kalshi_yes_label ? `Outcome: ${row.kalshi_yes_label} · ` : ""}{row.match_id ? `Pair ID: ${row.match_id.slice(0, 8)}` : ""}</div>
                  <div className="mt-1 hidden text-[13px] text-white/65 md:block">
                    {row.stale ? "Connection or book unavailable" : "Live book tracked"}
                    {age != null && age >= 0 ? `, checked ${agoSeconds(age)} ago` : ""}
                  </div>
                </div>
                <div className={`font-heading text-[38px] italic leading-none md:hidden ${spreadTone(row.best_spread, row.stale)}`}>
                  {signed(row.best_spread)}
                </div>
              </div>
              <div className="mt-3 md:mt-0">
                <Bar
                  yes={toCents(best?.yes)}
                  no={toCents(best?.no)}
                  stale={row.stale}
                  height={barHeight}
                  delay={reduced ? 0 : Math.min(i, 8) * 0.06}
                  line
                  label={`${liveTitle(row)}: ${legLine(row)}, ${state}`}
                />
                <div className="mt-2.5 text-[13px] leading-5 text-white/65">
                  {legLine(row)}
                  <span className="md:hidden">
                    {" · "}
                    {state}
                  </span>
                </div>
              </div>
              <div className="hidden text-right md:block">
                <Ticker
                  value={signed(row.best_spread)}
                  className={`font-heading text-[44px] italic leading-none ${spreadTone(row.best_spread, row.stale)}`}
                />
              </div>
            </div>
          );
          return (
            <motion.li
              key={row.candidate}
              layout={reduced ? false : "position"}
              transition={{ duration: 0.45, ease: [0.22, 1, 0.36, 1] }}
              className="rule-b"
            >
              {interactive ? (
                <button
                  type="button"
                  onClick={() => onSelect(row.candidate)}
                  aria-expanded={open}
                  className="block w-full text-left transition-colors hover:bg-white/[0.03]"
                >
                  {inner}
                </button>
              ) : (
                inner
              )}
              <div className="-mt-2 flex flex-wrap items-start justify-between gap-4 pb-4"><TradeLinks row={row} />{interactive && <OrderLauncher row={row} />}</div>
              <AnimatePresence initial={false}>
                {open && (
                  <motion.div
                    key="detail"
                    initial={{ height: 0, opacity: 0 }}
                    animate={{ height: "auto", opacity: 1 }}
                    exit={{ height: 0, opacity: 0 }}
                    transition={{ duration: 0.35, ease: [0.22, 1, 0.36, 1] }}
                    className="overflow-hidden"
                  >
                    <Detail row={row} now={now} />
                  </motion.div>
                )}
              </AnimatePresence>
            </motion.li>
          );
        })}
      </ul>
    </LayoutGroup>
  );
}
