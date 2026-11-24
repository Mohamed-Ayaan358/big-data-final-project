import { AnimatePresence, LayoutGroup, motion, useReducedMotion } from "motion/react";
import { Bar, Ticker } from "./Bar";
import { type LiveRow, agoSeconds, bestPairing, cents, pairings, signed, toCents, useNow } from "../lib";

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
  const venueAge = (ts: number | null) => (ts == null ? "no feed" : `${agoSeconds(Math.max(0, now / 1000 - ts))} old`);
  return (
    <div className="pb-8 pt-2 md:pl-[262px] md:pr-[182px]">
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
          ["Polymarket YES", cents(row.polymarket.yes_buy), venueAge(row.polymarket.ts)],
          ["Polymarket NO", cents(row.polymarket.no_buy), venueAge(row.polymarket.ts)],
          ["Kalshi YES", cents(row.kalshi.yes_buy), venueAge(row.kalshi.ts)],
          ["Kalshi NO", cents(row.kalshi.no_buy), venueAge(row.kalshi.ts)],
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
                  <div className="truncate text-lg font-medium leading-6">{row.candidate}</div>
                  <div className="mt-1 hidden text-[13px] text-white/65 md:block">
                    {row.stale ? "Stale" : "Fresh"}
                    {age != null && age >= 0 ? `, oldest leg ${agoSeconds(age)}` : ""}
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
                  label={`${row.candidate}: ${legLine(row)}, ${state}`}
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
