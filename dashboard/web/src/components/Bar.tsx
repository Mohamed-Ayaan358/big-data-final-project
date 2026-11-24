import { AnimatePresence, motion, useReducedMotion } from "motion/react";

const SCALE = 110; // cells: 0..110 cents, so cost past the $1 line stays visible

type Seg = { cls: string; from: number; to: number };

/** YES ask + NO ask laid end to end against the $1 payout line. Values are cents. */
function segments(yes: number | null, no: number | null): Seg[] {
  const y = Math.min(yes ?? 0, 100);
  const n = no ?? 0;
  const total = y + n;
  const out: Seg[] = [];
  if (yes != null) out.push({ cls: "seg-yes", from: 0, to: y });
  if (no != null) out.push({ cls: "seg-no", from: y, to: Math.min(total, 100) });
  if (yes != null && no != null) {
    if (total < 100) out.push({ cls: "seg-gap", from: total, to: 100 });
    else if (total > 100) out.push({ cls: "seg-cost", from: 100, to: Math.min(total, SCALE) });
  }
  return out;
}

const pct = (v: number) => `${(v / SCALE) * 100}%`;

function Segs({ list, delay, instant }: { list: Seg[]; delay: number; instant: boolean }) {
  return (
    <>
      {list.map((s) => (
        <motion.div
          key={s.cls}
          className={`seg ${s.cls}`}
          initial={{ left: pct(s.from), width: 0 }}
          animate={{ left: pct(s.from), width: pct(Math.max(s.to - s.from, 0)) }}
          transition={{ duration: instant ? 0 : 0.6, ease: [0.22, 1, 0.36, 1], delay: instant ? 0 : delay }}
        />
      ))}
    </>
  );
}

type Props = {
  yes: number | null; // cents
  no: number | null;
  stale?: boolean;
  height?: number;
  delay?: number;
  active?: boolean; // false keeps the bar unlit (used to trigger a moment later)
  line?: boolean;
  label: string;
  className?: string;
};

export function Bar({ yes, no, stale = false, height = 36, delay = 0, active = true, line = true, label, className = "" }: Props) {
  const reduced = !!useReducedMotion();
  const list = active ? segments(yes, no) : [];
  return (
    <div className={`bar ${className}`} style={{ height }} data-stale={stale} role="img" aria-label={label}>
      {!stale && (
        <div className="bar-glow" aria-hidden>
          <Segs list={list} delay={delay} instant={reduced} />
        </div>
      )}
      <div className="bar-cells" aria-hidden>
        <Segs list={list} delay={delay} instant={reduced} />
      </div>
      {line && <div className="bar-line" style={{ left: pct(100) }} aria-hidden />}
    </div>
  );
}

/** Rolling digits: only the characters that change move. Slots are keyed from the right. */
export function Ticker({ value, className = "" }: { value: string; className?: string }) {
  const reduced = !!useReducedMotion();
  const chars = [...value];
  return (
    <span className={className} aria-label={value} role="img">
      <span aria-hidden className="inline-flex">
        {chars.map((ch, i) => (
          <span key={chars.length - i} className={/\d/.test(ch) ? "tick-slot tick-digit" : "tick-slot"}>
            <AnimatePresence initial={false}>
              <motion.span
                key={ch}
                className="inline-block"
                initial={{ y: reduced ? 0 : "70%", opacity: 0 }}
                animate={{ y: 0, opacity: 1 }}
                exit={{ y: reduced ? 0 : "-70%", opacity: 0 }}
                transition={{ duration: reduced ? 0 : 0.32, ease: [0.22, 1, 0.36, 1] }}
              >
                {ch === " " ? " " : ch}
              </motion.span>
            </AnimatePresence>
          </span>
        ))}
      </span>
    </span>
  );
}
