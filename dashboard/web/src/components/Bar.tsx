import { AnimatePresence, motion, useReducedMotion } from "motion/react";

// The track extends to 110 cents so costs above the $1 payout stay visible.
const BAR_SCALE_CENTS = 110;

type BarSegment = {
  cssClass: string;
  start: number;
  end: number;
};

/** Place YES cost (blue), NO cost (amber), and the remaining gap (green). */
function buildPriceSegments(yes: number | null, no: number | null): BarSegment[] {
  const yesCost = Math.min(yes ?? 0, 100);
  const noCost = no ?? 0;
  const totalCost = yesCost + noCost;
  const segments: BarSegment[] = [];

  if (yes != null) {
    segments.push({ cssClass: "seg-yes", start: 0, end: yesCost });
  }
  if (no != null) {
    segments.push({ cssClass: "seg-no", start: yesCost, end: Math.min(totalCost, 100) });
  }
  if (yes != null && no != null) {
    if (totalCost < 100) {
      // This is the price gap before fees; it does not establish settlement equivalence.
      segments.push({ cssClass: "seg-gap", start: totalCost, end: 100 });
    } else if (totalCost > 100) {
      segments.push({ cssClass: "seg-cost", start: 100, end: Math.min(totalCost, BAR_SCALE_CENTS) });
    }
  }
  return segments;
}

function percentagePosition(cents: number): string {
  return `${(cents / BAR_SCALE_CENTS) * 100}%`;
}

function BarSegments({ segments, delay, instant }: {
  segments: BarSegment[];
  delay: number;
  instant: boolean;
}) {
  return (
    <>
      {segments.map((segment) => (
        <motion.div
          key={segment.cssClass}
          className={`seg ${segment.cssClass}`}
          initial={{ left: percentagePosition(segment.start), width: 0 }}
          animate={{
            left: percentagePosition(segment.start),
            width: percentagePosition(Math.max(segment.end - segment.start, 0)),
          }}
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
  const priceSegments = active ? buildPriceSegments(yes, no) : [];
  return (
    <div className={`bar ${className}`} style={{ height }} data-stale={stale} role="img" aria-label={label}>
      {!stale && (
        <div className="bar-glow" aria-hidden>
          <BarSegments segments={priceSegments} delay={delay} instant={reduced} />
        </div>
      )}
      <div className="bar-cells" aria-hidden>
        <BarSegments segments={priceSegments} delay={delay} instant={reduced} />
      </div>
      {line && <div className="bar-line" style={{ left: percentagePosition(100) }} aria-hidden />}
    </div>
  );
}

export function BarLegend() {
  const colours = [
    { label: "YES cost", swatch: "bg-yes" },
    { label: "NO cost", swatch: "bg-no" },
    { label: "Potential spread", swatch: "bg-gap" },
    { label: "Cost above $1", swatch: "bg-cost" },
    { label: "Stale", swatch: "bg-stale hatch" },
  ];

  return (
    <ul aria-label="Price bar colours" className="mt-5 flex flex-wrap gap-x-5 gap-y-2 text-[13px] text-white/65">
      {colours.map(({ label, swatch }) => (
        <li key={label} className="flex items-center gap-2">
          <span aria-hidden className={`h-2.5 w-2.5 rounded-sm ${swatch}`} />
          {label}
        </li>
      ))}
    </ul>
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
