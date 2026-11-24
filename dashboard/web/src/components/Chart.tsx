import { useEffect, useMemo, useRef, useState } from "react";
import { motion, useReducedMotion } from "motion/react";
import type { HistoryPoint } from "../lib";

const SERIES = [
  { field: "poly_yes", name: "Polymarket YES", short: "Polymarket", color: "#ECEDEF" },
  { field: "kalshi_yes", name: "Kalshi YES", short: "Kalshi", color: "#4C8DFF" },
] as const;
type Field = (typeof SERIES)[number]["field"];

function useWidth() {
  const ref = useRef<HTMLDivElement>(null);
  const [w, setW] = useState(0);
  useEffect(() => {
    const el = ref.current;
    if (!el) return;
    const ro = new ResizeObserver(([e]) => setW(Math.round(e.contentRect.width)));
    ro.observe(el);
    return () => ro.disconnect();
  }, []);
  return [ref, w] as const;
}

const clock = (ms: number) => new Date(ms).toLocaleTimeString([], { hour: "2-digit", minute: "2-digit", second: "2-digit" });

/**
 * YES prices of both venues over time. The tracker emits only on a change, so each series is a step-after line:
 * the price holds until the next point, and the last value is carried to now.
 */
export function Chart({ points, candidate }: { points: HistoryPoint[]; candidate: string }) {
  const reduced = !!useReducedMotion();
  const [ref, width] = useWidth();
  const [hover, setHover] = useState<number | null>(null);
  const data = useMemo(() => points.filter((p) => p.ts != null).sort((a, b) => a.ts! - b.ts!), [points]);

  const small = width < 560;
  const H = small ? 240 : 320;
  const pad = { l: 44, r: small ? 12 : 120, t: 16, b: 30 };
  const has = (f: Field) => data.some((p) => p[f] != null);
  const prices = data.flatMap((p) => [p.poly_yes, p.kalshi_yes]).filter((v): v is number => v != null).map((v) => v * 100);
  const ready = width > 0 && data.length >= 1 && prices.length > 0;
  let body = null;
  if (ready) {
    // Pad the y-range around the data, at least 4 cents tall, so a flat line does not hug an edge.
    const dMin = Math.min(...prices), dMax = Math.max(...prices);
    const span = Math.max(4, (dMax - dMin) * 1.4);
    const mid = (dMax + dMin) / 2;
    const lo = Math.floor(mid - span / 2), hi = Math.ceil(mid + span / 2);
    const t0 = data[0].ts! * 1000;
    const t1 = Math.max(Date.now(), data[data.length - 1].ts! * 1000, t0 + 60000);
    const x = (t: number) => pad.l + ((t - t0) / (t1 - t0)) * (width - pad.l - pad.r);
    const y = (c: number) => H - pad.b - ((c - lo) / (hi - lo)) * (H - pad.t - pad.b);
    const step = Math.max(1, Math.ceil((hi - lo) / 4));
    const grid: number[] = [];
    for (let v = Math.ceil(lo / step) * step; v <= hi; v += step) grid.push(v);
    const path = (field: Field) => {
      const pts = data.filter((p) => p[field] != null);
      if (!pts.length) return "";
      let d = `M${x(pts[0].ts! * 1000).toFixed(1)} ${y(pts[0][field]! * 100).toFixed(1)}`;
      for (let i = 1; i < pts.length; i++) {
        d += ` H${x(pts[i].ts! * 1000).toFixed(1)} V${y(pts[i][field]! * 100).toFixed(1)}`;
      }
      return `${d} H${x(t1).toFixed(1)}`; // hold the last value to now
    };
    const idx = hover == null ? data.length - 1 : hover;
    const cur = data[idx];
    const valueAt = (f: Field) => {
      for (let i = idx; i >= 0; i--) if (data[i][f] != null) return data[i][f]!;
      return null;
    };
    body = (
      <>
        <div className="mb-4 flex flex-wrap items-baseline gap-x-6 gap-y-1 text-sm">
          <span className="label">{hover == null ? "Now" : clock(cur.ts! * 1000)}</span>
          {SERIES.map((s) => {
            const v = valueAt(s.field);
            return (
              <span key={s.field} className="flex items-center gap-2">
                <i className="inline-block h-[3px] w-4" style={{ background: has(s.field) ? s.color : "transparent", border: has(s.field) ? undefined : `1px dashed ${s.color}` }} />
                <span className="text-white/60">{s.name}</span>
                {has(s.field)
                  ? <span className="font-medium">{v == null ? "—" : `${+(v * 100).toFixed(1)}¢`}</span>
                  : <span className="text-white/60">{s.short === "Kalshi" ? "no Kalshi feed" : "no feed"}</span>}
              </span>
            );
          })}
        </div>
        <svg
          width={width} height={H} viewBox={`0 0 ${width} ${H}`} role="img"
          aria-label={`Polymarket and Kalshi YES buy prices over time for ${candidate}`}
          onPointerMove={(e) => {
            const px = e.clientX - e.currentTarget.getBoundingClientRect().left;
            let best = 0, d = Infinity;
            data.forEach((p, i) => { const dx = Math.abs(x(p.ts! * 1000) - px); if (dx < d) { d = dx; best = i; } });
            setHover(best);
          }}
          onPointerLeave={() => setHover(null)}
          className="touch-pan-y block"
        >
          {grid.map((g) => (
            <g key={g}>
              <line x1={pad.l} x2={width - pad.r} y1={y(g)} y2={y(g)} stroke="rgba(255,255,255,.09)" />
              <text x={pad.l - 10} y={y(g) + 4} textAnchor="end" fontSize="13" fill="rgba(255,255,255,.65)">{g}¢</text>
            </g>
          ))}
          <text x={pad.l} y={H - 6} fontSize="13" fill="rgba(255,255,255,.65)">{clock(t0)}</text>
          <text x={width - pad.r} y={H - 6} fontSize="13" textAnchor="end" fill="rgba(255,255,255,.65)">now</text>
          {SERIES.filter((s) => has(s.field)).map((s) => (
            <motion.path
              key={`${candidate}-${s.field}`}
              d={path(s.field)}
              fill="none" stroke={s.color} strokeWidth={2} strokeLinejoin="round"
              initial={{ pathLength: reduced ? 1 : 0 }} animate={{ pathLength: 1 }}
              transition={{ duration: reduced ? 0 : 0.9, ease: [0.22, 1, 0.36, 1] }}
            />
          ))}
          {/* Marks where the tracker actually reported; the flat runs between them are carried values. */}
          {SERIES.filter((s) => has(s.field)).flatMap((s) =>
            data.filter((p) => p[s.field] != null).map((p) => (
              <circle key={`${s.field}-${p.ts}`} cx={x(p.ts! * 1000)} cy={y(p[s.field]! * 100)} r={3} fill={s.color} stroke="#000" strokeWidth={1.5} />
            )))}
          {hover != null && <line x1={x(cur.ts! * 1000)} x2={x(cur.ts! * 1000)} y1={pad.t} y2={H - pad.b} stroke="rgba(255,255,255,.35)" />}
          {!small && SERIES.filter((s) => has(s.field)).map((s) => {
            const v = valueAt(s.field);
            const last = [...data].reverse().find((p) => p[s.field] != null);
            if (!last || v == null) return null;
            return (
              <text key={s.field} x={x(t1) + 10} y={y(last[s.field]! * 100) + 4} fontSize="13" fill={s.color}>
                {s.short}
              </text>
            );
          })}
        </svg>
      </>
    );
  }
  return (
    <div ref={ref} className="min-h-[120px]">
      {body ?? <p className="py-10 text-white/60">{data.length ? "No price on either venue yet." : "Collecting prices from the tracker."}</p>}
    </div>
  );
}
