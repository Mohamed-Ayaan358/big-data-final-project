import { useRef } from "react";
import { motion, useInView, useReducedMotion } from "motion/react";
import { ArrowUpRight } from "lucide-react";
import { Bar, Ticker } from "./Bar";
import { Pairs, spreadTone } from "./Pairs";
import CtaFooter from "./CtaFooter";
import { REPO_URL, type Board, ago, leadOf, navigate, num, signed, useBoard } from "../lib";

const EASE = [0.22, 1, 0.36, 1] as const;

const goLive = (e: React.MouseEvent) => { e.preventDefault(); navigate("/app"); };

// Same two buttons as the CTA section: the glass pill and the white pill.
const WHITE = "bg-white text-black rounded-full px-6 py-3 text-sm font-medium flex items-center gap-2 hover:bg-white/90 transition-colors font-body";
const GLASS = "liquid-glass-strong rounded-full px-6 py-3 text-sm font-medium text-white flex items-center gap-2 hover:bg-white/10 transition-all font-body";

function Nav() {
  return (
    <header className="fixed inset-x-0 top-0 z-20 border-b border-white/10 bg-black">
      <div className="wrap flex h-[72px] items-center justify-between max-md:h-14">
        <a href="/" className="font-heading text-[26px] italic leading-none">Spreadboard</a>
        <nav aria-label="Sections" className="hidden items-center gap-9 md:flex">
          {[["Spreads", "#spread"], ["Pipeline", "#pipeline"], ["Board", "#board"]].map(([label, href]) => (
            <a key={href} href={href} className="relative text-[15px] font-medium text-white/70 transition-colors after:absolute after:inset-x-0 after:-bottom-1 after:h-px after:origin-left after:scale-x-0 after:bg-white after:transition-transform hover:text-white hover:after:scale-x-100">
              {label}
            </a>
          ))}
        </nav>
        <a href="/app" onClick={goLive} className={WHITE}>
          <span className="max-sm:hidden">Open the live board</span><span className="sm:hidden">Live board</span>
          <ArrowUpRight className="h-4 w-4" />
        </a>
      </div>
    </header>
  );
}

function Hero({ board }: { board: Board }) {
  const reduced = !!useReducedMotion();
  const small = typeof window !== "undefined" && window.innerWidth < 640;
  const lead = leadOf(board);
  const matched = board.summary?.sources.matches.rows ?? 0;
  const enter = (i: number) => reduced ? {} : ({
    initial: { opacity: 0, y: 18 }, animate: { opacity: 1, y: 0 }, transition: { duration: 0.6, ease: EASE, delay: 0.08 * i },
  });
  const fact = lead && lead.value != null
    ? `${matched ? `${matched} contracts matched. ` : ""}${lead.value > 0 && !lead.stale
      ? `Best spread right now: ${signed(lead.value)} on ${lead.name}`
      : `No spread open right now. Closest pair: ${lead.name}, ${signed(lead.value)}`}`
    : "Kalshi and Polymarket prices, checked against a $1 payout";
  return (
    <section data-enter className="relative flex min-h-[100svh] flex-col overflow-hidden pt-[104px] max-md:pt-[88px]">
      <div aria-hidden className="pointer-events-none absolute inset-x-0 bottom-0 h-[60%]"
        style={{ background: "radial-gradient(60% 70% at 50% 100%, rgba(61,230,161,0.13), transparent 70%)" }} />
      <div className="wrap relative flex flex-1 flex-col pb-8 max-md:pb-6">
        <motion.p {...enter(0)} className="mb-4 flex w-fit max-w-full items-center gap-3 rounded-full border border-white/15 px-4 py-2 text-[14px] text-white/80">
          <span aria-hidden className={`h-2 w-2 shrink-0 rounded-full ${lead && !lead.stale ? "bg-gap" : "border border-white/50"}`}
            style={lead && !lead.stale ? { boxShadow: "0 0 10px var(--color-gap)" } : undefined} />
          <span className="min-w-0">{fact}</span>
        </motion.p>
        <motion.h1 {...enter(1)} className="max-w-[1180px] text-[clamp(44px,6.2vw,116px)] leading-[0.92] tracking-tight">
          Spread board for <span className="whitespace-nowrap">prediction-market</span> traders
        </motion.h1>
        <div className="mt-6 grid gap-x-6 gap-y-8 md:grid-cols-12">
          <div className="md:col-span-6">
            <motion.p {...enter(2)} className="text-[18px] font-light leading-[1.55] text-white/75 md:text-[19px]">
              Spreadboard pairs one contract across Kalshi and Polymarket, prices YES on one exchange and NO on the other, and shows what is left under the $1 payout.
            </motion.p>
            <motion.div {...enter(3)} className="mt-6 flex flex-wrap gap-4 md:mt-8">
              <a href="/app" onClick={goLive} className={WHITE}>Open the live board<ArrowUpRight className="h-4 w-4" /></a>
              <a href={REPO_URL} target="_blank" rel="noopener noreferrer" className={GLASS}>Read the source<ArrowUpRight className="h-5 w-5" /></a>
            </motion.div>
          </div>
          <motion.ul {...enter(3)} className="hidden self-start text-[15px] md:col-span-3 md:col-start-10 md:block">
            {[["seg-yes", "YES ask"], ["seg-no", "NO ask"], ["seg-gap", "Spread left under $1"]].map(([cls, k]) => (
              <li key={k} className="rule-b flex items-center gap-4 py-3 first:pt-0">
                <span aria-hidden className={`h-3 w-6 ${cls}`} />
                <span className="text-white/80">{k}</span>
              </li>
            ))}
          </motion.ul>
        </div>
        <motion.div {...enter(4)} className="mt-auto pt-8 max-md:pt-6">
          <div className="mb-4 flex flex-wrap items-end justify-between gap-x-8 gap-y-2">
            <div className="min-w-0">
              <div className="truncate text-lg font-medium">{lead ? lead.name : "Waiting for the first price"}</div>
              <div className="text-[14px] text-white/60">{lead ? lead.pairLine : "Start the pipeline or the live feed and the best pair fills this bar."}</div>
            </div>
            {lead && lead.value != null && (
              <Ticker value={signed(lead.value)} className={`font-heading text-[56px] italic leading-none max-md:text-[44px] ${spreadTone(lead.value, lead.stale)}`} />
            )}
          </div>
          <Bar yes={lead?.yes ?? null} no={lead?.no ?? null} stale={lead?.stale ?? false} height={small ? 64 : 96} delay={0.5}
            label={lead ? `${lead.name}: ${lead.pairLine}` : "Empty $1 bar"} />
          <div className="relative mt-3 h-5 text-[13px] text-white/65" aria-hidden>
            <span className="absolute left-0">0¢</span>
            <span className="absolute -translate-x-1/2 whitespace-nowrap font-medium text-white" style={{ left: `${(100 / 110) * 100}%` }}>$1 payout</span>
          </div>
        </motion.div>
      </div>
    </section>
  );
}

function Swatch({ cls }: { cls: string }) {
  return <span aria-hidden className={`mt-[7px] h-3 w-6 shrink-0 ${cls}`} />;
}

function Spread() {
  const ref = useRef<HTMLDivElement>(null);
  const seen = useInView(ref, { once: true, amount: 0.35 });
  const demo = [
    { name: "Open pair", detail: "5¢ left", yes: 41, no: 54, stale: false },
    { name: "Closed pair", detail: "3¢ over", yes: 52, no: 51, stale: false },
    { name: "Stale pair", detail: "5¢ left, feed disconnected", yes: 41, no: 54, stale: true },
  ];
  return (
    <section id="spread" className="flex min-h-[100svh] items-start pt-[120px] pb-24 max-md:pt-[96px] max-md:pb-16">
      <div className="wrap" ref={ref}>
        <h2 className="max-w-[900px] text-[clamp(36px,4.6vw,64px)] leading-[0.98]">Buy both sides for less than $1</h2>
        <div className="mt-12 grid gap-x-6 gap-y-12 md:mt-16 lg:grid-cols-12">
          <div className="lg:col-span-5">
            <p className="text-[22px] font-light leading-[1.5] text-white/80">
              A contract pays $1 if it resolves YES and nothing if it does not. If YES costs 41¢ on Polymarket and NO costs 54¢ on Kalshi, the pair costs 95¢ and pays $1 either way. The 5¢ left is the spread.
            </p>
            <ul className="mt-12 text-[17px] leading-6">
              {[
                ["seg-yes", "YES ask", "what the YES side costs"],
                ["seg-no", "NO ask", "what the NO side costs"],
                ["seg-gap", "Spread", "cents left under the $1 line"],
                ["seg-cost", "Cost", "cents paid past the line"],
                ["hatch border border-white/30", "Stale", "missing book or disconnected feed"],
              ].map(([cls, k, v]) => (
                <li key={k} className="rule-b flex gap-4 py-4">
                  <Swatch cls={cls} />
                  <span><span className="font-medium">{k}</span><span className="text-white/65">, {v}</span></span>
                </li>
              ))}
            </ul>
          </div>
          <div className="lg:col-span-6 lg:col-start-7">
            <div className="relative mb-3 h-5 text-[13px] text-white/65" aria-hidden>
              <span className="absolute left-0">0¢</span>
              <span className="absolute -translate-x-1/2 whitespace-nowrap font-medium text-white" style={{ left: `${(100 / 110) * 100}%` }}>$1 payout</span>
            </div>
            <div className="grid gap-14">
              {demo.map((d, i) => (
                <div key={d.name}>
                  <div className="mb-3 flex flex-wrap items-baseline justify-between gap-x-4 text-[15px]">
                    <span className="font-medium">{d.name}</span>
                    <span className="text-white/60">{d.yes}¢ + {d.no}¢, {d.detail}</span>
                  </div>
                  <Bar yes={d.yes} no={d.no} stale={d.stale} height={76} active={seen} delay={0.15 + i * 0.3}
                    label={`${d.name}: YES ${d.yes} cents plus NO ${d.no} cents, ${d.detail}`} />
                </div>
              ))}
            </div>
          </div>
        </div>
      </div>
    </section>
  );
}

const STAGES = [
  { n: 1, name: "Events", file: "prod/events.py", text: "Embeds every Kalshi and Polymarket event title and scores each pair by similarity. The top 10 move on.", unit: "event pairs", get: (b: Board) => b.summary?.sources.events },
  { n: 2, name: "Contracts", file: "prod/markets.py", text: "Pairs each Kalshi contract with its closest Polymarket contract. Keeps those above 0.8 with the same YES label.", unit: "contracts", get: (b: Board) => b.summary?.sources.matches },
  { n: 3, name: "Quotes", file: "prod/quotes.py", text: "Fetches startup books once. WebSockets provide subsequent prices and sizes. Unchanged books stay valid while WebSockets remain healthy.", unit: "quotes", get: (b: Board) => b.summary?.sources.quotes },
  { n: 4, name: "Live", file: "prod/market_tracker.py", text: "A WebSocket tracker pushes price changes through Kafka. The board recomputes all three pairings on each one.", unit: "candidates", get: (b: Board) => b.summary?.live },
];

function Pipeline({ board }: { board: Board }) {
  const reduced = !!useReducedMotion();
  const ref = useRef<HTMLDivElement>(null);
  const seen = useInView(ref, { once: true, amount: 0.4 });
  return (
    <section id="pipeline" className="flex min-h-[100svh] items-start pt-[120px] pb-24 max-md:pt-[96px] max-md:pb-16">
      <div className="wrap" ref={ref}>
        <h2 className="max-w-[980px] text-[clamp(36px,4.6vw,64px)] leading-[0.98]">Four stages from exchange API to bar</h2>
        <ol className="mt-10 grid gap-x-8 gap-y-10 md:mt-24 md:grid-cols-2 lg:grid-cols-4">
          {STAGES.map((s, i) => {
            const info = s.get(board);
            return (
              <li key={s.name} className="relative pt-8">
                <motion.span
                  aria-hidden
                  className="absolute left-0 right-[-32px] top-0 h-px origin-left bg-white/25 max-lg:right-0"
                  initial={{ scaleX: reduced ? 1 : 0 }}
                  animate={{ scaleX: seen ? 1 : reduced ? 1 : 0 }}
                  transition={{ duration: 0.7, ease: EASE, delay: i * 0.22 }}
                />
                <motion.span
                  aria-hidden
                  className="absolute -top-[5px] left-0 h-[11px] w-[11px] rounded-full bg-gap"
                  style={{ boxShadow: "0 0 12px var(--color-gap)" }}
                  initial={{ scale: reduced ? 1 : 0 }}
                  animate={{ scale: seen || reduced ? 1 : 0 }}
                  transition={{ duration: 0.35, ease: EASE, delay: i * 0.22 }}
                />
                <div className="label">Stage {s.n}</div>
                <h3 className="mt-2 text-[44px] leading-none md:text-[56px]">{s.name}</h3>
                <p className="mt-6 text-[19px] font-light leading-[1.55] text-white/75">{s.text}</p>
                <div className="mt-6 flex items-baseline gap-2 md:mt-10">
                  <Ticker value={info ? num(info.rows, 0) : "—"} className="text-[52px] font-light leading-none tracking-tight md:text-[80px]" />
                  <span className="text-[14px] text-white/65">{s.unit}</span>
                </div>
                <div className="mt-2 text-[13px] text-white/65">{s.file}{info?.modified_at ? `, ${ago(info.modified_at)} ago` : ""}</div>
              </li>
            );
          })}
        </ol>
      </div>
    </section>
  );
}

function Frame({ board }: { board: Board }) {
  const rows = board.live?.rows ?? [];
  return (
    <section id="board" className="flex min-h-[100svh] items-start pt-[120px] pb-24 max-md:pt-[96px] max-md:pb-16">
      <div className="wrap">
        <h2 className="max-w-[900px] text-[clamp(36px,4.6vw,64px)] leading-[0.98]">The live board, pair by pair</h2>
        <div className="app-frame mt-6 md:mt-8">
          <div className="flex items-center justify-between gap-4 border-b border-white/10 px-5 py-3 text-[13px] text-white/60">
            <span>Live pairs, best spread first</span>
            <span className="flex items-center gap-2">
              <span aria-hidden className={`h-2 w-2 rounded-full ${board.live?.state === "connected" ? "bg-gap" : "border border-white/50"}`} />
              {board.live?.state ?? "…"}
            </span>
          </div>
          <div className="px-5 pt-5 md:px-8 md:pt-6">
            {rows.length ? <Pairs rows={rows} limit={3} barHeight={30} /> : (
              <p className="py-14 text-white/65">No live prices yet. Start the live feed and the first pairs land here.</p>
            )}
          </div>
        </div>
        <dl className="mt-8 grid gap-x-10 gap-y-6 md:mt-10 md:grid-cols-3">
          {[
            ["Gross spreads", "Fees are excluded, and NO asks are implied from YES bids."],
            ["Similarity, not settlement", "A high match score does not prove two contracts resolve the same way."],
            ["Read only", "The board reads files and a Kafka topic. It places no orders."],
          ].map(([k, v]) => (
            <div key={k} className="border-t border-white/15 pt-4">
              <dt className="text-[17px] font-medium">{k}</dt>
              <dd className="mt-1 text-[16px] font-light leading-6 text-white/70">{v}</dd>
            </div>
          ))}
        </dl>
      </div>
    </section>
  );
}

export default function Landing() {
  const board = useBoard(true);
  return (
    <>
      <a href="#top" className="sr-only focus:not-sr-only focus:fixed focus:left-4 focus:top-4 focus:z-30 focus:bg-white focus:px-4 focus:py-2 focus:text-black">Skip to content</a>
      <Nav />
      <main id="top">
        <Hero board={board} />
        <Spread />
        <Pipeline board={board} />
        <Frame board={board} />
      </main>
      <footer>
        <CtaFooter />
      </footer>
    </>
  );
}
