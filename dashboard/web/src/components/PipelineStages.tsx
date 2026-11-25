import { useState } from "react";
import { Info } from "lucide-react";
import { type Summary, ago, num } from "../lib";
import { Ticker } from "./Bar";

type Stage = {
  key: "events" | "matches" | "quotes" | "comparisons" | "live";
  name: string;
  hint: string;
  unit: string;
  description: string;
};

type StageStatus = {
  available: boolean;
  rows: number;
  modified_at: string | null;
  error: boolean;
  state?: string;
};

// Edit the five stage labels and tooltip descriptions here.
const STAGES: Stage[] = [
  {
    key: "events",
    name: "Events",
    hint: "Run prod/events.py",
    unit: "rows",
    description: "Finds possible event matches across Kalshi and Polymarket. Each row is an event pair selected by similarity; matching settlement rules are not yet confirmed.",
  },
  {
    key: "matches",
    name: "Markets",
    hint: "Run prod/markets.py",
    unit: "rows",
    description: "Pairs individual contracts within the matched events. Each row is a contract pair whose prices can then be compared.",
  },
  {
    key: "quotes",
    name: "Quotes",
    hint: "Run prod/quotes.py",
    unit: "rows",
    description: "Fetches prices once at startup, then receives WebSocket prices and available sizes. Each row is the latest saved quote for one contract on one exchange. Some requests may fail or become stale.",
  },
  {
    key: "comparisons",
    name: "Opportunities",
    hint: "Run prod/live_quotes.py and prod/kafka.py",
    unit: "directions",
    description: "Checks YES on one exchange plus NO on the other, in both directions. Candidates pass price, size and freshness checks; settlement rules and actual fees still need validation.",
  },
  {
    key: "live",
    name: "Live feed",
    hint: "Start live updates",
    unit: "candidates",
    description: "WebSocket prices from market_tracker.py through Kafka. The count shows displayed contract pairs. Missing outcomes stay blank until their own update arrives; Spark saves comparisons to Parquet.",
  },
];

function statusNote(stage: Stage, status: StageStatus | null, candidates: number): string {
  if (!status) return "";
  if (status.error) return "Could not read; see server log";
  if (!status.available) return stage.hint;
  if (stage.key === "live" && status.state === "connecting") return "Connecting";

  const updated = status.modified_at ? `${ago(status.modified_at)} ago` : "waiting for first message";
  if (stage.key === "comparisons") {
    return `${candidates} candidate${candidates === 1 ? "" : "s"}, ${updated}`;
  }
  return updated;
}

function statusColor(status: StageStatus | null): string {
  if (status?.error) return "bg-cost";
  if (status?.available) return "bg-gap";
  return "border border-white/50 bg-black";
}

export function PipelineStages({ summary }: { summary: Summary | null }) {
  const [openHelp, setOpenHelp] = useState<string | null>(null);

  return (
    <section aria-label="Pipeline stages" className="wrap mt-14 md:mt-20">
      <ol className="grid grid-cols-2 gap-x-6 gap-y-8 md:grid-cols-5">
        {STAGES.map((stage) => {
          let status: StageStatus | null = null;
          if (summary) {
            status = stage.key === "live" ? summary.live : summary.sources[stage.key];
          }
          const available = status?.available && !status.error;
          const showHelp = openHelp === stage.key;
          const tooltipId = `stage-${stage.key}-help`;

          return (
            <li key={stage.key} className={`pipeline-stage ${stage.key === "live" ? "col-span-2 md:col-span-1" : ""}`}>
              <div className="relative border-t border-white/15 pt-4">
                <span
                  aria-hidden
                  className={`absolute -top-[5px] left-0 h-[9px] w-[9px] rounded-full ${statusColor(status)}`}
                  style={available ? { boxShadow: "0 0 10px var(--color-gap)" } : undefined}
                />
                <div
                  className="stage-help relative"
                  onMouseEnter={() => setOpenHelp(stage.key)}
                  onMouseLeave={() => setOpenHelp(null)}
                >
                  <button
                    type="button"
                    className="label inline-flex min-h-[28px] items-center gap-1.5 text-left hover:text-white"
                    aria-label={`About ${stage.name}`}
                    aria-describedby={showHelp ? tooltipId : undefined}
                    onFocus={() => setOpenHelp(stage.key)}
                    onBlur={() => setOpenHelp(null)}
                    onClick={() => setOpenHelp(stage.key)}
                    onKeyDown={(event) => {
                      if (event.key === "Escape") setOpenHelp(null);
                    }}
                  >
                    {stage.name}
                    <Info className="h-3.5 w-3.5" aria-hidden />
                  </button>
                  {showHelp && (
                    <span id={tooltipId} role="tooltip" className="stage-tooltip">
                      {stage.description}
                      <span className="mt-2 block text-white/60">
                        “Ago” shows when this stage last received or saved data.
                      </span>
                    </span>
                  )}
                </div>
                <div className="mt-1 flex items-baseline gap-2">
                  <Ticker value={status ? num(status.rows, 0) : "…"} className="text-[34px] font-light leading-9" />
                  <span className="text-[13px] text-white/65">{stage.unit}</span>
                </div>
                <div className="mt-1 min-h-[20px] text-[13px] leading-5 text-white/65">
                  {statusNote(stage, status, summary?.candidates ?? 0)}
                </div>
              </div>
            </li>
          );
        })}
      </ol>
    </section>
  );
}
