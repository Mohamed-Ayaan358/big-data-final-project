import { useEffect, useState } from "react";
import { ChevronDown } from "lucide-react";

type PipelineStatus = {
  enabled: boolean;
  running: boolean;
  state: string;
  section: string | null;
  log: string;
  websockets?: string;
};

// How often the controls check whether a pipeline is running (milliseconds).
const STATUS_REFRESH_MS = 3000;
// Keep these values aligned with the sections accepted by prod/pipeline.py.
const SECTIONS = [
  { value: "sports", label: "Sports" },
  { value: "politics", label: "Politics" },
  { value: "all", label: "All" },
];

export function PipelineControls({ section, onSection }: {
  section: string;
  onSection: (section: string) => void;
}) {
  const [status, setStatus] = useState<PipelineStatus | null>(null);
  const [pending, setPending] = useState(false);
  const [error, setError] = useState("");
  const [statusError, setStatusError] = useState("");

  useEffect(() => {
    let mounted = true;
    const refreshStatus = async () => {
      try {
        const response = await fetch("/api/pipeline", { cache: "no-store" });
        if (!response.ok) throw new Error("Could not read pipeline status.");
        const data = await response.json() as PipelineStatus;
        if (mounted) { setStatus(data); setStatusError(""); }
      } catch (reason) {
        if (mounted) setStatusError(reason instanceof Error ? reason.message : "Could not read pipeline status.");
      }
    };
    void refreshStatus();
    const timer = setInterval(() => void refreshStatus(), STATUS_REFRESH_MS);
    return () => { mounted = false; clearInterval(timer); };
  }, []);

  async function controlPipeline(action: "start" | "stop") {
    setPending(true);
    setError("");
    try {
      const response = await fetch(`/api/pipeline/${action}`, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ section }),
      });
      const data = await response.json();
      if (!response.ok) throw new Error(data.error ?? "Pipeline request failed.");
      setStatus(data as PipelineStatus);
    } catch (reason) {
      setError(reason instanceof Error ? reason.message : "Pipeline request failed.");
    } finally {
      setPending(false);
    }
  }

  return (
    <section className="wrap pt-8" aria-label="Pipeline controls">
      <div className="flex flex-wrap items-end gap-4">
        <label className="flex flex-col gap-1.5">
          <span className="label">Section</span>
          <div className="relative">
            <select className="field w-full appearance-none pr-10" value={section} onChange={(event) => onSection(event.target.value)}>
              {SECTIONS.map((option) => (
                <option key={option.value} value={option.value}>{option.label}</option>
              ))}
            </select>
            <ChevronDown className="pointer-events-none absolute right-3 top-1/2 h-4 w-4 -translate-y-1/2 text-white/60" aria-hidden />
          </div>
        </label>
        <button className="pill-btn" disabled={pending || !status?.enabled || status.running}
          onClick={() => void controlPipeline("start")}>Start live updates</button>
        <button className="pill-btn" disabled={pending || !status?.running}
          onClick={() => void controlPipeline("stop")}>Stop live updates</button>
        <p className="pb-3 text-sm text-white/65" role="status">
          Pipeline: {status?.state ?? "loading"}{status?.running && status.section ? ` (${status.section})` : ""}
        </p>
      </div>
      <p className="mt-3 text-sm text-white/60">Selects the next discovery run and filters saved comparisons. Kafka must already be running.</p>
      {(error || statusError) && <p className="mt-3 text-sm text-cost" role="alert">{error || statusError}</p>}
      <details className="mt-4 text-sm text-white/65">
        <summary className="cursor-pointer">Run details</summary>
        <p className="mt-3 text-white/60">WebSocket status logs every 10 seconds in New York time, with data counts and the latest received book. Prices arrive when the exchange sends updates.</p>
        <pre className="mt-2 overflow-auto whitespace-pre-wrap">{status?.websockets || "Waiting for WebSocket status."}</pre>
        <pre className="mt-3 max-h-64 overflow-auto whitespace-pre-wrap">{status?.log || "No run started yet."}</pre>
      </details>
    </section>
  );
}
