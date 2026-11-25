import { useEffect, useState } from "react";
import { ChevronDown } from "lucide-react";
import type { MatchedPair } from "../lib";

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
type SectionOption = { value: string; label: string; sources: string[] };

export function PipelineControls({ section, onSection, matches, matchesLoaded, onDiscoveryFinished }: {
  section: string;
  onSection: (section: string) => void;
  matches: MatchedPair[];
  matchesLoaded: boolean;
  onDiscoveryFinished: () => void;
}) {
  const [status, setStatus] = useState<PipelineStatus | null>(null);
  const [pending, setPending] = useState(false);
  const [error, setError] = useState("");
  const [statusError, setStatusError] = useState("");
  const [sections, setSections] = useState<SectionOption[]>([]);
  const [discovery, setDiscovery] = useState<PipelineStatus | null>(null);
  const [sectionSearch, setSectionSearch] = useState("");
  const [catalogError, setCatalogError] = useState("");
  const [beforeRefresh, setBeforeRefresh] = useState<{ section: string; ids: Set<string> } | null>(null);
  const savedHere = matches.filter((pair) => section === "all" || pair.section === section);
  const sectionLabel = sections.find((option) => option.value === section)?.label ?? section;
  const canCompare = beforeRefresh?.section === section;
  const newCount = canCompare ? savedHere.filter((pair) => !beforeRefresh.ids.has(pair.match_id)).length : 0;

  // Read newly saved pairs as soon as discovery finishes, rather than waiting
  // for the normal 15-second screen refresh.
  useEffect(() => {
    if (discovery?.state === "finished") onDiscoveryFinished();
  }, [discovery?.state, onDiscoveryFinished]);

  useEffect(() => {
    let mounted = true;
    const refreshStatus = async () => {
      try {
        const responses = await Promise.all(["/api/pipeline", "/api/discovery"].map(
          (path) => fetch(path, { cache: "no-store" })
        ));
        if (responses.some((response) => !response.ok)) throw new Error("Could not read pipeline status.");
        const [data, discoveryStatus] = await Promise.all(responses.map((response) => response.json()));
        if (mounted) {
          setStatus(data as PipelineStatus);
          setDiscovery(discoveryStatus as PipelineStatus);
          setStatusError("");
        }
      } catch (reason) {
        if (mounted) setStatusError(reason instanceof Error ? reason.message : "Could not read pipeline status.");
      }
    };
    void refreshStatus();
    const timer = setInterval(() => void refreshStatus(), STATUS_REFRESH_MS);
    return () => { mounted = false; clearInterval(timer); };
  }, []);

  // The catalog can contain thousands of source tags. Reload only when a
  // discovery job changes state, rather than downloading it every status tick.
  useEffect(() => {
    let mounted = true;
    void (async () => {
      try {
        const response = await fetch("/api/sections", { cache: "no-store" });
        if (!response.ok) throw new Error("Could not read saved sections.");
        const catalog = await response.json();
        if (mounted) { setSections(catalog.sections as SectionOption[]); setCatalogError(""); }
      } catch (reason) {
        if (mounted) setCatalogError(reason instanceof Error ? reason.message : "Could not read saved sections.");
      }
    })();
    return () => { mounted = false; };
  }, [discovery?.state]);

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

  async function discover(action: "sections" | "markets") {
    const baseline = matchesLoaded ? { section, ids: new Set(matches.map((pair) => pair.match_id)) } : null;
    setPending(true);
    setError("");
    try {
      const response = await fetch(`/api/discovery/${action}`, {
        method: "POST", headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ section }),
      });
      const data = await response.json();
      if (!response.ok) throw new Error(data.error ?? "Discovery request failed.");
      if (action === "markets") setBeforeRefresh(baseline);
      setDiscovery(data as PipelineStatus);
    } catch (reason) {
      setError(reason instanceof Error ? reason.message : "Discovery request failed.");
    } finally {
      setPending(false);
    }
  }

  return (
    <section className="wrap pt-8" aria-label="Pipeline controls">
      <div className="flex flex-wrap items-end gap-4">
        <label className="flex w-full min-w-0 flex-col gap-1.5 sm:w-72">
          <span className="label">Section</span>
          <input className="field" aria-label="Filter sections" placeholder="Filter sections…"
            value={sectionSearch} onChange={(event) => setSectionSearch(event.target.value)} />
          <div className="relative">
            <select className="field w-full appearance-none pr-10" value={section} onChange={(event) => onSection(event.target.value)}>
              {sections.filter((option) => option.value === section || option.value === "all" || option.label.toLowerCase().includes(sectionSearch.toLowerCase())).map((option) => (
                <option key={option.value} value={option.value}>{option.label}{option.sources.length === 1 ? ` (${option.sources[0]})` : ""}</option>
              ))}
            </select>
            <ChevronDown className="pointer-events-none absolute right-3 top-1/2 h-4 w-4 -translate-y-1/2 text-white/60" aria-hidden />
          </div>
        </label>
        <button className="pill-btn" disabled={pending || !status?.enabled || status.running}
          onClick={() => void controlPipeline("start")}>Start live updates</button>
        <button className="pill-btn" disabled={pending || !status?.running}
          onClick={() => void controlPipeline("stop")}>Stop live updates</button>
        <button className="pill-btn" disabled={pending || !discovery?.enabled || discovery.running}
          onClick={() => void discover("sections")}>Find sections</button>
        <button className="pill-btn" disabled={pending || !discovery?.enabled || discovery.running}
          onClick={() => void discover("markets")}>Refresh contracts</button>
        <p className="pb-3 text-sm text-white/65" role="status">
          Pipeline: {status?.state ?? "loading"}{status?.running && status.section ? ` (${status.section})` : ""}
        </p>
      </div>
      <p className="mt-3 text-sm text-white/60">Find sections refreshes search sections shared by both exchanges. Refresh contracts finds and saves pairs even with live updates stopped. Start live updates afterward for prices. Running WebSockets pick up new pairs automatically. Kafka must already be running.</p>
      <p className="mt-2 text-sm text-white/65" role="status">Discovery: {discovery?.state ?? "loading"}{discovery?.running && discovery.section ? ` (${discovery.section})` : ""}</p>
      <p className="mt-2 text-sm text-white/80" role="status">
        {sectionLabel}: {matchesLoaded ? `${savedHere.length} saved candidate pairs` : "loading saved pairs…"}
        {matchesLoaded && canCompare && <span className="text-white/60"> · {newCount} added since this refresh began · {savedHere.length - newCount} previously saved</span>}
      </p>
      {(error || statusError || catalogError) && <p className="mt-3 text-sm text-cost" role="alert">{error || statusError || catalogError}</p>}
      <details className="mt-4 text-sm text-white/65">
        <summary className="cursor-pointer">Run details</summary>
        <h3 className="mt-5 font-medium text-white">WebSocket status</h3>
        <p className="mt-3 text-white/60">WebSocket status logs every 10 seconds in New York time, with data counts and the latest received book. Prices arrive when the exchange sends updates.</p>
        <pre className="mt-2 overflow-auto whitespace-pre-wrap">{status?.websockets || "Waiting for WebSocket status."}</pre>
        <h3 className="mt-5 font-medium text-white">Pipeline log</h3>
        <pre className="mt-3 max-h-64 overflow-auto whitespace-pre-wrap">{status?.log || "No run started yet."}</pre>
        <h3 className="mt-5 font-medium text-white">Section discovery and contract refresh</h3>
        <pre className="mt-3 max-h-64 overflow-auto whitespace-pre-wrap">{discovery?.log || "No discovery run started yet."}</pre>
      </details>
    </section>
  );
}
