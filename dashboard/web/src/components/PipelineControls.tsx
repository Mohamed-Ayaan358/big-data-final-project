import { useEffect, useState } from "react";

type Status = {
  enabled: boolean; running: boolean; state: string; section: string | null; log: string;
};

export function PipelineControls({ section, onSection }: {
  section: string; onSection: (section: string) => void;
}) {
  const [status, setStatus] = useState<Status | null>(null);
  const [pending, setPending] = useState(false);
  const [error, setError] = useState("");

  useEffect(() => {
    let mounted = true;
    const refresh = async () => {
      try {
        const response = await fetch("/api/pipeline", { cache: "no-store" });
        if (!response.ok) throw new Error("Could not read pipeline status.");
        const data = await response.json() as Status;
        if (mounted) setStatus(data);
      } catch (reason) {
        if (mounted) setError(reason instanceof Error ? reason.message : "Could not read pipeline status.");
      }
    };
    void refresh();
    const timer = setInterval(() => void refresh(), 3000);
    return () => { mounted = false; clearInterval(timer); };
  }, []);

  async function control(action: "start" | "stop") {
    setPending(true);
    setError("");
    try {
      const response = await fetch(`/api/pipeline/${action}`, {
        method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify({ section }),
      });
      const data = await response.json();
      if (!response.ok) throw new Error(data.error ?? "Pipeline request failed.");
      setStatus(data as Status);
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
          <select className="field" value={section} onChange={(event) => onSection(event.target.value)}>
            <option value="sports">Sports</option>
            <option value="politics">Politics</option>
            <option value="all">All</option>
          </select>
        </label>
        <button className="pill-btn" disabled={pending || !status?.enabled || status.running}
          onClick={() => void control("start")}>Start live updates</button>
        <button className="pill-btn" disabled={pending || !status?.running}
          onClick={() => void control("stop")}>Stop live updates</button>
        <p className="pb-3 text-sm text-white/65" role="status">
          Pipeline: {status?.state ?? "loading"}{status?.running && status.section ? ` (${status.section})` : ""}
        </p>
      </div>
      <p className="mt-3 text-sm text-white/60">Selects the next discovery run and filters saved comparisons. Kafka must already be running.</p>
      {error && <p className="mt-3 text-sm text-cost" role="alert">{error}</p>}
      <details className="mt-4 text-sm text-white/65">
        <summary className="cursor-pointer">Run details</summary>
        <pre className="mt-3 max-h-64 overflow-auto whitespace-pre-wrap">{status?.log || "No run started yet."}</pre>
      </details>
    </section>
  );
}
