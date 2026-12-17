"use client";

import { FormEvent, useCallback, useRef, useState } from "react";

const API_URL = process.env.NEXT_PUBLIC_API_URL || "http://localhost:8000";

const scenarios = [
  {
    id: "payment-502",
    title: "Payment-Service 502 Spike after v2.4.1 deploy",
    label: "Payment 502 spike",
    detail: "Elevated errors after a release"
  },
  {
    id: "auth-redis",
    title: "Auth-Service Redis Connection Exhaustion",
    label: "Auth Redis exhaustion",
    detail: "Token service connection pool saturated"
  }
];

type TimelineEvent = {
  type: string;
  name?: string;
  tool?: string | null;
  input?: Record<string, unknown> | null;
  output?: unknown;
  message?: string | null;
  step_count?: number;
};

type Report = {
  title: string;
  summary: string;
  root_cause: string;
  severity: string;
  affected_service: string;
  confidence: number;
  evidence: string[];
  recommended_actions: string[];
  rollback_recommended: boolean;
  target_version?: string | null;
};

type Telemetry = {
  latency_ms: number;
  tokens: number;
  steps: number;
  model: string;
};

type StreamMessage = {
  type: string;
  run_id?: string;
  incident?: string;
  status?: string;
  report?: Report | null;
  telemetry?: Telemetry;
  rollback_result?: unknown;
  message?: string;
  detail?: string;
} & TimelineEvent;

function pretty(value: unknown) {
  return JSON.stringify(value ?? null, null, 2);
}

export default function Home() {
  const [incident, setIncident] = useState("");
  const [events, setEvents] = useState<TimelineEvent[]>([]);
  const [report, setReport] = useState<Report | null>(null);
  const [telemetry, setTelemetry] = useState<Telemetry | null>(null);
  const [runId, setRunId] = useState<string | null>(null);
  const [status, setStatus] = useState("idle");
  const [error, setError] = useState("");
  const [busy, setBusy] = useState(false);
  const abortRef = useRef<AbortController | null>(null);
  const scenarioRef = useRef<string | null>(null);

  const handleMessage = useCallback((message: StreamMessage) => {
    if (message.type === "started" && message.run_id) {
      setRunId(message.run_id);
      setStatus("investigating");
      return;
    }
    if (message.type === "step" || message.type === "approval_required") {
      setEvents((current) => [...current, message]);
      if (message.type === "approval_required") setStatus("awaiting_approval");
      return;
    }
    if (message.type === "complete") {
      if (message.report) setReport(message.report);
      if (message.telemetry) setTelemetry(message.telemetry);
      setStatus(message.status || "completed");
      if (message.rollback_result) {
        setEvents((current) => [
          ...current,
          {
            type: "step",
            name: "Rollback result",
            tool: "rollback_deployment",
            output: message.rollback_result
          }
        ]);
      }
      return;
    }
    if (message.type === "error") {
      setError(message.message || "The investigation could not be completed.");
      setStatus("error");
    }
  }, []);

  const consumeStream = useCallback(
    async (response: Response) => {
      if (!response.ok) {
        const body = await response.json().catch(() => null);
        throw new Error(body?.detail || `Request failed (${response.status})`);
      }
      if (!response.body) throw new Error("Streaming is unavailable in this browser.");
      const reader = response.body.getReader();
      const decoder = new TextDecoder();
      let buffer = "";
      while (true) {
        const { value, done } = await reader.read();
        if (done) break;
        buffer += decoder.decode(value, { stream: true });
        const chunks = buffer.split("\n\n");
        buffer = chunks.pop() || "";
        for (const chunk of chunks) {
          const line = chunk.split("\n").find((item) => item.startsWith("data: "));
          if (line) handleMessage(JSON.parse(line.slice(6)) as StreamMessage);
        }
      }
      if (buffer.trim()) {
        const line = buffer.split("\n").find((item) => item.startsWith("data: "));
        if (line) handleMessage(JSON.parse(line.slice(6)) as StreamMessage);
      }
    },
    [handleMessage]
  );

  const startInvestigation = useCallback(
    async (scenarioId: string | null = null) => {
      const description = incident.trim();
      if (!scenarioId && description.length < 5) {
        setError("Enter an incident description of at least five characters.");
        return;
      }
      abortRef.current?.abort();
      const controller = new AbortController();
      abortRef.current = controller;
      scenarioRef.current = scenarioId;
      setBusy(true);
      setError("");
      setEvents([]);
      setReport(null);
      setTelemetry(null);
      setRunId(null);
      setStatus("connecting");
      try {
        const response = await fetch(`${API_URL}/api/investigate`, {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({
            incident: scenarioId
              ? scenarios.find((item) => item.id === scenarioId)?.title
              : description,
            scenario_id: scenarioId
          }),
          signal: controller.signal
        });
        await consumeStream(response);
      } catch (reason) {
        if (reason instanceof DOMException && reason.name === "AbortError") {
          setStatus("stopped");
        } else {
          setError(reason instanceof Error ? reason.message : "Unable to reach the backend.");
          setStatus("error");
        }
      } finally {
        if (abortRef.current === controller) {
          abortRef.current = null;
          setBusy(false);
        }
      }
    },
    [consumeStream, incident]
  );

  const handleSubmit = (event: FormEvent<HTMLFormElement>) => {
    event.preventDefault();
    void startInvestigation();
  };

  const decide = async (decision: "approve" | "reject") => {
    if (!runId) return;
    const controller = new AbortController();
    abortRef.current = controller;
    setBusy(true);
    setError("");
    setStatus(decision === "approve" ? "executing" : "rejecting");
    try {
      const response = await fetch(`${API_URL}/api/approve`, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ run_id: runId, decision }),
        signal: controller.signal
      });
      await consumeStream(response);
    } catch (reason) {
      if (reason instanceof DOMException && reason.name === "AbortError") {
        setStatus("stopped");
      } else {
        setError(reason instanceof Error ? reason.message : "Approval request failed.");
        setStatus("error");
      }
    } finally {
      if (abortRef.current === controller) {
        abortRef.current = null;
        setBusy(false);
      }
    }
  };

  const stop = () => abortRef.current?.abort();
  const retry = () => void startInvestigation(scenarioRef.current);
  const waitingForApproval = status === "awaiting_approval";
  const canRetry = status === "error" || status === "stopped";

  const isRunning = busy && status !== "executing" && status !== "rejecting";
  const statusLabel = status.replaceAll("_", " ");

  return (
    <main className="min-h-screen px-4 pb-10 sm:px-6 lg:px-10">
      <header className="sticky top-0 z-20 -mx-4 border-b border-[#1F2937] bg-[#0B0F19]/90 px-4 backdrop-blur-xl sm:-mx-6 sm:px-6 lg:-mx-10 lg:px-10">
        <div className="mx-auto flex h-[68px] max-w-[1440px] items-center justify-between gap-4">
          <div className="flex min-w-0 items-center gap-3">
            <div className="grid h-9 w-9 shrink-0 place-items-center rounded-xl border border-emerald-400/20 bg-emerald-400/10 text-emerald-300">
              <svg viewBox="0 0 24 24" fill="none" className="h-5 w-5" aria-hidden="true">
                <path d="M12 3.5 14.4 9.6 20.5 12l-6.1 2.4L12 20.5l-2.4-6.1L3.5 12l6.1-2.4L12 3.5Z" stroke="currentColor" strokeWidth="1.5" strokeLinejoin="round" />
                <path d="m18.7 3.5.8 2 2 .8-2 .8-.8 2-.8-2-2-.8 2-.8.8-2Z" fill="currentColor" />
              </svg>
            </div>
            <div className="min-w-0">
              <p className="truncate text-[15px] font-semibold tracking-tight text-white">IncidentIQ</p>
              <p className="hidden text-[11px] text-slate-500 sm:block">Incident response workspace</p>
            </div>
          </div>
          <div className="hidden rounded-full border border-[#1F2937] bg-[#111827] px-3 py-1.5 font-mono text-[11px] text-slate-400 md:block">
            LangGraph <span className="px-1 text-slate-600">·</span> MCP <span className="px-1 text-slate-600">·</span> Gemini
          </div>
          <div className="flex shrink-0 items-center gap-2 rounded-full border border-emerald-400/15 bg-emerald-400/[0.06] px-3 py-1.5 text-xs font-medium text-emerald-300">
            <span className="status-pulse h-1.5 w-1.5 rounded-full bg-emerald-400" />
            <span className="hidden sm:inline">{busy ? "Agent active" : error ? "Needs attention" : "Systems operational"}</span>
            <span className="sm:hidden">{busy ? "Active" : error ? "Attention" : "Operational"}</span>
          </div>
        </div>
      </header>

      <div className="mx-auto max-w-[1440px] pt-8 sm:pt-10">
        <div className="mb-7 flex flex-col justify-between gap-5 md:flex-row md:items-end">
          <div>
            <div className="mb-3 flex items-center gap-2 text-[11px] font-medium uppercase tracking-[0.16em] text-slate-500">
              <span>Workspace</span><span className="text-slate-700">/</span><span className="text-slate-400">Incident command</span>
            </div>
            <h1 className="text-2xl font-semibold tracking-tight text-white sm:text-[30px]">Incident command center</h1>
            <p className="mt-2 max-w-2xl text-sm leading-6 text-slate-400">
              Investigate live signals, trace root causes, and keep every production fix under operator control.
            </p>
          </div>
          <div className="flex items-center gap-2 self-start rounded-lg border border-[#1F2937] bg-[#111827] px-3 py-2 text-xs text-slate-400 md:self-auto">
            <span className={`h-1.5 w-1.5 rounded-full ${error ? "bg-rose-400" : busy ? "animate-pulse bg-sky-400" : "bg-emerald-400"}`} />
            <span className="capitalize">{statusLabel === "idle" ? "Ready for investigation" : statusLabel}</span>
          </div>
        </div>

        <div className="grid items-start gap-5 lg:grid-cols-[minmax(300px,0.78fr)_minmax(0,1.62fr)]">
          <aside className="space-y-4">
            <section className="overflow-hidden rounded-xl border border-[#1F2937] bg-[#111827]">
              <div className="border-b border-[#1F2937] px-5 py-4">
                <div className="flex items-center justify-between">
                  <div>
                    <h2 className="text-sm font-semibold text-slate-100">System status</h2>
                    <p className="mt-1 text-xs text-slate-500">Incident response agent</p>
                  </div>
                  <span className={`rounded-md border px-2 py-1 text-[10px] font-semibold uppercase tracking-wider ${error ? "border-rose-400/20 bg-rose-400/[0.07] text-rose-300" : busy ? "border-sky-400/20 bg-sky-400/[0.07] text-sky-300" : "border-emerald-400/20 bg-emerald-400/[0.07] text-emerald-300"}`}>
                    {error ? "Attention" : busy ? "Investigating" : "Operational"}
                  </span>
                </div>
              </div>
              <div className="grid grid-cols-2 divide-x divide-[#1F2937]">
                {[
                  ["Latency", telemetry ? `${telemetry.latency_ms} ms` : "—"],
                  ["Tokens", telemetry ? String(telemetry.tokens) : "—"],
                  ["Steps", telemetry ? String(telemetry.steps) : "—"],
                  ["Runtime", telemetry?.model || "Ready"]
                ].map(([label, value]) => (
                  <div key={label} className="border-b border-[#1F2937] px-5 py-3.5 last:border-b-0 [&:nth-last-child(2)]:border-b-0">
                    <p className="text-[10px] font-medium uppercase tracking-wider text-slate-500">{label}</p>
                    <p className="mt-1 truncate text-sm font-semibold text-slate-200">{value}</p>
                  </div>
                ))}
              </div>
            </section>

            <section className="rounded-xl border border-[#1F2937] bg-[#111827] p-5">
              <div className="mb-4 flex items-start justify-between gap-3">
                <div>
                  <h2 className="text-sm font-semibold text-slate-100">Trigger an incident</h2>
                  <p className="mt-1 text-xs leading-5 text-slate-500">Select a signal to start an investigation.</p>
                </div>
                <span className="rounded-md border border-[#1F2937] bg-[#0B0F19] px-2 py-1 text-[10px] font-medium text-slate-500">2 PRESETS</span>
              </div>

              <div className="space-y-2.5">
                {scenarios.map((scenario) => {
                  const isCritical = scenario.id === "payment-502";
                  return (
                    <button
                      key={scenario.id}
                      type="button"
                      disabled={busy}
                      onClick={() => void startInvestigation(scenario.id)}
                      className="group w-full rounded-lg border border-[#1F2937] bg-[#0B0F19]/55 p-3.5 text-left transition duration-200 hover:-translate-y-0.5 hover:border-slate-600 hover:bg-[#0B0F19] disabled:cursor-not-allowed disabled:opacity-50"
                    >
                      <div className="mb-3 flex items-center justify-between">
                        <span className={`grid h-8 w-8 place-items-center rounded-lg ${isCritical ? "bg-rose-400/10 text-rose-300" : "bg-amber-400/10 text-amber-300"}`}>
                          {isCritical ? (
                            <svg viewBox="0 0 20 20" fill="none" className="h-4 w-4" aria-hidden="true">
                              <path d="M10 2.5 18 16H2L10 2.5Z" stroke="currentColor" strokeWidth="1.4" strokeLinejoin="round" />
                              <path d="M10 7v4m0 2.3v.1" stroke="currentColor" strokeWidth="1.5" strokeLinecap="round" />
                            </svg>
                          ) : (
                            <svg viewBox="0 0 20 20" fill="none" className="h-4 w-4" aria-hidden="true">
                              <path d="M10 2.5a7.5 7.5 0 1 0 7.5 7.5" stroke="currentColor" strokeWidth="1.5" strokeLinecap="round" />
                              <path d="M10 5.5v4.8l3.2 1.8M14.2 2.8v3.8H18" stroke="currentColor" strokeWidth="1.5" strokeLinecap="round" strokeLinejoin="round" />
                            </svg>
                          )}
                        </span>
                        <span className={`rounded border px-1.5 py-0.5 text-[9px] font-bold tracking-wider ${isCritical ? "border-rose-400/20 bg-rose-400/[0.07] text-rose-300" : "border-amber-400/20 bg-amber-400/[0.07] text-amber-300"}`}>
                          {isCritical ? "CRITICAL" : "WARNING"}
                        </span>
                      </div>
                      <span className="block text-[13px] font-medium leading-5 text-slate-200 transition group-hover:text-white">{scenario.label}</span>
                      <span className="mt-1 block text-xs leading-5 text-slate-500">{scenario.detail}</span>
                    </button>
                  );
                })}
              </div>

              <div className="my-4 flex items-center gap-3">
                <span className="h-px flex-1 bg-[#1F2937]" />
                <span className="text-[10px] uppercase tracking-wider text-slate-600">or describe an incident</span>
                <span className="h-px flex-1 bg-[#1F2937]" />
              </div>

              <form onSubmit={handleSubmit}>
                <label htmlFor="incident" className="mb-2 block text-xs font-medium text-slate-400">Incident details</label>
                <textarea
                  id="incident"
                  value={incident}
                  onChange={(event) => setIncident(event.target.value)}
                  placeholder="Describe the service, symptoms, and when they started…"
                  rows={4}
                  maxLength={2000}
                  disabled={busy}
                  className="w-full resize-y rounded-lg border border-[#1F2937] bg-[#0B0F19] px-3 py-2.5 text-[13px] leading-5 text-slate-200 transition placeholder:text-slate-600 focus:border-emerald-400/50 focus:outline-none disabled:opacity-60"
                />
                <div className="mt-2.5 flex flex-wrap items-center justify-between gap-2">
                  <span className="text-[10px] text-slate-600">{incident.length}/2000</span>
                  <div className="flex items-center gap-2">
                    {busy ? (
                      <button
                        type="button"
                        onClick={stop}
                        className="inline-flex items-center gap-2 rounded-lg border border-rose-400/25 px-3 py-2 text-xs font-medium text-rose-300 transition hover:border-rose-400/50 hover:bg-rose-400/[0.06]"
                      >
                        <span className="h-1.5 w-1.5 rounded-sm bg-rose-400" />
                        Stop generation
                      </button>
                    ) : (
                      <button
                        type="submit"
                        className="inline-flex items-center gap-2 rounded-lg bg-emerald-500 px-3.5 py-2 text-xs font-semibold text-[#07120e] transition hover:bg-emerald-400 focus-visible:outline-emerald-300"
                      >
                        Investigate
                        <svg viewBox="0 0 16 16" fill="none" className="h-3.5 w-3.5" aria-hidden="true">
                          <path d="M3 8h10m-4-4 4 4-4 4" stroke="currentColor" strokeWidth="1.5" strokeLinecap="round" strokeLinejoin="round" />
                        </svg>
                      </button>
                    )}
                    {canRetry && !busy && (
                      <button type="button" onClick={retry} className="rounded-lg border border-[#1F2937] px-3 py-2 text-xs font-medium text-slate-300 transition hover:border-slate-600 hover:bg-white/[0.03]">
                        Retry
                      </button>
                    )}
                  </div>
                </div>
              </form>
            </section>

            <div className="rounded-xl border border-[#1F2937] bg-[#111827]/65 px-4 py-3.5">
              <div className="flex items-start gap-3">
                <svg viewBox="0 0 20 20" fill="none" className="mt-0.5 h-4 w-4 shrink-0 text-slate-500" aria-hidden="true">
                  <path d="M10 2.5 17 5v4.8c0 3.7-2.5 6.3-7 7.7-4.5-1.4-7-4-7-7.7V5l7-2.5Z" stroke="currentColor" strokeWidth="1.3" strokeLinejoin="round" />
                  <path d="m7.2 9.8 1.8 1.8 3.8-4" stroke="currentColor" strokeWidth="1.4" strokeLinecap="round" strokeLinejoin="round" />
                </svg>
                <div>
                  <p className="text-xs font-medium text-slate-300">Human-controlled remediation</p>
                  <p className="mt-1 text-[11px] leading-5 text-slate-500">No production action runs without your explicit approval.</p>
                </div>
              </div>
            </div>
          </aside>

          <section className="min-w-0 space-y-4">
            {error && (
              <div role="alert" className="flex items-start justify-between gap-4 rounded-xl border border-rose-400/20 bg-rose-400/[0.06] px-4 py-3.5 text-sm text-rose-200">
                <div className="flex gap-3">
                  <span className="grid h-5 w-5 shrink-0 place-items-center rounded-full border border-rose-300/30 text-xs font-semibold">!</span>
                  <div><p className="font-medium">Investigation needs attention</p><p className="mt-1 text-xs leading-5 text-rose-200/70">{error}</p></div>
                </div>
                {!busy && <button onClick={retry} className="shrink-0 rounded-md border border-rose-300/20 px-2.5 py-1.5 text-xs font-medium transition hover:bg-rose-300/10">Retry</button>}
              </div>
            )}

            <section className="overflow-hidden rounded-xl border border-[#1F2937] bg-[#111827]">
              <div className="flex flex-wrap items-center justify-between gap-3 border-b border-[#1F2937] px-4 py-4 sm:px-5">
                <div className="flex items-center gap-3">
                  <div className="grid h-8 w-8 place-items-center rounded-lg border border-sky-400/15 bg-sky-400/[0.07] text-sky-300">
                    <svg viewBox="0 0 20 20" fill="none" className="h-4 w-4" aria-hidden="true">
                      <path d="M4 4.5h12M4 10h8m-8 5.5h12" stroke="currentColor" strokeWidth="1.5" strokeLinecap="round" />
                      <circle cx="14.5" cy="10" r="1.5" fill="currentColor" />
                    </svg>
                  </div>
                  <div>
                    <h2 className="text-sm font-semibold text-slate-100">Agent execution timeline</h2>
                    <p className="mt-0.5 text-[11px] text-slate-500">Tool calls and observations, streamed live</p>
                  </div>
                </div>
                <span className="inline-flex items-center gap-1.5 rounded-md border border-[#1F2937] bg-[#0B0F19] px-2.5 py-1.5 text-[10px] font-medium capitalize text-slate-400">
                  {isRunning && <span className="h-1.5 w-1.5 animate-pulse rounded-full bg-sky-400" />}
                  {statusLabel === "idle" ? "Waiting for run" : statusLabel}
                </span>
              </div>
              {events.length === 0 ? (
                <div className="grid min-h-[225px] place-items-center px-6 py-10 text-center">
                  <div>
                    {isRunning ? (
                      <div className="mx-auto mb-4 grid h-11 w-11 place-items-center rounded-xl border border-sky-400/15 bg-sky-400/[0.06]">
                        <span className="animate-spin-slow h-5 w-5 rounded-full border-2 border-sky-300/20 border-t-sky-300" />
                      </div>
                    ) : (
                      <div className="mx-auto mb-4 grid h-11 w-11 place-items-center rounded-xl border border-[#1F2937] bg-[#0B0F19] text-slate-500">
                        <svg viewBox="0 0 20 20" fill="none" className="h-5 w-5" aria-hidden="true">
                          <path d="M5 4.5h10M5 8.5h10M5 12.5h6" stroke="currentColor" strokeWidth="1.4" strokeLinecap="round" />
                          <path d="M13.5 13.5 15 15l3-3" stroke="currentColor" strokeWidth="1.4" strokeLinecap="round" strokeLinejoin="round" />
                        </svg>
                      </div>
                    )}
                    <p className="text-sm font-medium text-slate-300">{isRunning ? "Connecting to agent…" : "No execution data yet"}</p>
                    <p className="mx-auto mt-1.5 max-w-sm text-xs leading-5 text-slate-500">
                      {isRunning ? "Your incident has been queued. Tool activity will appear here as it runs." : "Choose a preset scenario or describe an incident to inspect logs, deployments, and metrics."}
                    </p>
                  </div>
                </div>
              ) : (
                <ol className="divide-y divide-[#1F2937]/80">
                  {events.map((event, index) => (
                    <li key={`${event.type}-${index}`} className="px-4 py-4 sm:px-5">
                      <div className="flex gap-3.5">
                        <div className="flex w-7 shrink-0 flex-col items-center">
                          <span className={`grid h-7 w-7 place-items-center rounded-full border text-[10px] font-semibold ${event.type === "approval_required" ? "border-amber-400/25 bg-amber-400/[0.08] text-amber-300" : "border-emerald-400/20 bg-emerald-400/[0.06] text-emerald-300"}`}>
                            {String(index + 1).padStart(2, "0")}
                          </span>
                          {index < events.length - 1 && <span className="mt-1.5 w-px flex-1 bg-[#263244]" />}
                        </div>
                        <div className="min-w-0 flex-1 pt-0.5">
                          <div className="flex flex-wrap items-center justify-between gap-2">
                            <h3 className="text-[13px] font-medium text-slate-200">{event.name}</h3>
                            {event.tool && <span className="rounded border border-[#263244] bg-[#0B0F19] px-2 py-1 font-mono text-[10px] text-sky-300">MCP / {event.tool}</span>}
                          </div>
                          {event.message && <p className="mt-1 text-xs leading-5 text-slate-500">{event.message}</p>}
                          {(event.input || event.output !== undefined) && (
                            <details className="group mt-3 overflow-hidden rounded-lg border border-[#1F2937] bg-[#0B0F19]/75">
                              <summary className="flex cursor-pointer list-none items-center justify-between px-3 py-2.5 text-[11px] text-slate-400 transition hover:text-slate-200">
                                <span className="flex items-center gap-2">
                                  <svg viewBox="0 0 16 16" fill="none" className="h-3.5 w-3.5 text-slate-500" aria-hidden="true">
                                    <path d="M3 3h10v10H3zM5.5 6h5m-5 2h5m-5 2h3" stroke="currentColor" strokeWidth="1.1" strokeLinecap="round" strokeLinejoin="round" />
                                  </svg>
                                  Inspect tool input &amp; output
                                </span>
                                <span className="text-[10px] text-slate-600 transition group-open:rotate-180">⌄</span>
                              </summary>
                              <div className="grid gap-px border-t border-[#1F2937] bg-[#1F2937] md:grid-cols-2">
                                {event.input && (
                                  <div className="min-w-0 bg-[#0b101a] p-3">
                                    <p className="mb-2 text-[9px] font-semibold uppercase tracking-[0.15em] text-slate-600">Input arguments</p>
                                    <pre className="max-h-52 overflow-auto whitespace-pre-wrap break-words font-mono text-[10px] leading-[1.65] text-slate-400">{pretty(event.input)}</pre>
                                  </div>
                                )}
                                {event.output !== undefined && (
                                  <div className="min-w-0 bg-[#0b101a] p-3">
                                    <p className="mb-2 text-[9px] font-semibold uppercase tracking-[0.15em] text-slate-600">JSON result</p>
                                    <pre className="max-h-52 overflow-auto whitespace-pre-wrap break-words font-mono text-[10px] leading-[1.65] text-emerald-200/75">{pretty(event.output)}</pre>
                                  </div>
                                )}
                              </div>
                            </details>
                          )}
                        </div>
                      </div>
                    </li>
                  ))}
                </ol>
              )}
              {isRunning && (
                <div className="flex items-center gap-2.5 border-t border-[#1F2937] bg-sky-400/[0.025] px-5 py-3 text-xs text-sky-200/80">
                  <span className="animate-spin-slow h-3.5 w-3.5 rounded-full border border-sky-300/20 border-t-sky-300" />
                  Agent is analyzing telemetry…
                </div>
              )}
            </section>

            {waitingForApproval && (
              <section className="overflow-hidden rounded-xl border border-amber-400/20 bg-[#111827]">
                <div className="flex items-start gap-3 border-b border-amber-400/10 bg-amber-400/[0.035] px-4 py-4 sm:px-5">
                  <div className="grid h-8 w-8 shrink-0 place-items-center rounded-lg border border-amber-300/20 bg-amber-300/[0.08] text-amber-300">
                    <svg viewBox="0 0 20 20" fill="none" className="h-4 w-4" aria-hidden="true">
                      <path d="M10 2.5 18 16H2L10 2.5Z" stroke="currentColor" strokeWidth="1.4" strokeLinejoin="round" />
                      <path d="M10 7v4m0 2.3v.1" stroke="currentColor" strokeWidth="1.5" strokeLinecap="round" />
                    </svg>
                  </div>
                  <div className="min-w-0 flex-1">
                    <div className="flex flex-wrap items-center gap-2">
                      <h2 className="text-sm font-semibold text-slate-100">Approval required</h2>
                      <span className="rounded border border-amber-300/20 bg-amber-300/[0.07] px-1.5 py-0.5 text-[9px] font-bold tracking-wider text-amber-300">HUMAN IN THE LOOP</span>
                    </div>
                    <p className="mt-1 text-xs leading-5 text-slate-400">Review the proposed fix. No deployment change will run until you approve.</p>
                  </div>
                </div>
                <div className="p-4 sm:p-5">
                  <div className="rounded-lg border border-[#263244] bg-[#0B0F19] px-3.5 py-3">
                    <p className="mb-1.5 text-[9px] font-semibold uppercase tracking-[0.15em] text-slate-600">Proposed remediation</p>
                    <p className="break-all font-mono text-xs leading-5 text-slate-300">
                      <span className="text-sky-300">rollback_deployment</span>({report?.affected_service}, <span className="text-emerald-300">{report?.target_version}</span>)
                    </p>
                  </div>
                  <div className="mt-3 flex flex-col-reverse gap-2 sm:flex-row sm:justify-end">
                    <button
                      onClick={() => void decide("reject")}
                      disabled={busy}
                      className="rounded-lg border border-rose-400/25 px-4 py-2.5 text-xs font-semibold text-rose-300 transition hover:border-rose-400/50 hover:bg-rose-400/[0.06] disabled:cursor-not-allowed disabled:opacity-50"
                    >
                      Reject
                    </button>
                    <button
                      onClick={() => void decide("approve")}
                      disabled={busy}
                      className="inline-flex items-center justify-center gap-2 rounded-lg bg-[#10B981] px-4 py-2.5 text-xs font-semibold text-[#04120d] transition hover:bg-emerald-400 disabled:cursor-not-allowed disabled:opacity-50"
                    >
                      {busy ? <span className="animate-spin-slow h-3.5 w-3.5 rounded-full border-2 border-emerald-950/20 border-t-emerald-950" /> : null}
                      {busy ? "Processing…" : "Approve fix"}
                    </button>
                  </div>
                </div>
              </section>
            )}

            {report && (
              <article className="overflow-hidden rounded-xl border border-[#1F2937] bg-[#111827]">
                <div className="flex flex-wrap items-center justify-between gap-3 border-b border-[#1F2937] px-4 py-4 sm:px-5">
                  <div className="flex items-center gap-3">
                    <div className="grid h-8 w-8 place-items-center rounded-lg border border-violet-400/15 bg-violet-400/[0.07] text-violet-300">
                      <svg viewBox="0 0 20 20" fill="none" className="h-4 w-4" aria-hidden="true">
                        <path d="M3 15.5h3l2.2-5 2.7 2.5 2.1-6 1.5 3.5H17" stroke="currentColor" strokeWidth="1.4" strokeLinecap="round" strokeLinejoin="round" />
                      </svg>
                    </div>
                    <div>
                      <h2 className="text-sm font-semibold text-slate-100">Root cause analysis</h2>
                      <p className="mt-0.5 text-[11px] text-slate-500">{report.affected_service} <span className="px-1 text-slate-700">·</span> {Math.round(report.confidence * 100)}% confidence</p>
                    </div>
                  </div>
                  <span className={`rounded-md border px-2 py-1 text-[9px] font-bold tracking-wider ${report.severity.toLowerCase().includes("1") || report.severity.toLowerCase().includes("critical") ? "border-rose-400/20 bg-rose-400/[0.07] text-rose-300" : "border-amber-400/20 bg-amber-400/[0.07] text-amber-300"}`}>
                    {report.severity}
                  </span>
                </div>
                <div className="space-y-4 p-4 sm:p-5">
                  <div>
                    <h3 className="text-sm font-medium leading-6 text-slate-100">{report.title}</h3>
                    <p className="mt-1.5 text-xs leading-5 text-slate-400">{report.root_cause}</p>
                  </div>
                  <div className="overflow-hidden rounded-lg border border-[#263244] bg-[#0B0F19]">
                    <div className="flex items-center gap-1.5 border-b border-[#1F2937] px-3 py-2">
                      <span className="h-1.5 w-1.5 rounded-full bg-rose-400/70" />
                      <span className="h-1.5 w-1.5 rounded-full bg-amber-300/70" />
                      <span className="h-1.5 w-1.5 rounded-full bg-emerald-400/70" />
                      <span className="ml-2 font-mono text-[9px] text-slate-600">incident-evidence.log</span>
                    </div>
                    <div className="max-h-48 space-y-1 overflow-auto p-3">
                      {report.evidence.map((item, index) => (
                        <div key={index} className="flex gap-2 font-mono text-[10px] leading-[1.7]">
                          <span className="select-none text-slate-700">{String(index + 1).padStart(2, "0")}</span>
                          <span className="break-words text-slate-400">{item}</span>
                        </div>
                      ))}
                    </div>
                  </div>
                  <div>
                    <p className="mb-2 text-[9px] font-semibold uppercase tracking-[0.15em] text-slate-500">Recommended actions</p>
                    <ol className="space-y-2">
                      {report.recommended_actions.map((item, index) => (
                        <li key={index} className="flex gap-2.5 text-xs leading-5 text-slate-400">
                          <span className="font-mono text-[10px] text-slate-600">{String(index + 1).padStart(2, "0")}</span><span>{item}</span>
                        </li>
                      ))}
                    </ol>
                  </div>
                  {status === "rejected" && (
                    <div className="flex items-center gap-2 rounded-lg border border-rose-400/15 bg-rose-400/[0.04] px-3 py-2.5 text-xs text-rose-300">
                      <span className="h-1.5 w-1.5 rounded-full bg-rose-400" />Fix rejected. No deployment change was executed.
                    </div>
                  )}
                  {status === "completed" && (
                    <div className="flex items-center gap-2 rounded-lg border border-emerald-400/15 bg-emerald-400/[0.04] px-3 py-2.5 text-xs text-emerald-300">
                      <span className="h-1.5 w-1.5 rounded-full bg-emerald-400" />Investigation complete.
                    </div>
                  )}
                </div>
              </article>
            )}

            {!report && !waitingForApproval && (
              <div className="rounded-xl border border-dashed border-[#263244] bg-[#111827]/45 px-5 py-8 text-center sm:py-10">
                <div className="mx-auto mb-3 grid h-10 w-10 place-items-center rounded-xl border border-[#263244] bg-[#0B0F19] text-slate-600">
                  <svg viewBox="0 0 20 20" fill="none" className="h-5 w-5" aria-hidden="true">
                    <path d="M4 15.5V10m4 5.5V5m4 10.5V8m4 7.5V3.5" stroke="currentColor" strokeWidth="1.5" strokeLinecap="round" />
                  </svg>
                </div>
                <p className="text-sm font-medium text-slate-300">{isRunning ? "Building your incident report" : "Root cause analysis will appear here"}</p>
                <p className="mx-auto mt-1.5 max-w-md text-xs leading-5 text-slate-500">
                  {isRunning ? "The agent is correlating service logs, recent deployments, and operational metrics." : "Start an investigation to see correlated evidence, root cause, and recommended remediation."}
                </p>
                {isRunning && <span className="animate-spin-slow mx-auto mt-4 block h-4 w-4 rounded-full border-2 border-sky-300/20 border-t-sky-300" />}
              </div>
            )}
          </section>
        </div>

        <footer className="mt-8 flex flex-col items-center justify-between gap-2 border-t border-[#1F2937] pt-4 text-[10px] text-slate-600 sm:flex-row">
          <span>IncidentIQ <span className="px-1">·</span> Incident response workspace</span>
          <span>Simulated incident data <span className="px-1">·</span> Production changes require approval</span>
        </footer>
      </div>
    </main>
  );
}
