import { useEffect, useMemo, useRef, useState } from "react";
import {
  Broadcast,
  CaretDown,
  CaretUp,
  CheckCircle,
  Pause,
  Play,
  SkipBack,
  SkipForward,
  WarningCircle,
} from "@phosphor-icons/react";
import type {
  DockTab,
  RunDetail,
  RunEventsResponse,
  StrategyName,
  TelemetryEvent,
  VerifyResponse,
} from "../types";

interface TelemetryDockProps {
  activeTab: DockTab;
  onChangeTab: (tab: DockTab) => void;
  collapsed: boolean;
  onToggleCollapse: () => void;
  runDetail: RunDetail | null;
  runEvents: RunEventsResponse | null;
  runVerify: VerifyResponse | null;
  totalEventsCount: number;
  workers: number;
  strategy: StrategyName;
  replayIndex: number | null;
  onSetReplayIndex: (idx: number | null) => void;
  onSelectNode: (nodeId: string) => void;
}

interface Segment {
  node: string;
  worker: string;
  startMs: number;
  endMs: number;
  status: "running" | "succeeded" | "failed" | "retried";
  attempt: number;
}

function buildSegments(events: TelemetryEvent[]): { segments: Segment[]; maxMs: number } {
  const active = new Map<string, Segment>();
  const segments: Segment[] = [];
  let maxMs = 1;

  for (const ev of events) {
    if (!ev.node) continue;
    maxMs = Math.max(maxMs, ev.offset_ms || 0);
    if (ev.kind === "node_started") {
      active.set(ev.node, {
        node: ev.node,
        worker: ev.worker || "worker",
        startMs: ev.offset_ms,
        endMs: ev.offset_ms,
        status: "running",
        attempt: ev.attempt || 1,
      });
    } else if (ev.kind === "node_scheduled" && ev.error && active.has(ev.node)) {
      const prev = active.get(ev.node)!;
      prev.endMs = Math.max(ev.offset_ms, prev.startMs + 2);
      prev.status = "retried";
      segments.push(prev);
      active.set(ev.node, {
        node: ev.node,
        worker: ev.worker || prev.worker,
        startMs: ev.offset_ms,
        endMs: ev.offset_ms,
        status: "running",
        attempt: (ev.attempt || 1) + 1,
      });
    } else if (ev.kind === "node_succeeded" || ev.kind === "node_failed") {
      const seg = active.get(ev.node) || {
        node: ev.node,
        worker: ev.worker || "worker",
        startMs: ev.offset_ms,
        endMs: ev.offset_ms,
        status: "running" as const,
        attempt: ev.attempt || 1,
      };
      seg.worker = ev.worker || seg.worker;
      seg.endMs = Math.max(ev.offset_ms, seg.startMs + 2);
      seg.status = ev.kind === "node_succeeded" ? "succeeded" : "failed";
      segments.push(seg);
      active.delete(ev.node);
    }
  }

  for (const seg of active.values()) {
    seg.endMs = Math.max(maxMs, seg.startMs + 4);
    segments.push(seg);
  }
  return { segments, maxMs: Math.max(maxMs, 10) };
}

export function TelemetryDock({
  activeTab,
  onChangeTab,
  collapsed,
  onToggleCollapse,
  runDetail,
  runEvents,
  runVerify,
  totalEventsCount,
  workers,
  strategy,
  replayIndex,
  onSetReplayIndex,
  onSelectNode,
}: TelemetryDockProps) {
  const [playing, setPlaying] = useState(false);
  const timerRef = useRef<number | null>(null);
  const events = runEvents?.events || [];

  useEffect(() => {
    if (!playing) {
      if (timerRef.current !== null) {
        window.clearInterval(timerRef.current);
        timerRef.current = null;
      }
      return;
    }
    const maxIdx = events.length - 1;
    if (maxIdx < 0) {
      setPlaying(false);
      return;
    }
    let idx = replayIndex === null || replayIndex >= maxIdx ? 0 : replayIndex;
    onSetReplayIndex(idx);
    timerRef.current = window.setInterval(() => {
      idx += 1;
      if (idx > maxIdx) {
        setPlaying(false);
        onSetReplayIndex(null);
      } else {
        onSetReplayIndex(idx);
      }
    }, 320);

    return () => {
      if (timerRef.current !== null) {
        window.clearInterval(timerRef.current);
        timerRef.current = null;
      }
    };
  }, [playing, events.length]);

  const swimData = useMemo(() => buildSegments(events), [events]);

  const workersList = useMemo(() => {
    const map = new Map<string, Segment[]>();
    for (const w of runEvents?.workers || []) map.set(w, []);
    for (const s of swimData.segments) {
      if (!map.has(s.worker)) map.set(s.worker, []);
      map.get(s.worker)!.push(s);
    }
    return Array.from(map.entries()).sort((a, b) => a[0].localeCompare(b[0]));
  }, [runEvents?.workers, swimData.segments]);

  const tabs: Array<{ id: DockTab; label: string }> = [
    { id: "swimlanes", label: "Worker Swimlanes" },
    { id: "replay", label: "Replay Scrubber" },
    { id: "invariants", label: "5 Invariants" },
    { id: "outputs", label: "Outputs & Events" },
  ];

  const handleTabKeyDown = (e: React.KeyboardEvent, idx: number) => {
    let next = idx;
    if (e.key === "ArrowRight") next = (idx + 1) % tabs.length;
    else if (e.key === "ArrowLeft") next = (idx - 1 + tabs.length) % tabs.length;
    else if (e.key === "Home") next = 0;
    else if (e.key === "End") next = tabs.length - 1;
    else return;
    e.preventDefault();
    onChangeTab(tabs[next].id);
  };

  return (
    <section className="panel-pane" aria-label="Execution observability dock">
      <div className="tablist-bar">
        <div className="tablist" role="tablist" aria-label="Observability views">
          {tabs.map((tab, idx) => (
            <button
              key={tab.id}
              type="button"
              role="tab"
              id={`dock-tab-${tab.id}`}
              className="tab-btn"
              aria-selected={activeTab === tab.id}
              onClick={() => {
                onChangeTab(tab.id);
                if (collapsed) onToggleCollapse();
              }}
              onKeyDown={(e) => handleTabKeyDown(e, idx)}
            >
              {tab.label}
            </button>
          ))}
        </div>

        <div className="dock-stats tabular">
          <span>events: {totalEventsCount}</span>
          <span>FR-7 freed: {runDetail?.released_outputs ?? 0}</span>
          <span>
            {workers}w · {strategy}
          </span>
          <button
            type="button"
            className="btn btn-sm btn-ghost btn-icon"
            aria-label={collapsed ? "Expand observability dock" : "Collapse observability dock"}
            title={collapsed ? "Expand dock" : "Collapse dock"}
            onClick={onToggleCollapse}
          >
            {collapsed ? (
              <CaretUp size={14} aria-hidden="true" />
            ) : (
              <CaretDown size={14} aria-hidden="true" />
            )}
          </button>
        </div>
      </div>

      {!collapsed && (
        <div className="panel-scroll" role="tabpanel" aria-labelledby={`dock-tab-${activeTab}`}>
          {activeTab === "swimlanes" && (
            workersList.length === 0 ? (
              <div className="empty-state">
                Run a pipeline to inspect per-worker thread swimlanes and verify parallel execution overlap.
              </div>
            ) : (
              <div>
                <div className="swim-header tabular">
                  <span>0 ms</span>
                  <span>
                    Span: {swimData.maxMs.toFixed(1)} ms across {workersList.length} active worker thread(s)
                  </span>
                  <span>{swimData.maxMs.toFixed(1)} ms</span>
                </div>
                {workersList.map(([worker, segs]) => (
                  <div className="swim-row" key={worker}>
                    <div className="swim-label truncate">{worker}</div>
                    <div className="swim-track">
                      {segs.map((seg, i) => {
                        const leftPct = (seg.startMs / swimData.maxMs) * 100;
                        const widthPct = Math.max(
                          2.2,
                          ((seg.endMs - seg.startMs) / swimData.maxMs) * 100,
                        );
                        const dur = (seg.endMs - seg.startMs).toFixed(1);
                        const lbl = seg.attempt > 1 ? `${seg.node} (#${seg.attempt})` : seg.node;
                        return (
                          <button
                            key={`${seg.node}-${i}`}
                            type="button"
                            className={`swim-bar ${seg.status}`}
                            style={{ left: `${leftPct}%`, width: `${widthPct}%` }}
                            title={`${lbl} on ${seg.worker}: ${seg.startMs}ms..${seg.endMs}ms (${dur}ms) [${seg.status}]`}
                            onClick={() => onSelectNode(seg.node)}
                          >
                            {lbl}
                          </button>
                        );
                      })}
                    </div>
                  </div>
                ))}
              </div>
            )
          )}

          {activeTab === "replay" && (
            events.length === 0 ? (
              <div className="empty-state">
                Run a pipeline first to scrub deterministically through its EventLog sequence order (seq 0..N).
              </div>
            ) : (
              (() => {
                const maxIdx = events.length - 1;
                const isLive = replayIndex === null;
                const curIdx = isLive ? maxIdx : Math.min(replayIndex, maxIdx);
                const ev = events[curIdx];
                return (
                  <div>
                    <div className="replay-controls">
                      <button
                        type="button"
                        className="btn btn-sm"
                        aria-label="Previous event"
                        onClick={() => {
                          setPlaying(false);
                          onSetReplayIndex(Math.max(0, curIdx - 1));
                        }}
                      >
                        <SkipBack size={13} aria-hidden="true" />
                        Step
                      </button>
                      <button
                        type="button"
                        className="btn btn-sm btn-primary"
                        onClick={() => setPlaying((p) => !p)}
                      >
                        {playing ? (
                          <>
                            <Pause size={13} weight="fill" aria-hidden="true" />
                            Pause
                          </>
                        ) : (
                          <>
                            <Play size={13} weight="fill" aria-hidden="true" />
                            Play
                          </>
                        )}
                      </button>
                      <button
                        type="button"
                        className="btn btn-sm"
                        aria-label="Next event"
                        onClick={() => {
                          setPlaying(false);
                          onSetReplayIndex(Math.min(maxIdx, curIdx + 1));
                        }}
                      >
                        Step
                        <SkipForward size={13} aria-hidden="true" />
                      </button>
                      <button
                        type="button"
                        className={`btn btn-sm ${isLive ? "btn-warm" : ""}`}
                        onClick={() => {
                          setPlaying(false);
                          onSetReplayIndex(null);
                        }}
                      >
                        <Broadcast size={13} aria-hidden="true" />
                        Live
                      </button>

                      <input
                        type="range"
                        className="replay-slider"
                        aria-label="Replay event sequence scrubber"
                        min={0}
                        max={maxIdx}
                        value={curIdx}
                        onChange={(e) => {
                          setPlaying(false);
                          onSetReplayIndex(Number(e.target.value));
                        }}
                      />

                      <span className="mono tabular" style={{ fontSize: 11.5, color: "var(--ink-secondary)" }}>
                        step {curIdx + 1}/{events.length} (seq {ev.seq})
                      </span>
                    </div>

                    <dl className="kv-table tabular">
                      <dt>Event</dt>
                      <dd>{ev.kind}</dd>
                      <dt>Node</dt>
                      <dd>{ev.node || "(graph)"}</dd>
                      <dt>Worker</dt>
                      <dd>{ev.worker || "coordinator"}</dd>
                      <dt>Offset</dt>
                      <dd>{ev.offset_ms} ms</dd>
                      {ev.error && (
                        <>
                          <dt>Error</dt>
                          <dd style={{ color: "var(--ut-terracotta)" }}>{ev.error}</dd>
                        </>
                      )}
                    </dl>
                  </div>
                );
              })()
            )
          )}

          {activeTab === "invariants" && (
            !runVerify ? (
              <div className="empty-state">
                Run a pipeline to evaluate all 5 day-02 never-happen invariants against its EventLog.
              </div>
            ) : (
              <div>
                <div
                  style={{
                    display: "flex",
                    alignItems: "center",
                    justifyContent: "space-between",
                    gap: 10,
                    marginBottom: 10,
                  }}
                >
                  <div style={{ display: "flex", alignItems: "center", gap: 8 }}>
                    <span className={`status-pill ${runVerify.all_passed ? "succeeded" : "failed"}`}>
                      {runVerify.all_passed ? (
                        <CheckCircle size={12} weight="fill" aria-hidden="true" />
                      ) : (
                        <WarningCircle size={12} weight="fill" aria-hidden="true" />
                      )}
                      {runVerify.all_passed ? "ALL INVARIANTS PASSED" : "VIOLATION DETECTED"}
                    </span>
                    <span className="mono tabular" style={{ fontSize: 11, color: "var(--ink-muted)" }}>
                      checked {runVerify.checked_events} trace events · dropped: {runVerify.dropped_events} · FR-7 freed: {runVerify.released_outputs}
                    </span>
                  </div>
                  <span className="mono" style={{ fontSize: 11, color: "var(--ink-muted)" }}>
                    {runVerify.run_id}
                  </span>
                </div>

                <div className="invariant-grid">
                  {runVerify.checks.map((c) => (
                    <div key={c.id} className={`invariant-item ${c.passed ? "pass" : "fail"}`}>
                      <div style={{ display: "flex", justifyContent: "space-between", alignItems: "center", gap: 8 }}>
                        <strong style={{ fontSize: 12 }}>{c.label}</strong>
                        <span className={`status-pill ${c.passed ? "succeeded" : "failed"}`}>
                          {c.passed ? "PASS" : "FAIL"}
                        </span>
                      </div>
                      <div className="mono" style={{ fontSize: 11, color: "var(--ink-secondary)", marginTop: 4 }}>
                        {c.detail}
                      </div>
                    </div>
                  ))}
                </div>
              </div>
            )
          )}

          {activeTab === "outputs" && (
            events.length === 0 && !runDetail ? (
              <div className="empty-state">No outputs or events recorded yet.</div>
            ) : (
              <div>
                {runDetail && Object.keys(runDetail.outputs).length > 0 && (
                  <div style={{ marginBottom: 12 }}>
                    {Object.entries(runDetail.outputs).map(([k, val]) => (
                      <div key={k} style={{ marginBottom: 8 }}>
                        <strong className="mono" style={{ fontSize: 12 }}>
                          Leaf output: {k}
                        </strong>
                        <pre className="output-pre">{val}</pre>
                      </div>
                    ))}
                  </div>
                )}

                <table className="events-table tabular">
                  <thead>
                    <tr>
                      <th style={{ width: 52 }}>seq</th>
                      <th style={{ width: 78 }}>offset</th>
                      <th style={{ width: 112 }}>worker</th>
                      <th style={{ width: 130 }}>node</th>
                      <th style={{ width: 125 }}>event</th>
                      <th style={{ width: 64 }}>try</th>
                      <th>error</th>
                    </tr>
                  </thead>
                  <tbody>
                    {events.slice(-100).map((e) => (
                      <tr key={e.seq}>
                        <td>{e.seq}</td>
                        <td>{e.offset_ms}ms</td>
                        <td>{e.worker || "-"}</td>
                        <td>{e.node || "(graph)"}</td>
                        <td>{e.kind}</td>
                        <td>{e.attempt || "-"}</td>
                        <td style={{ color: "var(--ut-terracotta)" }}>{e.error}</td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
            )
          )}
        </div>
      )}
    </section>
  );
}
