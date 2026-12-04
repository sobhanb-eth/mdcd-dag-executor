import { CaretLeft, Plus } from "@phosphor-icons/react";
import { KindGlyph } from "./DagNodeCard";
import type { KindSpec, RunSummary } from "../types";

const CATEGORY_LABELS: Record<string, string> = {
  compute: "Compute & Flow",
  fault: "Fault & Retry",
  "log-etl": "Log Analysis ETL",
};

const CATEGORY_ORDER = ["compute", "fault", "log-etl"];

interface LeftRailProps {
  activeTab: "palette" | "runs";
  onChangeTab: (tab: "palette" | "runs") => void;
  kinds: Record<string, KindSpec>;
  onQuickAddKind: (kind: string) => void;
  runs: RunSummary[];
  activeRunId: string | null;
  onSelectRun: (runId: string) => void;
  onCollapse: () => void;
}

export function LeftRail({
  activeTab,
  onChangeTab,
  kinds,
  onQuickAddKind,
  runs,
  activeRunId,
  onSelectRun,
  onCollapse,
}: LeftRailProps) {
  const grouped = new Map<string, Array<{ kind: string; spec: KindSpec }>>();
  for (const [kind, spec] of Object.entries(kinds)) {
    const cat = spec.category || "compute";
    if (!grouped.has(cat)) grouped.set(cat, []);
    grouped.get(cat)!.push({ kind, spec });
  }

  return (
    <aside className="panel-pane panel-pane-rail" aria-label="Node palette and run history">
      <div className="tablist-bar">
        <div className="tablist" role="tablist" aria-label="Sidebar views">
          <button
            type="button"
            role="tab"
            id="tab-palette"
            className="tab-btn"
            aria-selected={activeTab === "palette"}
            onClick={() => onChangeTab("palette")}
          >
            Palette
          </button>
          <button
            type="button"
            role="tab"
            id="tab-runs"
            className="tab-btn"
            aria-selected={activeTab === "runs"}
            onClick={() => onChangeTab("runs")}
          >
            Runs
            <span className="tab-count tabular">{runs.length}</span>
          </button>
        </div>

        <button
          type="button"
          className="btn btn-sm btn-ghost btn-icon"
          aria-label="Collapse left sidebar"
          title="Collapse sidebar"
          onClick={onCollapse}
        >
          <CaretLeft size={14} aria-hidden="true" />
        </button>
      </div>

      {activeTab === "palette" ? (
        <div className="panel-scroll" role="tabpanel" aria-labelledby="tab-palette">
          {CATEGORY_ORDER.map((cat) => {
            const list = grouped.get(cat);
            if (!list || !list.length) return null;
            return (
              <div key={cat}>
                <div className="palette-group-label">{CATEGORY_LABELS[cat] || cat}</div>
                {list.map(({ kind, spec }) => (
                  <div
                    key={kind}
                    className="palette-item"
                    draggable
                    onDragStart={(e) => {
                      e.dataTransfer.setData("application/dagx-kind", kind);
                      e.dataTransfer.setData("text/plain", kind);
                      e.dataTransfer.effectAllowed = "copy";
                    }}
                    title="Drag onto canvas or click + to add"
                  >
                    <span className="palette-icon" data-cat={cat}>
                      <KindGlyph kind={kind} size={14} />
                    </span>
                    <div className="palette-meta">
                      <div className="palette-top">
                        <span className="palette-name truncate">{kind}</span>
                        <button
                          type="button"
                          className="palette-add-btn"
                          aria-label={`Add ${kind} node to canvas`}
                          title={`Add ${kind} node`}
                          onClick={() => onQuickAddKind(kind)}
                        >
                          <Plus size={12} weight="bold" aria-hidden="true" />
                        </button>
                      </div>
                      <p className="palette-desc">{spec.description}</p>
                    </div>
                  </div>
                ))}
              </div>
            );
          })}
        </div>
      ) : (
        <div className="panel-scroll" role="tabpanel" aria-labelledby="tab-runs">
          {runs.length === 0 ? (
            <div className="empty-state">
              No executions recorded yet. Click <strong>Run Pipeline</strong> in the top bar to execute the current DAG on the worker pool.
            </div>
          ) : (
            runs.map((run) => (
              <button
                key={run.id}
                type="button"
                className={`run-item${run.id === activeRunId ? " active" : ""}`}
                onClick={() => onSelectRun(run.id)}
              >
                <div className="run-item-row">
                  <span className="run-item-id truncate" title={run.id}>
                    {run.id}
                  </span>
                  <span className={`status-pill ${run.status}`}>
                    <span className="status-dot" />
                    {run.status}
                  </span>
                </div>
                <div className="run-item-sub tabular">
                  <span>
                    {run.workers}w · {run.strategy} · {run.total_nodes} nodes
                  </span>
                  <span>{run.duration_ms} ms</span>
                </div>
              </button>
            ))
          )}
        </div>
      )}
    </aside>
  );
}
