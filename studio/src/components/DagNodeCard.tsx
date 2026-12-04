import { memo } from "react";
import { Handle, Position, type NodeProps } from "@xyflow/react";
import {
  Cpu,
  FileText,
  Funnel,
  GitMerge,
  Lightning,
  ListNumbers,
  SlidersHorizontal,
  Sparkle,
  WarningCircle,
  WarningOctagon,
} from "@phosphor-icons/react";
import type { NodeStatus } from "../types";

export interface DagNodeData extends Record<string, unknown> {
  label: string;
  kind: string;
  category: string;
  retry: number;
  state: NodeStatus;
  worker: string;
  attempts: number;
  durationMs: number | null;
  released: boolean;
  onCriticalPath: boolean;
  showCritical: boolean;
  inCycle: boolean;
}

export function KindGlyph({ kind, size = 14 }: { kind: string; size?: number }) {
  switch (kind) {
    case "read":
      return <FileText size={size} aria-hidden="true" />;
    case "parse":
      return <Funnel size={size} aria-hidden="true" />;
    case "count":
    case "top10":
      return <ListNumbers size={size} aria-hidden="true" />;
    case "merge":
    case "combine":
      return <GitMerge size={size} aria-hidden="true" />;
    case "report":
      return <Sparkle size={size} aria-hidden="true" />;
    case "transform":
      return <SlidersHorizontal size={size} aria-hidden="true" />;
    case "flaky":
      return <Lightning size={size} aria-hidden="true" />;
    case "fail":
      return <WarningOctagon size={size} aria-hidden="true" />;
    case "work":
      return <Cpu size={size} aria-hidden="true" />;
    default:
      return <WarningCircle size={size} aria-hidden="true" />;
  }
}

function DagNodeCardComponent({ data, selected }: NodeProps) {
  const d = data as DagNodeData;
  const workerShort = d.worker ? d.worker.replace("dagx-exec-", "W") : "";
  const showRetry = d.retry > 0 || d.attempts > 1;
  const retryText = d.attempts > 1 ? `${d.attempts}x` : `r${d.retry}`;

  const classes = [
    "rf-node-card",
    selected ? "selected" : "",
    d.showCritical && d.onCriticalPath ? "critical" : "",
    d.inCycle ? "cycle" : "",
  ]
    .filter(Boolean)
    .join(" ");

  return (
    <div className={classes} data-state={d.state} data-testid={`dag-node-${d.label}`}>
      <Handle
        type="target"
        position={Position.Left}
        className="rf-handle target"
        title="Dependency input port"
      />
      <div className="rf-node-bar" />
      <div className="rf-node-content">
        <div className="rf-node-head">
          <span className="rf-node-icon" data-cat={d.category}>
            <KindGlyph kind={d.kind} size={13} />
          </span>
          <span className="rf-node-name truncate" title={d.label}>
            {d.label}
          </span>
          <span className="rf-kind-tag">{d.kind}</span>
        </div>

        <div className="rf-node-foot">
          <span className={`status-pill ${d.state}`}>
            <span className="status-dot" />
            {d.state}
          </span>

          <div className="rf-node-badges tabular">
            {showRetry && <span className="rf-mini-chip retry">{retryText}</span>}
            {d.released && (
              <span className="rf-mini-chip freed" title="Intermediate output released under FR-7">
                FR-7
              </span>
            )}
            {workerShort && <span className="rf-mini-chip">{workerShort}</span>}
            {d.durationMs !== null && <span className="rf-mini-chip">{d.durationMs}ms</span>}
          </div>
        </div>
      </div>
      <Handle
        type="source"
        position={Position.Right}
        className="rf-handle source"
        title="Drag to connect downstream node"
      />
    </div>
  );
}

export const DagNodeCard = memo(DagNodeCardComponent);
