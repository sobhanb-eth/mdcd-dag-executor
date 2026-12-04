import { memo, useState } from "react";
import {
  BaseEdge,
  EdgeLabelRenderer,
  getBezierPath,
  type EdgeProps,
} from "@xyflow/react";
import { X } from "@phosphor-icons/react";

export interface DagEdgeData extends Record<string, unknown> {
  isCritical?: boolean;
  isCycle?: boolean;
  isActive?: boolean;
  onDelete?: (source: string, target: string) => void;
}

function DagEdgeComponent({
  id,
  source,
  target,
  sourceX,
  sourceY,
  targetX,
  targetY,
  sourcePosition,
  targetPosition,
  markerEnd,
  selected,
  data,
}: EdgeProps) {
  const [hovered, setHovered] = useState(false);
  const d = (data || {}) as DagEdgeData;

  const [edgePath, labelX, labelY] = getBezierPath({
    sourceX,
    sourceY,
    sourcePosition,
    targetX,
    targetY,
    targetPosition,
  });

  let stroke = "#96A0B2";
  let strokeWidth = 2;
  let strokeDasharray: string | undefined;

  if (d.isCycle) {
    stroke = "#E63329";
    strokeWidth = 3;
    strokeDasharray = "6 4";
  } else if (d.isActive) {
    stroke = "#FF6D00";
    strokeWidth = 2.8;
    strokeDasharray = "7 4";
  } else if (d.isCritical) {
    stroke = "#002494";
    strokeWidth = 2.6;
  }

  if (selected || hovered) {
    strokeWidth += 0.8;
  }

  return (
    <g
      onMouseEnter={() => setHovered(true)}
      onMouseLeave={() => setHovered(false)}
    >
      <BaseEdge
        id={id}
        path={edgePath}
        markerEnd={markerEnd}
        interactionWidth={18}
        style={{
          stroke,
          strokeWidth,
          strokeDasharray,
        }}
      />
      {(hovered || selected) && d.onDelete && (
        <EdgeLabelRenderer>
          <div
            style={{
              position: "absolute",
              transform: `translate(-50%, -50%) translate(${labelX}px,${labelY}px)`,
              pointerEvents: "all",
              zIndex: 10,
            }}
            className="nodrag nopan"
          >
            <button
              type="button"
              className="edge-del-btn"
              aria-label={`Remove dependency ${source} to ${target}`}
              title={`Remove edge ${source} -> ${target}`}
              onClick={(e) => {
                e.stopPropagation();
                d.onDelete?.(source, target);
              }}
            >
              <X size={11} weight="bold" aria-hidden="true" />
            </button>
          </div>
        </EdgeLabelRenderer>
      )}
    </g>
  );
}

export const DagEdge = memo(DagEdgeComponent);
