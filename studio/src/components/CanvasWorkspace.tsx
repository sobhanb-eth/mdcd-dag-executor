import { useCallback, useEffect, useRef, useState } from "react";
import {
  Background,
  BackgroundVariant,
  Controls,
  MiniMap,
  Panel as FlowPanel,
  ReactFlow,
  useReactFlow,
  type Connection,
  type Edge,
  type EdgeTypes,
  type Node,
  type NodeTypes,
  type OnEdgesChange,
  type OnNodesChange,
} from "@xyflow/react";
import { Panel, PanelGroup, PanelResizeHandle } from "react-resizable-panels";
import {
  ArrowClockwise,
  ArrowCounterClockwise,
  CheckCircle,
  CornersOut,
  FilePlus,
  FlowArrow,
  GitBranch,
  WarningCircle,
} from "@phosphor-icons/react";
import { DagNodeCard, type DagNodeData } from "./DagNodeCard";
import { DagEdge } from "./DagEdge";
import type { ValidateResponse, ViewMode } from "../types";

const nodeTypes: NodeTypes = { dagNode: DagNodeCard };
const edgeTypes: EdgeTypes = { dagEdge: DagEdge };

interface CanvasWorkspaceProps {
  nodes: Node<DagNodeData>[];
  edges: Edge[];
  onNodesChange: OnNodesChange<Node<DagNodeData>>;
  onEdgesChange: OnEdgesChange<Edge>;
  onConnect: (connection: Connection) => void;
  onDropKind: (kind: string, pos: { x: number; y: number }) => void;
  onSelectNode: (nodeId: string | null) => void;
  onAutoLayout: () => void;
  onNewBlank: () => void;
  onUndo: () => void;
  onRedo: () => void;
  canUndo: boolean;
  canRedo: boolean;
  showCritical: boolean;
  onToggleCritical: () => void;
  viewMode: ViewMode;
  onChangeViewMode: (mode: ViewMode) => void;
  yamlText: string;
  onChangeYamlText: (text: string) => void;
  onApplyYaml: () => void;
  validation: ValidateResponse | null;
  fitTrigger: number;
}

const MINIMAP_COLORS: Record<string, string> = {
  pending: "#94A3B8",
  ready: "#002494",
  running: "#FF6D00",
  succeeded: "#0E7457",
  failed: "#E63329",
  skipped: "#B4690E",
  cancelled: "#621616",
};

export function CanvasWorkspace({
  nodes,
  edges,
  onNodesChange,
  onEdgesChange,
  onConnect,
  onDropKind,
  onSelectNode,
  onAutoLayout,
  onNewBlank,
  onUndo,
  onRedo,
  canUndo,
  canRedo,
  showCritical,
  onToggleCritical,
  viewMode,
  onChangeViewMode,
  yamlText,
  onChangeYamlText,
  onApplyYaml,
  validation,
  fitTrigger,
}: CanvasWorkspaceProps) {
  const { fitView, screenToFlowPosition } = useReactFlow();
  const [dropActive, setDropActive] = useState(false);
  const lastFitRef = useRef(-1);

  useEffect(() => {
    if (viewMode === "yaml") return;
    if (fitTrigger === lastFitRef.current) return;
    lastFitRef.current = fitTrigger;
    const timer = window.setTimeout(() => {
      fitView({ padding: 0.16, minZoom: 0.68, maxZoom: 1.04, duration: 220 });
    }, 30);
    return () => window.clearTimeout(timer);
  }, [fitTrigger, fitView, viewMode]);

  const handleFit = useCallback(() => {
    fitView({ padding: 0.16, minZoom: 0.62, maxZoom: 1.05, duration: 220 });
  }, [fitView]);

  const handleDragOver = useCallback((e: React.DragEvent) => {
    e.preventDefault();
    e.dataTransfer.dropEffect = "copy";
    setDropActive(true);
  }, []);

  const handleDragLeave = useCallback(() => {
    setDropActive(false);
  }, []);

  const handleDrop = useCallback(
    (e: React.DragEvent) => {
      e.preventDefault();
      setDropActive(false);
      const kind = e.dataTransfer.getData("application/dagx-kind") || e.dataTransfer.getData("text/plain");
      if (!kind) return;
      const flowPos = screenToFlowPosition({ x: e.clientX, y: e.clientY });
      onDropKind(kind, {
        x: Math.round((flowPos.x - 114) / 16) * 16,
        y: Math.round((flowPos.y - 48) / 16) * 16,
      });
    },
    [onDropKind, screenToFlowPosition],
  );

  const canvasView = (
    <div
      className={`canvas-stage${dropActive ? " drop-active" : ""}`}
      onDragOver={handleDragOver}
      onDragLeave={handleDragLeave}
      onDrop={handleDrop}
    >
      <ReactFlow
        nodes={nodes}
        edges={edges}
        nodeTypes={nodeTypes}
        edgeTypes={edgeTypes}
        onNodesChange={onNodesChange}
        onEdgesChange={onEdgesChange}
        onConnect={onConnect}
        onNodeClick={(_, node) => onSelectNode(node.id)}
        onPaneClick={() => onSelectNode(null)}
        snapToGrid
        snapGrid={[16, 16]}
        minZoom={0.3}
        maxZoom={1.85}
        fitView
        fitViewOptions={{ padding: 0.16, minZoom: 0.68, maxZoom: 1.04 }}
        deleteKeyCode={["Backspace", "Delete"]}
        proOptions={{ hideAttribution: true }}
      >
        <Background
          variant={BackgroundVariant.Dots}
          gap={20}
          size={1.2}
          color="#DDD6CE"
        />

        {/* Top-Left Canvas Controls Toolbar */}
        <FlowPanel position="top-left">
          <div className="canvas-float-bar" role="toolbar" aria-label="Canvas controls">
            <div className="canvas-seg" role="group" aria-label="Editor view">
              <button
                type="button"
                aria-pressed={viewMode === "canvas"}
                onClick={() => onChangeViewMode("canvas")}
              >
                Canvas
              </button>
              <button
                type="button"
                aria-pressed={viewMode === "split"}
                onClick={() => onChangeViewMode("split")}
              >
                Split YAML
              </button>
              <button
                type="button"
                aria-pressed={viewMode === "yaml"}
                onClick={() => onChangeViewMode("yaml")}
              >
                YAML
              </button>
            </div>

            <span className="tb-sep" role="separator" aria-orientation="vertical" />

            <button
              type="button"
              className="btn btn-sm btn-ghost"
              onClick={onAutoLayout}
              title="Arrange nodes cleanly with Dagre auto-layout"
            >
              <FlowArrow size={14} aria-hidden="true" />
              Layout
            </button>
            <button
              type="button"
              className="btn btn-sm btn-ghost"
              onClick={handleFit}
              title="Fit entire graph into view"
            >
              <CornersOut size={14} aria-hidden="true" />
              Fit
            </button>
            <button
              type="button"
              className="btn btn-sm btn-ghost"
              aria-pressed={showCritical}
              onClick={onToggleCritical}
              title="Toggle longest critical-path highlight"
            >
              <GitBranch size={14} aria-hidden="true" />
              Critical Path
            </button>

            <span className="tb-sep" role="separator" aria-orientation="vertical" />

            <button
              type="button"
              className="btn btn-sm btn-ghost btn-icon"
              aria-label="Undo edit"
              aria-disabled={!canUndo}
              onClick={() => canUndo && onUndo()}
              title="Undo (Ctrl+Z)"
            >
              <ArrowCounterClockwise size={14} aria-hidden="true" />
            </button>
            <button
              type="button"
              className="btn btn-sm btn-ghost btn-icon"
              aria-label="Redo edit"
              aria-disabled={!canRedo}
              onClick={() => canRedo && onRedo()}
              title="Redo (Ctrl+Shift+Z)"
            >
              <ArrowClockwise size={14} aria-hidden="true" />
            </button>
            <button
              type="button"
              className="btn btn-sm btn-ghost btn-icon"
              aria-label="New blank pipeline"
              onClick={onNewBlank}
              title="Start a blank pipeline"
            >
              <FilePlus size={14} aria-hidden="true" />
            </button>
          </div>
        </FlowPanel>

        {/* Bottom-Center Validation Status Pill (never collides with top toolbar) */}
        {validation && (
          <FlowPanel position="bottom-center">
            <div
              className={`validation-pill${validation.valid ? "" : " err"}`}
              role="status"
              title={validation.valid ? "Graph validated cleanly" : validation.error}
            >
              {validation.valid ? (
                <>
                  <CheckCircle size={15} weight="fill" aria-hidden="true" />
                  <span className="truncate tabular">
                    Valid DAG · {validation.nodes.length} nodes · critical path {validation.critical_path.length}
                  </span>
                </>
              ) : (
                <>
                  <WarningCircle size={15} weight="fill" aria-hidden="true" />
                  <span className="truncate">
                    {validation.error_type}: {validation.error}
                  </span>
                </>
              )}
            </div>
          </FlowPanel>
        )}

        <Controls showInteractive={false} position="bottom-left" />
        <MiniMap
          position="bottom-right"
          style={{ width: 152, height: 98 }}
          pannable
          zoomable
          nodeColor={(n) => {
            const st = String((n.data as DagNodeData | undefined)?.state || "pending");
            return MINIMAP_COLORS[st] || "#94A3B8";
          }}
          maskColor="rgba(245, 243, 240, 0.7)"
        />
      </ReactFlow>
    </div>
  );

  const yamlView = (
    <div className="yaml-panel">
      <div className="yaml-header">
        <div className="tb-group">
          {viewMode === "yaml" && (
            <div className="canvas-seg" role="group" aria-label="Editor view">
              <button type="button" aria-pressed={false} onClick={() => onChangeViewMode("canvas")}>
                Canvas
              </button>
              <button type="button" aria-pressed={false} onClick={() => onChangeViewMode("split")}>
                Split YAML
              </button>
              <button type="button" aria-pressed={true} onClick={() => onChangeViewMode("yaml")}>
                YAML
              </button>
            </div>
          )}
          <span className="truncate">Pipeline YAML (live sync)</span>
        </div>
        <button type="button" className="btn btn-sm btn-primary" onClick={onApplyYaml}>
          Sync to Canvas
        </button>
      </div>
      <textarea
        className="yaml-textarea"
        spellCheck={false}
        aria-label="Pipeline YAML editor"
        value={yamlText}
        onChange={(e) => onChangeYamlText(e.target.value)}
      />
    </div>
  );

  if (viewMode === "yaml") return yamlView;
  if (viewMode === "canvas") return canvasView;

  return (
    <PanelGroup direction="horizontal" autoSaveId="dagx-split-yaml">
      <Panel defaultSize={62} minSize={35} className="panel-pane">
        {canvasView}
      </Panel>
      <PanelResizeHandle className="resize-handle" />
      <Panel defaultSize={38} minSize={24} className="panel-pane">
        {yamlView}
      </Panel>
    </PanelGroup>
  );
}
