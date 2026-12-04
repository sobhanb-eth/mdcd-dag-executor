import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import {
  MarkerType,
  ReactFlowProvider,
  useEdgesState,
  useNodesState,
  type Connection,
  type Edge,
  type EdgeChange,
  type Node,
  type NodeChange,
} from "@xyflow/react";
import {
  Panel,
  PanelGroup,
  PanelResizeHandle,
  type ImperativePanelHandle,
} from "react-resizable-panels";
import { CaretLeft, CaretRight } from "@phosphor-icons/react";
import {
  cancelRunApi,
  fetchKinds,
  fetchPresets,
  fetchRunBundle,
  fetchRunsList,
  startRunApi,
  validateGraph,
  validateYaml,
} from "./api";
import { computeDagrePositions, type Point } from "./layout/dagreLayout";
import { CanvasWorkspace } from "./components/CanvasWorkspace";
import type { DagNodeData } from "./components/DagNodeCard";
import { LeftRail } from "./components/LeftRail";
import { RightInspector } from "./components/RightInspector";
import { TelemetryDock } from "./components/TelemetryDock";
import { TopBar } from "./components/TopBar";
import type {
  DockTab,
  KindSpec,
  NodeStatus,
  PipelineDoc,
  PipelineNodeSpec,
  PresetItem,
  RunDetail,
  RunEventsResponse,
  RunSummary,
  StrategyName,
  ValidateResponse,
  VerifyResponse,
  ViewMode,
} from "./types";

const EVENT_TO_STATE: Record<string, NodeStatus> = {
  node_scheduled: "ready",
  node_started: "running",
  node_succeeded: "succeeded",
  node_failed: "failed",
  node_skipped: "skipped",
  node_cancelled: "cancelled",
};

function cloneDoc(doc: PipelineDoc): PipelineDoc {
  return {
    name: doc.name,
    nodes: doc.nodes.map((n) => ({
      ...n,
      depends_on: [...n.depends_on],
      params: { ...n.params },
    })),
  };
}

export function App() {
  const [kinds, setKinds] = useState<Record<string, KindSpec>>({});
  const [presets, setPresets] = useState<PresetItem[]>([]);
  const [selectedPresetId, setSelectedPresetId] = useState("diamond-race");

  const [doc, setDoc] = useState<PipelineDoc>({ name: "diamond-race", nodes: [] });
  const [yamlText, setYamlText] = useState("");
  const [validation, setValidation] = useState<ValidateResponse | null>(null);
  const [selectedNodeId, setSelectedNodeId] = useState<string | null>(null);

  const [past, setPast] = useState<PipelineDoc[]>([]);
  const [future, setFuture] = useState<PipelineDoc[]>([]);

  const [workers, setWorkers] = useState(4);
  const [strategy, setStrategy] = useState<StrategyName>("fair");
  const [showCritical, setShowCritical] = useState(true);
  const [viewMode, setViewMode] = useState<ViewMode>("canvas");
  const [railTab, setRailTab] = useState<"palette" | "runs">("palette");
  const [dockTab, setDockTab] = useState<DockTab>("swimlanes");

  const [leftCollapsed, setLeftCollapsed] = useState(false);
  const [rightCollapsed, setRightCollapsed] = useState(false);
  const [dockCollapsed, setDockCollapsed] = useState(false);
  const [focusMode, setFocusMode] = useState(false);

  const leftPanelRef = useRef<ImperativePanelHandle>(null);
  const rightPanelRef = useRef<ImperativePanelHandle>(null);
  const dockPanelRef = useRef<ImperativePanelHandle>(null);

  const [runs, setRuns] = useState<RunSummary[]>([]);
  const [totalEventsCount, setTotalEventsCount] = useState(0);
  const [activeRunId, setActiveRunId] = useState<string | null>(null);
  const [runDetail, setRunDetail] = useState<RunDetail | null>(null);
  const [runEvents, setRunEvents] = useState<RunEventsResponse | null>(null);
  const [runVerify, setRunVerify] = useState<VerifyResponse | null>(null);
  const [replayIndex, setReplayIndex] = useState<number | null>(null);
  const [statusAnnouncement, setStatusAnnouncement] = useState("");
  const [fitTrigger, setFitTrigger] = useState(0);

  // React Flow state kept strictly separate from telemetry polling so dragging
  // never resets coordinates or remounts DOM cards.
  const [rfNodes, setRfNodes, onRfNodesChange] = useNodesState<Node<DagNodeData>>([]);
  const [rfEdges, setRfEdges, onRfEdgesChange] = useEdgesState<Edge>([]);
  const positionsRef = useRef<Map<string, Point>>(new Map());

  const announce = useCallback((msg: string) => {
    setStatusAnnouncement(msg);
  }, []);

  const clearSelection = useCallback(() => {
    setSelectedNodeId(null);
    setRfNodes((prev) =>
      prev.some((n) => n.selected) ? prev.map((n) => ({ ...n, selected: false })) : prev,
    );
  }, [setRfNodes]);

  const selectNode = useCallback(
    (nodeId: string | null) => {
      if (nodeId === null) {
        clearSelection();
        return;
      }
      setSelectedNodeId(nodeId);
      setRfNodes((prev) => prev.map((n) => ({ ...n, selected: n.id === nodeId })));
      if (rightCollapsed) {
        rightPanelRef.current?.expand();
        setRightCollapsed(false);
      }
    },
    [clearSelection, rightCollapsed, setRfNodes],
  );

  // Compute per-node runtime state (supports live run OR replay scrubber override)
  const runtimeByNode = useMemo(() => {
    const map = new Map<
      string,
      {
        state: NodeStatus;
        worker: string;
        attempts: number;
        durationMs: number | null;
        released: boolean;
      }
    >();
    if (runDetail) {
      for (const n of runDetail.nodes) {
        map.set(n.name, {
          state: n.state,
          worker: n.worker,
          attempts: n.attempts,
          durationMs: n.duration_ms,
          released: n.released,
        });
      }
    }
    if (replayIndex !== null && runEvents?.events) {
      for (const n of doc.nodes) {
        const base = map.get(n.name);
        map.set(n.name, {
          state: "pending",
          worker: "",
          attempts: 0,
          durationMs: base?.durationMs ?? null,
          released: false,
        });
      }
      for (const ev of runEvents.events.slice(0, replayIndex + 1)) {
        if (!ev.node) continue;
        const st = EVENT_TO_STATE[ev.kind];
        if (!st) continue;
        const cur = map.get(ev.node) || {
          state: "pending" as NodeStatus,
          worker: "",
          attempts: 0,
          durationMs: null,
          released: false,
        };
        cur.state = st;
        if (ev.worker) cur.worker = ev.worker;
        if (ev.attempt) cur.attempts = ev.attempt;
        map.set(ev.node, cur);
      }
    }
    return map;
  }, [doc.nodes, replayIndex, runDetail, runEvents]);

  const commitDoc = useCallback(
    async (
      nextDoc: PipelineDoc,
      options: { pushHistory?: boolean; relayout?: boolean; resetRun?: boolean } = {},
    ) => {
      const { pushHistory = true, relayout = false, resetRun = false } = options;
      if (pushHistory) {
        setPast((p) => [...p.slice(-24), cloneDoc(doc)]);
        setFuture([]);
      }
      if (resetRun) {
        setActiveRunId(null);
        setRunDetail(null);
        setRunEvents(null);
        setRunVerify(null);
        setReplayIndex(null);
      }
      setDoc(nextDoc);
      if (relayout) {
        positionsRef.current = computeDagrePositions(nextDoc.nodes);
        setFitTrigger((c) => c + 1);
      }
      const res = await validateGraph(nextDoc);
      setValidation(res);
      if (res.yaml) setYamlText(res.yaml);
    },
    [doc],
  );

  const loadFromYaml = useCallback(async (text: string, relayout = true) => {
    setYamlText(text);
    const res = await validateYaml(text);
    setValidation(res);
    if (res.nodes.length > 0) {
      const nextDoc: PipelineDoc = {
        name: res.name || "pipeline",
        nodes: res.nodes.map((n) => ({
          name: n.name,
          kind: n.kind,
          depends_on: [...n.depends_on],
          retry: n.retry || 0,
          params: { ...(n.params || {}) },
        })),
      };
      setDoc(nextDoc);
      if (relayout) {
        positionsRef.current = computeDagrePositions(nextDoc.nodes);
        setFitTrigger((c) => c + 1);
      }
    }
    if (res.yaml) setYamlText(res.yaml);
  }, []);

  const handleRemoveEdge = useCallback(
    (source: string, target: string) => {
      const next = cloneDoc(doc);
      const node = next.nodes.find((n) => n.name === target);
      if (!node) return;
      node.depends_on = node.depends_on.filter((d) => d !== source);
      void commitDoc(next);
      announce(`Removed dependency ${source} to ${target}`);
    },
    [announce, commitDoc, doc],
  );

  const handleConnectEdge = useCallback(
    (source: string, target: string) => {
      if (source === target) return;
      const next = cloneDoc(doc);
      const node = next.nodes.find((n) => n.name === target);
      if (!node || node.depends_on.includes(source)) return;
      node.depends_on.push(source);
      void commitDoc(next);
      announce(`Connected ${source} to ${target}`);
    },
    [announce, commitDoc, doc],
  );

  // Sync doc + telemetry into React Flow nodes WITHOUT ever clobbering dragged positions
  useEffect(() => {
    const critSet = new Set(validation?.critical_path || []);
    const cycleSet = new Set(validation?.cycle || []);
    const autoPos = computeDagrePositions(doc.nodes);

    setRfNodes((prev) => {
      const prevPosMap = new Map(prev.map((n) => [n.id, n.position]));
      return doc.nodes.map((spec) => {
        const saved =
          positionsRef.current.get(spec.name) ||
          prevPosMap.get(spec.name) ||
          autoPos.get(spec.name) || { x: 64, y: 64 };
        positionsRef.current.set(spec.name, saved);

        const rt = runtimeByNode.get(spec.name);
        const category = kinds[spec.kind]?.category || "compute";

        return {
          id: spec.name,
          type: "dagNode",
          position: saved,
          selected: selectedNodeId === spec.name,
          data: {
            label: spec.name,
            kind: spec.kind,
            category,
            retry: spec.retry,
            state: rt?.state || "pending",
            worker: rt?.worker || "",
            attempts: rt?.attempts || 0,
            durationMs: rt?.durationMs ?? null,
            released: rt?.released || false,
            onCriticalPath: critSet.has(spec.name),
            showCritical,
            inCycle: cycleSet.has(spec.name),
          },
        };
      });
    });

    const critEdges = new Set<string>();
    const critList = validation?.critical_path || [];
    for (let i = 0; i < critList.length - 1; i++) {
      critEdges.add(`${critList[i]}->${critList[i + 1]}`);
    }

    const nextEdges: Edge[] = [];
    const nodeNames = new Set(doc.nodes.map((n) => n.name));
    for (const node of doc.nodes) {
      for (const dep of node.depends_on) {
        if (!nodeNames.has(dep)) continue;
        const isCycle = cycleSet.has(dep) && cycleSet.has(node.name);
        const isCritical = showCritical && critEdges.has(`${dep}->${node.name}`);
        const dstState = runtimeByNode.get(node.name)?.state;
        const isActive = dstState === "running";
        const color = isCycle
          ? "#E63329"
          : isActive
            ? "#FF6D00"
            : isCritical
              ? "#002494"
              : "#96A0B2";

        nextEdges.push({
          id: `${dep}->${node.name}`,
          source: dep,
          target: node.name,
          type: "dagEdge",
          animated: isCycle || isActive,
          markerEnd: { type: MarkerType.ArrowClosed, color, width: 16, height: 16 },
          data: {
            isCritical,
            isCycle,
            isActive,
            onDelete: handleRemoveEdge,
          },
        });
      }
    }
    setRfEdges(nextEdges);
  }, [
    doc,
    handleRemoveEdge,
    kinds,
    runtimeByNode,
    selectedNodeId,
    setRfEdges,
    setRfNodes,
    showCritical,
    validation,
  ]);

  // Capture user-dragged positions directly into positionsRef so they ALWAYS persist!
  const handleNodesChange = useCallback(
    (changes: NodeChange<Node<DagNodeData>>[]) => {
      onRfNodesChange(changes);
      let removedIds: string[] = [];
      for (const ch of changes) {
        if (ch.type === "position" && ch.position) {
          positionsRef.current.set(ch.id, ch.position);
        } else if (ch.type === "remove") {
          removedIds.push(ch.id);
        }
      }
      if (removedIds.length > 0) {
        const removeSet = new Set(removedIds);
        const next = cloneDoc(doc);
        next.nodes = next.nodes
          .filter((n) => !removeSet.has(n.name))
          .map((n) => ({
            ...n,
            depends_on: n.depends_on.filter((d) => !removeSet.has(d)),
          }));
        for (const id of removedIds) positionsRef.current.delete(id);
        if (selectedNodeId && removeSet.has(selectedNodeId)) {
          setSelectedNodeId(null);
        }
        void commitDoc(next);
      }
    },
    [commitDoc, doc, onRfNodesChange, selectedNodeId],
  );

  const handleEdgesChange = useCallback(
    (changes: EdgeChange<Edge>[]) => {
      onRfEdgesChange(changes);
      const removed = changes.filter((c) => c.type === "remove");
      if (removed.length > 0) {
        const removedPairs = new Set(removed.map((r) => r.id));
        const next = cloneDoc(doc);
        for (const n of next.nodes) {
          n.depends_on = n.depends_on.filter((d) => !removedPairs.has(`${d}->${n.name}`));
        }
        void commitDoc(next);
      }
    },
    [commitDoc, doc, onRfEdgesChange],
  );

  const handleFlowConnect = useCallback(
    (conn: Connection) => {
      if (conn.source && conn.target) {
        handleConnectEdge(conn.source, conn.target);
      }
    },
    [handleConnectEdge],
  );

  const addNodeAt = useCallback(
    (kind: string, pos?: Point) => {
      const existing = new Set(doc.nodes.map((n) => n.name));
      let i = 1;
      while (existing.has(`${kind}_${i}`)) i += 1;
      const name = `${kind}_${i}`;
      const defaults = { ...(kinds[kind]?.default_params || {}) };
      const point = pos || {
        x: 64 + ((doc.nodes.length * 48) % 360),
        y: 64 + Math.floor(doc.nodes.length / 4) * 120,
      };
      positionsRef.current.set(name, point);
      const next = cloneDoc(doc);
      next.nodes.push({ name, kind, depends_on: [], retry: 0, params: defaults });
      setSelectedNodeId(name);
      void commitDoc(next, { resetRun: false });
      announce(`Added ${kind} node ${name}`);
    },
    [announce, commitDoc, doc, kinds],
  );

  const handleSelectPreset = useCallback(
    async (id: string) => {
      setSelectedPresetId(id);
      const item = presets.find((p) => p.id === id);
      if (!item) return;
      clearSelection();
      setActiveRunId(null);
      setRunDetail(null);
      setRunEvents(null);
      setRunVerify(null);
      setReplayIndex(null);
      await loadFromYaml(item.yaml, true);
      announce(`Loaded preset ${item.title}`);
    },
    [announce, clearSelection, loadFromYaml, presets],
  );

  const handleSelectRun = useCallback(
    async (runId: string) => {
      setActiveRunId(runId);
      setReplayIndex(null);
      const bundle = await fetchRunBundle(runId);
      if (bundle.detail) {
        setRunDetail(bundle.detail);
        if (bundle.detail.yaml) {
          await loadFromYaml(bundle.detail.yaml, true);
        }
      }
      if (bundle.events) setRunEvents(bundle.events);
      if (bundle.verify) setRunVerify(bundle.verify);
    },
    [loadFromYaml],
  );

  const refreshRunsList = useCallback(async () => {
    const data = await fetchRunsList();
    if (!data) return;
    setRuns(data.runs);
    setTotalEventsCount(data.stats.events);
  }, []);

  const handleRun = useCallback(
    async (concurrent = false) => {
      const first = await startRunApi({
        graph: doc,
        workers,
        strategy,
      });
      if (!first.ok || !first.run_id) {
        setValidation({
          valid: false,
          error_type: first.error_type || "RunError",
          error: first.error || "Failed to start run",
          cycle: [],
          nodes: validation?.nodes || [],
          edges: validation?.edges || [],
          critical_path: [],
        });
        return;
      }
      if (concurrent) {
        await startRunApi({
          graph: doc,
          workers,
          strategy,
          name_hint: `${doc.name || "pipe"}-b`,
        });
      }
      setActiveRunId(first.run_id);
      setReplayIndex(null);
      setRailTab("runs");
      if (dockCollapsed) {
        dockPanelRef.current?.expand();
        setDockCollapsed(false);
      }
      await refreshRunsList();
      const bundle = await fetchRunBundle(first.run_id);
      if (bundle.detail) setRunDetail(bundle.detail);
      if (bundle.events) setRunEvents(bundle.events);
      if (bundle.verify) setRunVerify(bundle.verify);
      announce(concurrent ? "Submitted two concurrent runs" : `Started run ${first.run_id}`);
    },
    [announce, doc, dockCollapsed, refreshRunsList, strategy, validation, workers],
  );

  const handleCancel = useCallback(async () => {
    if (!activeRunId) return;
    await cancelRunApi(activeRunId);
    const bundle = await fetchRunBundle(activeRunId);
    if (bundle.detail) setRunDetail(bundle.detail);
    if (bundle.events) setRunEvents(bundle.events);
    if (bundle.verify) setRunVerify(bundle.verify);
    await refreshRunsList();
    announce(`Cancelled run ${activeRunId}`);
  }, [activeRunId, announce, refreshRunsList]);

  // Initial load
  useEffect(() => {
    let active = true;
    (async () => {
      const [k, p] = await Promise.all([fetchKinds(), fetchPresets()]);
      if (!active) return;
      setKinds(k);
      setPresets(p);
      const initial = p.find((x) => x.id === "diamond-race") || p[0];
      if (initial) {
        setSelectedPresetId(initial.id);
        await loadFromYaml(initial.yaml, true);
      }
      await refreshRunsList();
    })();
    return () => {
      active = false;
    };
  }, [loadFromYaml, refreshRunsList]);

  // Smart polling: ONLY poll actively while active run is "running", stop once terminal!
  useEffect(() => {
    if (!activeRunId) return;
    if (runDetail && runDetail.id === activeRunId && runDetail.status !== "running") {
      return;
    }
    let cancelled = false;
    const tick = async () => {
      const [bundle] = await Promise.all([fetchRunBundle(activeRunId), refreshRunsList()]);
      if (cancelled) return;
      if (bundle.detail) setRunDetail(bundle.detail);
      if (bundle.events) setRunEvents(bundle.events);
      if (bundle.verify) setRunVerify(bundle.verify);
    };
    const timer = window.setInterval(tick, 320);
    return () => {
      cancelled = true;
      window.clearInterval(timer);
    };
  }, [activeRunId, refreshRunsList, runDetail]);

  const handleUndo = useCallback(() => {
    if (past.length === 0) return;
    const prev = past[past.length - 1];
    setPast((p) => p.slice(0, -1));
    setFuture((f) => [cloneDoc(doc), ...f.slice(0, 24)]);
    void commitDoc(prev, { pushHistory: false });
  }, [commitDoc, doc, past]);

  const handleRedo = useCallback(() => {
    if (future.length === 0) return;
    const next = future[0];
    setFuture((f) => f.slice(1));
    setPast((p) => [...p.slice(-24), cloneDoc(doc)]);
    void commitDoc(next, { pushHistory: false });
  }, [commitDoc, doc, future]);

  const handleToggleFocusMode = useCallback(() => {
    setFocusMode((prev) => {
      const next = !prev;
      if (next) {
        leftPanelRef.current?.collapse();
        rightPanelRef.current?.collapse();
        dockPanelRef.current?.collapse();
        setLeftCollapsed(true);
        setRightCollapsed(true);
        setDockCollapsed(true);
      } else {
        leftPanelRef.current?.expand();
        rightPanelRef.current?.expand();
        dockPanelRef.current?.expand();
        setLeftCollapsed(false);
        setRightCollapsed(false);
        setDockCollapsed(false);
      }
      setFitTrigger((c) => c + 1);
      return next;
    });
  }, []);

  // Global keyboard shortcuts (Escape -> Overview, Ctrl+Z/Shift+Z, F -> Focus Mode)
  useEffect(() => {
    const onKeyDown = (e: KeyboardEvent) => {
      const target = e.target as HTMLElement | null;
      const inField =
        target &&
        (target.tagName === "INPUT" ||
          target.tagName === "TEXTAREA" ||
          target.tagName === "SELECT" ||
          target.isContentEditable);

      if (e.key === "Escape") {
        clearSelection();
        return;
      }
      if (inField) return;
      if ((e.ctrlKey || e.metaKey) && e.key.toLowerCase() === "z") {
        e.preventDefault();
        if (e.shiftKey) handleRedo();
        else handleUndo();
      } else if (e.key.toLowerCase() === "f" && !e.ctrlKey && !e.metaKey && !e.altKey) {
        e.preventDefault();
        handleToggleFocusMode();
      }
    };
    window.addEventListener("keydown", onKeyDown);
    return () => window.removeEventListener("keydown", onKeyDown);
  }, [clearSelection, handleRedo, handleToggleFocusMode, handleUndo]);

  const handleRenameNode = useCallback(
    (oldName: string, newName: string) => {
      if (doc.nodes.some((n) => n.name === newName)) return;
      const pos = positionsRef.current.get(oldName);
      if (pos) {
        positionsRef.current.delete(oldName);
        positionsRef.current.set(newName, pos);
      }
      const next = cloneDoc(doc);
      for (const n of next.nodes) {
        if (n.name === oldName) n.name = newName;
        n.depends_on = n.depends_on.map((d) => (d === oldName ? newName : d));
      }
      setSelectedNodeId(newName);
      void commitDoc(next);
    },
    [commitDoc, doc],
  );

  const handleUpdateNode = useCallback(
    (nodeName: string, patch: Partial<PipelineNodeSpec>) => {
      const next = cloneDoc(doc);
      const node = next.nodes.find((n) => n.name === nodeName);
      if (!node) return;
      Object.assign(node, patch);
      void commitDoc(next);
    },
    [commitDoc, doc],
  );

  const handleChangeKind = useCallback(
    (nodeName: string, kind: string) => {
      const defaults = { ...(kinds[kind]?.default_params || {}) };
      handleUpdateNode(nodeName, { kind, params: defaults });
    },
    [handleUpdateNode, kinds],
  );

  const handleDeleteNode = useCallback(
    (nodeName: string) => {
      positionsRef.current.delete(nodeName);
      const next = cloneDoc(doc);
      next.nodes = next.nodes
        .filter((n) => n.name !== nodeName)
        .map((n) => ({
          ...n,
          depends_on: n.depends_on.filter((d) => d !== nodeName),
        }));
      clearSelection();
      void commitDoc(next);
    },
    [clearSelection, commitDoc, doc],
  );

  const isRunning = runDetail?.status === "running";

  return (
    <div className="studio-root">
      <TopBar
        presets={presets}
        selectedPresetId={selectedPresetId}
        onSelectPreset={handleSelectPreset}
        workers={workers}
        onChangeWorkers={setWorkers}
        strategy={strategy}
        onChangeStrategy={setStrategy}
        onRun={() => void handleRun(false)}
        onRunConcurrent={() => void handleRun(true)}
        onCancel={() => void handleCancel()}
        isRunning={isRunning}
        focusMode={focusMode}
        onToggleFocusMode={handleToggleFocusMode}
      />

      <p role="status" className="sr-only">
        {statusAnnouncement}
      </p>

      <div className="workspace-body">
        {leftCollapsed && (
          <div className="collapsed-bar">
            <button
              type="button"
              className="btn btn-sm btn-ghost btn-icon"
              aria-label="Expand left sidebar"
              title="Expand sidebar"
              onClick={() => {
                leftPanelRef.current?.expand();
                setLeftCollapsed(false);
              }}
            >
              <CaretRight size={14} aria-hidden="true" />
            </button>
          </div>
        )}

        <PanelGroup direction="horizontal" autoSaveId="dagx-studio-horizontal-v2">
          <Panel
            ref={leftPanelRef}
            defaultSize={19}
            minSize={14}
            maxSize={30}
            collapsible
            collapsedSize={0}
            onCollapse={() => setLeftCollapsed(true)}
            onExpand={() => setLeftCollapsed(false)}
            className="panel-pane"
          >
            <LeftRail
              activeTab={railTab}
              onChangeTab={setRailTab}
              kinds={kinds}
              onQuickAddKind={(kind) => addNodeAt(kind)}
              runs={runs}
              activeRunId={activeRunId}
              onSelectRun={(id) => void handleSelectRun(id)}
              onCollapse={() => {
                leftPanelRef.current?.collapse();
                setLeftCollapsed(true);
              }}
            />
          </Panel>

          <PanelResizeHandle className="resize-handle" data-testid="resize-left" />

          <Panel defaultSize={58} minSize={36} className="panel-pane">
            <PanelGroup direction="vertical" autoSaveId="dagx-studio-vertical-v2">
              <Panel defaultSize={70} minSize={35} className="panel-pane">
                <ReactFlowProvider>
                  <CanvasWorkspace
                    nodes={rfNodes}
                    edges={rfEdges}
                    onNodesChange={handleNodesChange}
                    onEdgesChange={handleEdgesChange}
                    onConnect={handleFlowConnect}
                    onDropKind={(kind, pos) => addNodeAt(kind, pos)}
                    onSelectNode={selectNode}
                    onAutoLayout={() => {
                      positionsRef.current = computeDagrePositions(doc.nodes);
                      setRfNodes((prev) =>
                        prev.map((n) => ({
                          ...n,
                          position: positionsRef.current.get(n.id) || n.position,
                        })),
                      );
                      setFitTrigger((c) => c + 1);
                    }}
                    onNewBlank={() => {
                      clearSelection();
                      const blank: PipelineDoc = {
                        name: "custom-dag",
                        nodes: [
                          {
                            name: "start",
                            kind: "work",
                            depends_on: [],
                            retry: 0,
                            params: { duration_ms: 100, label: "start" },
                          },
                        ],
                      };
                      void commitDoc(blank, { relayout: true, resetRun: true });
                      setSelectedNodeId("start");
                    }}
                    onUndo={handleUndo}
                    onRedo={handleRedo}
                    canUndo={past.length > 0}
                    canRedo={future.length > 0}
                    showCritical={showCritical}
                    onToggleCritical={() => setShowCritical((s) => !s)}
                    viewMode={viewMode}
                    onChangeViewMode={setViewMode}
                    yamlText={yamlText}
                    onChangeYamlText={setYamlText}
                    onApplyYaml={() => void loadFromYaml(yamlText, true)}
                    validation={validation}
                    fitTrigger={fitTrigger}
                  />
                </ReactFlowProvider>
              </Panel>

              <PanelResizeHandle className="resize-handle" data-testid="resize-dock" />

              <Panel
                ref={dockPanelRef}
                defaultSize={30}
                minSize={12}
                maxSize={65}
                collapsible
                collapsedSize={6}
                onCollapse={() => setDockCollapsed(true)}
                onExpand={() => setDockCollapsed(false)}
                className="panel-pane"
              >
                <TelemetryDock
                  activeTab={dockTab}
                  onChangeTab={setDockTab}
                  collapsed={dockCollapsed}
                  onToggleCollapse={() => {
                    if (dockCollapsed) {
                      dockPanelRef.current?.expand();
                      setDockCollapsed(false);
                    } else {
                      dockPanelRef.current?.collapse();
                      setDockCollapsed(true);
                    }
                  }}
                  runDetail={runDetail}
                  runEvents={runEvents}
                  runVerify={runVerify}
                  totalEventsCount={totalEventsCount}
                  workers={workers}
                  strategy={strategy}
                  replayIndex={replayIndex}
                  onSetReplayIndex={setReplayIndex}
                  onSelectNode={selectNode}
                />
              </Panel>
            </PanelGroup>
          </Panel>

          <PanelResizeHandle className="resize-handle" data-testid="resize-right" />

          <Panel
            ref={rightPanelRef}
            defaultSize={23}
            minSize={18}
            maxSize={36}
            collapsible
            collapsedSize={0}
            onCollapse={() => setRightCollapsed(true)}
            onExpand={() => setRightCollapsed(false)}
            className="panel-pane"
          >
            <RightInspector
              doc={doc}
              selectedNodeId={selectedNodeId}
              kinds={kinds}
              validation={validation}
              runDetail={runDetail}
              onClearSelection={clearSelection}
              onCollapse={() => {
                rightPanelRef.current?.collapse();
                setRightCollapsed(true);
              }}
              onRenamePipeline={(name) => {
                const next = cloneDoc(doc);
                next.name = name;
                void commitDoc(next);
              }}
              onRenameNode={handleRenameNode}
              onChangeKind={handleChangeKind}
              onUpdateNode={handleUpdateNode}
              onDeleteNode={handleDeleteNode}
              onConnectEdge={handleConnectEdge}
              onRemoveEdge={handleRemoveEdge}
            />
          </Panel>
        </PanelGroup>

        {rightCollapsed && (
          <div className="collapsed-bar right">
            <button
              type="button"
              className="btn btn-sm btn-ghost btn-icon"
              aria-label="Expand right inspector"
              title="Expand inspector"
              onClick={() => {
                rightPanelRef.current?.expand();
                setRightCollapsed(false);
              }}
            >
              <CaretLeft size={14} aria-hidden="true" />
            </button>
          </div>
        )}
      </div>
    </div>
  );
}
