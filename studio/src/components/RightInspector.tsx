import { useEffect, useState } from "react";
import {
  ArrowLeft,
  CaretRight,
  Check,
  Copy,
  Minus,
  Plus,
  Trash,
  WarningOctagon,
  Wrench,
  X,
} from "@phosphor-icons/react";
import type {
  KindSpec,
  PipelineDoc,
  PipelineNodeSpec,
  RunDetail,
  ValidateResponse,
} from "../types";

interface RightInspectorProps {
  doc: PipelineDoc;
  selectedNodeId: string | null;
  kinds: Record<string, KindSpec>;
  validation: ValidateResponse | null;
  runDetail: RunDetail | null;
  onClearSelection: () => void;
  onCollapse: () => void;
  onRenamePipeline: (name: string) => void;
  onRenameNode: (oldName: string, newName: string) => void;
  onChangeKind: (nodeName: string, kind: string) => void;
  onUpdateNode: (nodeName: string, patch: Partial<PipelineNodeSpec>) => void;
  onDeleteNode: (nodeName: string) => void;
  onConnectEdge: (source: string, target: string) => void;
  onRemoveEdge: (source: string, target: string) => void;
}

export function RightInspector({
  doc,
  selectedNodeId,
  kinds,
  validation,
  runDetail,
  onClearSelection,
  onCollapse,
  onRenamePipeline,
  onRenameNode,
  onChangeKind,
  onUpdateNode,
  onDeleteNode,
  onConnectEdge,
  onRemoveEdge,
}: RightInspectorProps) {
  const selectedNode = selectedNodeId
    ? doc.nodes.find((n) => n.name === selectedNodeId) || null
    : null;

  const [draftName, setDraftName] = useState("");
  const [draftPipeName, setDraftPipeName] = useState(doc.name);
  const [newParent, setNewParent] = useState("");
  const [copiedLeaf, setCopiedLeaf] = useState<string | null>(null);

  useEffect(() => {
    setDraftPipeName(doc.name);
  }, [doc.name]);

  useEffect(() => {
    setDraftName(selectedNode ? selectedNode.name : "");
    setNewParent("");
  }, [selectedNode?.name]);

  const handleCopy = async (key: string, text: string) => {
    try {
      await navigator.clipboard.writeText(text);
      setCopiedLeaf(key);
      window.setTimeout(() => setCopiedLeaf(null), 1500);
    } catch {
      // Clipboard unavailable in restricted context
    }
  };

  if (!selectedNode) {
    const crit = validation?.critical_path || [];
    const outputs = runDetail?.outputs || {};
    const outKeys = Object.keys(outputs);

    return (
      <aside className="panel-pane" aria-label="Pipeline overview inspector">
        <div className="inspector-header">
          <h2 className="inspector-title truncate">Pipeline Overview</h2>
          <button
            type="button"
            className="btn btn-sm btn-ghost btn-icon"
            aria-label="Collapse inspector"
            title="Collapse inspector"
            onClick={onCollapse}
          >
            <CaretRight size={14} aria-hidden="true" />
          </button>
        </div>

        <div className="panel-scroll">
          <div className="form-field">
            <label htmlFor="inp-pipe-name">Pipeline Name</label>
            <input
              id="inp-pipe-name"
              className="ui-input"
              type="text"
              value={draftPipeName}
              onChange={(e) => setDraftPipeName(e.target.value)}
              onBlur={() => {
                const trimmed = draftPipeName.trim();
                if (trimmed && trimmed !== doc.name) onRenamePipeline(trimmed);
              }}
              onKeyDown={(e) => {
                if (e.key === "Enter") (e.target as HTMLInputElement).blur();
              }}
            />
          </div>

          <div className="inspector-section" style={{ marginTop: 10 }}>
            <h4>Graph Metrics</h4>
            <dl className="kv-table tabular">
              <dt>Nodes</dt>
              <dd>{doc.nodes.length}</dd>
              <dt>Edges</dt>
              <dd>{validation?.edges.length ?? 0}</dd>
              <dt>Critical Path</dt>
              <dd>{crit.length ? crit.join(" -> ") : "n/a"}</dd>
              <dt>Active Run</dt>
              <dd>{runDetail ? runDetail.id : "none"}</dd>
              <dt>Run Status</dt>
              <dd>
                {runDetail ? (
                  <span className={`status-pill ${runDetail.status}`}>
                    <span className="status-dot" />
                    {runDetail.status}
                  </span>
                ) : (
                  "idle"
                )}
              </dd>
              <dt>FR-7 Freed</dt>
              <dd>{runDetail ? `${runDetail.released_outputs} intermediates` : "0"}</dd>
            </dl>
          </div>

          <div className="inspector-section">
            <h4>Leaf Outputs</h4>
            {outKeys.length === 0 ? (
              <div className="empty-state" style={{ padding: "6px 0" }}>
                Run the pipeline to inspect leaf outputs here, or click any node on the canvas to edit its parameters, retries, or fault injection.
              </div>
            ) : (
              outKeys.map((leaf) => (
                <div key={leaf} style={{ marginBottom: 10 }}>
                  <div style={{ display: "flex", justifyContent: "space-between", alignItems: "center" }}>
                    <strong className="mono" style={{ fontSize: 12 }}>
                      {leaf}
                    </strong>
                    <button
                      type="button"
                      className="btn btn-sm btn-ghost"
                      onClick={() => handleCopy(leaf, outputs[leaf])}
                    >
                      {copiedLeaf === leaf ? (
                        <>
                          <Check size={12} aria-hidden="true" />
                          Copied
                        </>
                      ) : (
                        <>
                          <Copy size={12} aria-hidden="true" />
                          Copy
                        </>
                      )}
                    </button>
                  </div>
                  <pre className="output-pre">{outputs[leaf]}</pre>
                </div>
              ))
            )}
          </div>
        </div>
      </aside>
    );
  }

  const rtNode = runDetail?.nodes.find((n) => n.name === selectedNode.name) || null;
  const valNode = validation?.nodes.find((n) => n.name === selectedNode.name) || null;
  const isFailing = selectedNode.kind === "fail";
  const kindNames = Object.keys(kinds);
  const availableParents = doc.nodes.filter(
    (n) => n.name !== selectedNode.name && !selectedNode.depends_on.includes(n.name),
  );
  const defaultParams = kinds[selectedNode.kind]?.default_params || {};
  const paramKeys = Array.from(
    new Set([...Object.keys(defaultParams), ...Object.keys(selectedNode.params || {})]),
  );

  return (
    <aside className="panel-pane" aria-label={`Node inspector for ${selectedNode.name}`}>
      <div className="inspector-header">
        <button
          type="button"
          className="btn btn-sm btn-ghost"
          data-testid="btn-back-overview"
          onClick={onClearSelection}
          title="Return to Pipeline Overview (Escape)"
        >
          <ArrowLeft size={14} aria-hidden="true" />
          Overview
        </button>

        <h2 className="inspector-title truncate mono" title={selectedNode.name}>
          {selectedNode.name}
        </h2>

        <button
          type="button"
          className="btn btn-sm btn-ghost btn-icon"
          aria-label="Collapse inspector"
          title="Collapse inspector"
          onClick={onCollapse}
        >
          <CaretRight size={14} aria-hidden="true" />
        </button>
      </div>

      <div className="panel-scroll">
        <div className="form-field">
          <label htmlFor="inp-node-name">Node Name</label>
          <input
            id="inp-node-name"
            className="ui-input mono"
            type="text"
            value={draftName}
            onChange={(e) => setDraftName(e.target.value)}
            onBlur={() => {
              const trimmed = draftName.trim();
              if (trimmed && trimmed !== selectedNode.name) {
                onRenameNode(selectedNode.name, trimmed);
              } else {
                setDraftName(selectedNode.name);
              }
            }}
            onKeyDown={(e) => {
              if (e.key === "Enter") (e.target as HTMLInputElement).blur();
            }}
          />
        </div>

        <div className="form-row-2">
          <div className="form-field">
            <label htmlFor="sel-node-kind">Kind (Factory)</label>
            <select
              id="sel-node-kind"
              className="ui-select mono"
              value={selectedNode.kind}
              onChange={(e) => onChangeKind(selectedNode.name, e.target.value)}
            >
              {kindNames.map((k) => (
                <option key={k} value={k}>
                  {k}
                </option>
              ))}
            </select>
          </div>

          <div className="form-field">
            <label>Retries</label>
            <div className="stepper" role="group" aria-label="Retry count">
              <button
                type="button"
                aria-label="Decrease retries"
                disabled={selectedNode.retry <= 0}
                onClick={() =>
                  onUpdateNode(selectedNode.name, { retry: Math.max(0, selectedNode.retry - 1) })
                }
              >
                <Minus size={12} aria-hidden="true" />
              </button>
              <span className="tabular">{selectedNode.retry}</span>
              <button
                type="button"
                aria-label="Increase retries"
                disabled={selectedNode.retry >= 10}
                onClick={() =>
                  onUpdateNode(selectedNode.name, { retry: Math.min(10, selectedNode.retry + 1) })
                }
              >
                <Plus size={12} aria-hidden="true" />
              </button>
            </div>
          </div>
        </div>

        <div className="form-field" style={{ display: "flex", gap: 6 }}>
          <button
            type="button"
            className={`btn btn-sm ${isFailing ? "btn-primary" : "btn-danger"}`}
            style={{ flex: 1 }}
            onClick={() => {
              if (isFailing) {
                onChangeKind(selectedNode.name, "work");
              } else {
                onUpdateNode(selectedNode.name, {
                  kind: "fail",
                  params: {
                    duration_ms: 90,
                    message: `injected failure at ${selectedNode.name}`,
                  },
                });
              }
            }}
          >
            {isFailing ? (
              <>
                <Wrench size={13} aria-hidden="true" />
                Restore to Work
              </>
            ) : (
              <>
                <WarningOctagon size={13} aria-hidden="true" />
                Inject Failure Here
              </>
            )}
          </button>

          <button
            type="button"
            className="btn btn-sm btn-ghost btn-icon"
            aria-label={`Delete node ${selectedNode.name}`}
            title="Delete node"
            onClick={() => onDeleteNode(selectedNode.name)}
          >
            <Trash size={14} aria-hidden="true" />
          </button>
        </div>

        <div className="form-field">
          <label>Upstream Dependencies</label>
          <div className="chip-wrap">
            {selectedNode.depends_on.length === 0 ? (
              <span style={{ fontSize: 11.5, color: "var(--ink-muted)" }}>
                Root node (0 dependencies)
              </span>
            ) : (
              selectedNode.depends_on.map((dep) => (
                <span key={dep} className="dep-pill">
                  {dep}
                  <button
                    type="button"
                    aria-label={`Remove dependency ${dep}`}
                    onClick={() => onRemoveEdge(dep, selectedNode.name)}
                  >
                    <X size={11} weight="bold" aria-hidden="true" />
                  </button>
                </span>
              ))
            )}
          </div>

          {availableParents.length > 0 && (
            <div style={{ display: "flex", gap: 6, marginTop: 7 }}>
              <select
                className="ui-select"
                aria-label="Select parent node to wire"
                value={newParent}
                onChange={(e) => setNewParent(e.target.value)}
                style={{ flex: 1 }}
              >
                <option value="">Add dependency...</option>
                {availableParents.map((p) => (
                  <option key={p.name} value={p.name}>
                    {p.name}
                  </option>
                ))}
              </select>
              <button
                type="button"
                className="btn btn-sm"
                disabled={!newParent}
                onClick={() => {
                  if (!newParent) return;
                  onConnectEdge(newParent, selectedNode.name);
                  setNewParent("");
                }}
              >
                Wire
              </button>
            </div>
          )}
        </div>

        {paramKeys.length > 0 && (
          <div className="inspector-section">
            <h4>Parameters</h4>
            {paramKeys.map((pk) => {
              const rawVal =
                selectedNode.params[pk] !== undefined
                  ? selectedNode.params[pk]
                  : defaultParams[pk] ?? "";
              const isNum = typeof rawVal === "number";
              return (
                <div className="form-field" key={pk} style={{ marginBottom: 8 }}>
                  <label className="mono" htmlFor={`param-${selectedNode.name}-${pk}`}>
                    {pk}
                  </label>
                  <input
                    id={`param-${selectedNode.name}-${pk}`}
                    className="ui-input mono"
                    type={isNum ? "number" : "text"}
                    value={String(rawVal)}
                    onChange={(e) => {
                      const nextVal = isNum ? Number(e.target.value) : e.target.value;
                      onUpdateNode(selectedNode.name, {
                        params: { ...selectedNode.params, [pk]: nextVal },
                      });
                    }}
                  />
                </div>
              );
            })}
          </div>
        )}

        <div className="inspector-section">
          <h4>Execution &amp; Impact</h4>
          <dl className="kv-table tabular">
            <dt>State</dt>
            <dd>
              <span className={`status-pill ${rtNode?.state || "pending"}`}>
                <span className="status-dot" />
                {rtNode?.state || "pending"}
              </span>
            </dd>
            <dt>Worker</dt>
            <dd>{rtNode?.worker || "unassigned"}</dd>
            <dt>Attempts</dt>
            <dd>{rtNode?.attempts ?? 0}</dd>
            <dt>Duration</dt>
            <dd>{rtNode?.duration_ms != null ? `${rtNode.duration_ms} ms` : "n/a"}</dd>
            <dt>Downstream</dt>
            <dd>
              {valNode?.downstream_count != null
                ? `${valNode.downstream_count} node(s) impacted`
                : "n/a"}
            </dd>
            <dt>FR-7 Memory</dt>
            <dd>
              {rtNode
                ? rtNode.released
                  ? "Released after consumers finished"
                  : rtNode.is_leaf
                    ? "Leaf output retained"
                    : "Live / pending"
                : "n/a"}
            </dd>
          </dl>

          {rtNode?.error ? (
            <pre className="output-pre err">{rtNode.error}</pre>
          ) : rtNode && (rtNode.output || rtNode.preview) ? (
            <pre className="output-pre">{rtNode.output || rtNode.preview}</pre>
          ) : null}
        </div>
      </div>
    </aside>
  );
}
