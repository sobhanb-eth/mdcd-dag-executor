export type NodeStatus =
  | "pending"
  | "ready"
  | "running"
  | "succeeded"
  | "failed"
  | "skipped"
  | "cancelled";

export type StrategyName = "fair" | "fifo" | "longest_path";

export type ViewMode = "canvas" | "split" | "yaml";

export type DockTab = "swimlanes" | "replay" | "invariants" | "outputs";

export interface KindSpec {
  category: "compute" | "fault" | "log-etl" | string;
  description: string;
  default_params: Record<string, string | number | boolean>;
}

export interface PresetItem {
  id: string;
  title: string;
  category: string;
  summary: string;
  yaml: string;
}

export interface PipelineNodeSpec {
  name: string;
  kind: string;
  depends_on: string[];
  retry: number;
  params: Record<string, string | number | boolean>;
}

export interface PipelineDoc {
  name: string;
  nodes: PipelineNodeSpec[];
}

export interface ValidatedNodeInfo extends PipelineNodeSpec {
  layer?: number;
  height?: number;
  is_leaf?: boolean;
  on_critical_path?: boolean;
  downstream_count?: number;
}

export interface ValidateResponse {
  valid: boolean;
  name?: string;
  error_type?: string;
  error?: string;
  cycle: string[];
  nodes: ValidatedNodeInfo[];
  edges: [string, string][];
  critical_path: string[];
  yaml?: string;
}

export interface RunSummary {
  id: string;
  name: string;
  status: "running" | "done" | "failed" | "cancelled";
  workers: number;
  strategy: StrategyName | string;
  total_nodes: number;
  counts: Record<string, number>;
  released_outputs: number;
  duration_ms: number;
  error: string;
}

export interface RunNodeRuntime extends ValidatedNodeInfo {
  state: NodeStatus;
  worker: string;
  attempts: number;
  duration_ms: number | null;
  preview: string;
  output: string;
  released: boolean;
  error: string;
}

export interface RunDetail {
  id: string;
  name: string;
  status: "running" | "done" | "failed" | "cancelled";
  error: string;
  workers: number;
  strategy: string;
  duration_ms: number;
  released_outputs: number;
  nodes: RunNodeRuntime[];
  edges: [string, string][];
  leaves: string[];
  critical_path: string[];
  outputs: Record<string, string>;
  yaml: string;
}

export interface TelemetryEvent {
  seq: number;
  at: number;
  offset_ms: number;
  kind: string;
  node: string | null;
  worker: string;
  attempt: number;
  error: string;
  note: string;
}

export interface RunEventsResponse {
  run_id: string;
  total_events: number;
  dropped_events: number;
  workers: string[];
  events: TelemetryEvent[];
}

export interface InvariantCheck {
  id: string;
  label: string;
  passed: boolean;
  detail: string;
}

export interface VerifyResponse {
  run_id: string;
  all_passed: boolean;
  checked_events: number;
  dropped_events: number;
  released_outputs: number;
  checks: InvariantCheck[];
}

export interface RunsListResponse {
  runs: RunSummary[];
  stats: {
    events: number;
    dropped: number;
    throughput_per_s: number;
    workers: number;
    workers_busy: number;
  };
}
