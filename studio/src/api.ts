import type {
  KindSpec,
  PipelineDoc,
  PresetItem,
  RunDetail,
  RunEventsResponse,
  RunsListResponse,
  StrategyName,
  ValidateResponse,
  VerifyResponse,
} from "./types";

async function requestJson<T>(url: string, init?: RequestInit): Promise<{ ok: boolean; status: number; data: T }> {
  const res = await fetch(url, init);
  const data = (await res.json()) as T;
  return { ok: res.ok, status: res.status, data };
}

export async function fetchKinds(): Promise<Record<string, KindSpec>> {
  const { ok, data } = await requestJson<{ kinds: Record<string, KindSpec> }>("/api/kinds");
  return ok ? data.kinds : {};
}

export async function fetchPresets(): Promise<PresetItem[]> {
  const { ok, data } = await requestJson<{ presets: PresetItem[] }>("/api/presets");
  return ok ? data.presets : [];
}

export async function validateGraph(graph: PipelineDoc): Promise<ValidateResponse> {
  const { data } = await requestJson<ValidateResponse>("/api/validate", {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ graph }),
  });
  return data;
}

export async function validateYaml(yaml: string): Promise<ValidateResponse> {
  const { data } = await requestJson<ValidateResponse>("/api/validate", {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ yaml }),
  });
  return data;
}

export async function startRunApi(params: {
  graph?: PipelineDoc;
  yaml?: string;
  workers: number;
  strategy: StrategyName;
  name_hint?: string;
}): Promise<{ ok: boolean; run_id?: string; error?: string; error_type?: string }> {
  const { ok, data } = await requestJson<{ run_id?: string; error?: string; error_type?: string }>("/api/runs", {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(params),
  });
  return { ok, ...data };
}

export async function cancelRunApi(runId: string): Promise<boolean> {
  const { ok, data } = await requestJson<{ cancelled: boolean }>(
    `/api/runs/${encodeURIComponent(runId)}/cancel`,
    { method: "POST" },
  );
  return ok && Boolean(data.cancelled);
}

export async function fetchRunsList(): Promise<RunsListResponse | null> {
  const { ok, data } = await requestJson<RunsListResponse>("/api/runs");
  return ok ? data : null;
}

export async function fetchRunBundle(runId: string): Promise<{
  detail: RunDetail | null;
  events: RunEventsResponse | null;
  verify: VerifyResponse | null;
}> {
  const enc = encodeURIComponent(runId);
  const [d, e, v] = await Promise.all([
    requestJson<RunDetail>(`/api/runs/${enc}`),
    requestJson<RunEventsResponse>(`/api/runs/${enc}/events`),
    requestJson<VerifyResponse>(`/api/runs/${enc}/verify`),
  ]);
  return {
    detail: d.ok ? d.data : null,
    events: e.ok ? e.data : null,
    verify: v.ok ? v.data : null,
  };
}
