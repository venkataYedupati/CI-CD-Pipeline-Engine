import type { LogEvent, Pipeline, Run } from "./types";

const API_BASE = import.meta.env.VITE_API_BASE ?? "";

async function request<T>(path: string, init?: RequestInit): Promise<T> {
  const response = await fetch(`${API_BASE}${path}`, {
    ...init,
    headers: {
      "Content-Type": "application/json",
      ...(init?.headers ?? {})
    }
  });
  if (!response.ok) {
    const body = await response.json().catch(() => ({ error: response.statusText }));
    throw new Error(body.error ?? response.statusText);
  }
  if (response.status === 204) {
    return undefined as T;
  }
  return response.json();
}

export function listPipelines(): Promise<Pipeline[]> {
  return request("/api/pipelines");
}

export function createPipeline(yaml: string): Promise<Pipeline> {
  return request("/api/pipelines", {
    method: "POST",
    body: JSON.stringify({ yaml })
  });
}

export function triggerRun(pipelineId: string): Promise<{ run: Run; position: number }> {
  return request(`/api/pipelines/${pipelineId}/run`, {
    method: "POST",
    body: JSON.stringify({ trigger: "manual", env: {} })
  });
}

export function listRuns(): Promise<Run[]> {
  return request("/api/runs");
}

export function getRun(runId: string): Promise<Run> {
  return request(`/api/runs/${runId}`);
}

export function cancelRun(runId: string): Promise<void> {
  return request(`/api/runs/${runId}`, { method: "DELETE" });
}

export function getStepLogs(runId: string, stepId: string): Promise<LogEvent[]> {
  return request(`/api/runs/${runId}/steps/${encodeURIComponent(stepId)}/logs`);
}

export function logSocketURL(runId: string): string {
  const base = API_BASE || window.location.origin;
  const url = new URL(`/ws/runs/${runId}/logs`, base);
  url.protocol = url.protocol === "https:" ? "wss:" : "ws:";
  return url.toString();
}
