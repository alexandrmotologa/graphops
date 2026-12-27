import type {
  ActorType,
  AuthorityRole,
  CompactionResponse,
  HealthResponse,
  HitlDecision,
  OrderRecord,
  PolicyCitation,
  PolicyImpactResponse,
  PolicyRecord,
  ScenarioPreset,
  ScopedTokenResponse,
  SseEvent,
  ThreadDetailResponse,
  ThreadSummary,
  WebhookDelivery,
} from "./types";

const WORKSPACE_STORAGE_KEY = "graphops_workspace_id";

export function getWorkspaceId(): string {
  if (typeof window === "undefined") return "demo-ops";
  let existing = window.localStorage.getItem(WORKSPACE_STORAGE_KEY);
  if (!existing || !/^[a-zA-Z0-9_-]{4,64}$/.test(existing)) {
    const rand = Math.random().toString(36).slice(2, 10);
    existing = `ws_${rand}`;
    window.localStorage.setItem(WORKSPACE_STORAGE_KEY, existing);
  }
  return existing;
}

function buildHeaders(extra?: Record<string, string>): Record<string, string> {
  return {
    "Content-Type": "application/json",
    "X-Workspace-Id": getWorkspaceId(),
    ...(extra ?? {}),
  };
}

async function parseError(res: Response): Promise<string> {
  try {
    const data = await res.json();
    if (typeof data?.detail === "string") return data.detail;
    return `Request failed (${res.status})`;
  } catch {
    return `Request failed (${res.status})`;
  }
}

export async function fetchHealth(): Promise<HealthResponse> {
  const res = await fetch("/api/health", { cache: "no-store" });
  if (!res.ok) throw new Error(await parseError(res));
  return res.json();
}

export async function fetchScenarios(): Promise<ScenarioPreset[]> {
  const res = await fetch("/api/scenarios", { cache: "no-store" });
  if (!res.ok) throw new Error(await parseError(res));
  const data = await res.json();
  return data.scenarios ?? [];
}

export async function fetchThreads(): Promise<ThreadSummary[]> {
  const res = await fetch("/api/threads", {
    headers: buildHeaders(),
    cache: "no-store",
  });
  if (!res.ok) throw new Error(await parseError(res));
  const data = await res.json();
  return data.threads ?? [];
}

export async function fetchThreadDetail(threadId: string): Promise<ThreadDetailResponse> {
  const res = await fetch(`/api/threads/${encodeURIComponent(threadId)}`, {
    headers: buildHeaders(),
    cache: "no-store",
  });
  if (!res.ok) throw new Error(await parseError(res));
  return res.json();
}

export async function deleteThread(threadId: string): Promise<void> {
  const res = await fetch(`/api/threads/${encodeURIComponent(threadId)}`, {
    method: "DELETE",
    headers: buildHeaders(),
  });
  if (!res.ok) throw new Error(await parseError(res));
}

export async function forkThread(
  sourceThreadId: string,
  payload: {
    checkpoint_id: string;
    title?: string;
    patch: Record<string, unknown>;
  }
): Promise<ThreadDetailResponse> {
  const res = await fetch(`/api/threads/${encodeURIComponent(sourceThreadId)}/fork`, {
    method: "POST",
    headers: buildHeaders(),
    body: JSON.stringify(payload),
  });
  if (!res.ok) throw new Error(await parseError(res));
  return res.json();
}

export async function downloadThreadExport(
  threadId: string,
  format: "json" | "csv" | "signed_bundle"
): Promise<void> {
  const res = await fetch(
    `/api/threads/${encodeURIComponent(threadId)}/export?format=${format}`,
    { headers: buildHeaders() }
  );
  if (!res.ok) throw new Error(await parseError(res));
  const blob = await res.blob();
  const url = URL.createObjectURL(blob);
  const a = document.createElement("a");
  a.href = url;
  a.download =
    format === "signed_bundle"
      ? `${threadId}_signed_bundle.json`
      : `${threadId}_audit.${format}`;
  document.body.appendChild(a);
  a.click();
  a.remove();
  URL.revokeObjectURL(url);
}

export async function fetchPolicies(): Promise<PolicyRecord[]> {
  const res = await fetch("/api/policies", {
    headers: buildHeaders(),
    cache: "no-store",
  });
  if (!res.ok) throw new Error(await parseError(res));
  const data = await res.json();
  return data.policies ?? [];
}

export async function createPolicy(payload: {
  policy_code: string;
  title: string;
  content: string;
  category: string;
  policy_window_days: number;
  auto_limit_cents: number;
}): Promise<PolicyRecord> {
  const res = await fetch("/api/policies", {
    method: "POST",
    headers: buildHeaders(),
    body: JSON.stringify(payload),
  });
  if (!res.ok) throw new Error(await parseError(res));
  const data = await res.json();
  return data.policy;
}

export async function deletePolicy(policyCode: string): Promise<void> {
  const res = await fetch(`/api/policies/${encodeURIComponent(policyCode)}`, {
    method: "DELETE",
    headers: buildHeaders(),
  });
  if (!res.ok) throw new Error(await parseError(res));
}

export async function searchPolicies(
  query: string,
  limit = 5
): Promise<{ rrf_k: number; hits: PolicyCitation[] }> {
  const res = await fetch("/api/policies/search", {
    method: "POST",
    headers: buildHeaders(),
    body: JSON.stringify({ query, limit }),
  });
  if (!res.ok) throw new Error(await parseError(res));
  return res.json();
}

export async function fetchOrders(): Promise<OrderRecord[]> {
  const res = await fetch("/api/orders", {
    headers: buildHeaders(),
    cache: "no-store",
  });
  if (!res.ok) throw new Error(await parseError(res));
  const data = await res.json();
  return data.orders ?? [];
}

async function consumeSseResponse(
  res: Response,
  onEvent: (event: SseEvent) => void
): Promise<void> {
  if (!res.ok || !res.body) {
    throw new Error(await parseError(res));
  }
  const reader = res.body.getReader();
  const decoder = new TextDecoder();
  let buffer = "";

  while (true) {
    const { done, value } = await reader.read();
    if (done) break;
    buffer += decoder.decode(value, { stream: true });

    let sep = buffer.indexOf("\n\n");
    while (sep !== -1) {
      const rawBlock = buffer.slice(0, sep);
      buffer = buffer.slice(sep + 2);
      sep = buffer.indexOf("\n\n");

      let eventName = "message";
      const dataLines: string[] = [];
      for (const line of rawBlock.split("\n")) {
        if (line.startsWith("event:")) {
          eventName = line.slice(6).trim();
        } else if (line.startsWith("data:")) {
          dataLines.push(line.slice(5).trim());
        }
      }
      if (dataLines.length > 0) {
        const joined = dataLines.join("\n");
        try {
          const parsed = JSON.parse(joined) as Record<string, unknown>;
          onEvent({ event: eventName, data: parsed });
        } catch {
          // ignore malformed keepalive chunk
        }
      }
    }
  }
}

export async function streamStartThread(
  payload: {
    message: string;
    title?: string;
    scenario_key?: string;
    order_id?: string | null;
    requested_amount_cents?: number | null;
  },
  onEvent: (event: SseEvent) => void
): Promise<void> {
  const res = await fetch("/api/threads/stream", {
    method: "POST",
    headers: buildHeaders({ Accept: "text/event-stream" }),
    body: JSON.stringify(payload),
  });
  await consumeSseResponse(res, onEvent);
}

export async function streamResumeThread(
  threadId: string,
  payload: {
    decision: HitlDecision;
    reviewer_name: string;
    reviewer_note?: string;
    modified_amount_cents?: number | null;
    expected_checkpoint_id?: string | null;
    actor_type?: ActorType;
    actor_id?: string | null;
    authority_role?: AuthorityRole;
    source_system?: string;
    delegated_by?: string | null;
  },
  onEvent: (event: SseEvent) => void
): Promise<void> {
  const res = await fetch(`/api/threads/${encodeURIComponent(threadId)}/resume/stream`, {
    method: "POST",
    headers: buildHeaders({ Accept: "text/event-stream" }),
    body: JSON.stringify(payload),
  });
  await consumeSseResponse(res, onEvent);
}

export async function sweepSlaEscalations(): Promise<{
  checked: number;
  escalated_count: number;
  escalated_thread_ids: string[];
}> {
  const res = await fetch("/api/threads/sweep-sla", {
    method: "POST",
    headers: buildHeaders(),
  });
  if (!res.ok) throw new Error(await parseError(res));
  return res.json();
}

export async function simulatePolicyImpact(payload: {
  policy_code: string;
  title: string;
  content: string;
  category: string;
  policy_window_days: number;
  auto_limit_cents: number;
  limit?: number;
}): Promise<PolicyImpactResponse> {
  const res = await fetch("/api/policies/simulate-impact", {
    method: "POST",
    headers: buildHeaders(),
    body: JSON.stringify(payload),
  });
  if (!res.ok) throw new Error(await parseError(res));
  return res.json();
}

export async function compensateThread(
  threadId: string,
  payload: {
    reviewer_name: string;
    reason: string;
    authority_role: AuthorityRole;
    actor_type?: ActorType;
    source_system?: string;
  }
): Promise<ThreadDetailResponse> {
  const res = await fetch(`/api/threads/${encodeURIComponent(threadId)}/compensate`, {
    method: "POST",
    headers: buildHeaders(),
    body: JSON.stringify(payload),
  });
  if (!res.ok) throw new Error(await parseError(res));
  return res.json();
}

export async function createScopedResumeToken(
  threadId: string,
  payload: {
    authority_role?: AuthorityRole;
    source_system?: string;
    ttl_seconds?: number;
    delegated_by?: string;
  }
): Promise<ScopedTokenResponse> {
  const res = await fetch(`/api/threads/${encodeURIComponent(threadId)}/resume-token`, {
    method: "POST",
    headers: buildHeaders(),
    body: JSON.stringify(payload),
  });
  if (!res.ok) throw new Error(await parseError(res));
  return res.json();
}

export async function resumeWithScopedToken(
  threadId: string,
  payload: {
    token: string;
    decision: HitlDecision;
    reviewer_name: string;
    reviewer_note?: string;
    modified_amount_cents?: number | null;
  }
): Promise<ThreadDetailResponse> {
  const res = await fetch(`/api/threads/${encodeURIComponent(threadId)}/resume/token`, {
    method: "POST",
    headers: buildHeaders(),
    body: JSON.stringify(payload),
  });
  if (!res.ok) throw new Error(await parseError(res));
  return res.json();
}

export async function compactThread(threadId: string): Promise<CompactionResponse> {
  const res = await fetch(`/api/threads/${encodeURIComponent(threadId)}/compact`, {
    method: "POST",
    headers: buildHeaders(),
  });
  if (!res.ok) throw new Error(await parseError(res));
  return res.json();
}

export async function fetchThreadWebhooks(threadId: string): Promise<WebhookDelivery[]> {
  const res = await fetch(`/api/threads/${encodeURIComponent(threadId)}/webhooks`, {
    headers: buildHeaders(),
    cache: "no-store",
  });
  if (!res.ok) throw new Error(await parseError(res));
  const data = await res.json();
  return data.deliveries ?? [];
}

export async function retryWebhookDelivery(deliveryId: string): Promise<WebhookDelivery> {
  const res = await fetch(`/api/webhooks/${encodeURIComponent(deliveryId)}/retry`, {
    method: "POST",
    headers: buildHeaders(),
  });
  if (!res.ok) throw new Error(await parseError(res));
  const data = await res.json();
  return data.delivery;
}
