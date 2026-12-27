"use client";

import { useEffect, useMemo, useState } from "react";
import Link from "next/link";
import {
  Activity,
  CheckCircle2,
  GitBranch,
  Loader2,
  Play,
  RefreshCw,
  RotateCcw,
  ShieldAlert,
  Wrench,
} from "lucide-react";
import { DagCanvas, type NodeRuntimeStatus } from "@/components/DagCanvas";
import { InterruptPanel } from "@/components/InterruptPanel";
import {
  compensateThread,
  fetchScenarios,
  fetchThreadDetail,
  fetchThreads,
  fetchThreadWebhooks,
  retryWebhookDelivery,
  streamResumeThread,
  streamStartThread,
  sweepSlaEscalations,
} from "@/lib/api";
import { formatCents, humanizeLabel, shortId } from "@/lib/format";
import type {
  ActorType,
  AuthorityRole,
  CheckpointView,
  HitlDecision,
  InterruptPayload,
  PolicyCitation,
  ScenarioPreset,
  ThreadSummary,
  ToolCallRecord,
  WebhookDelivery,
} from "@/lib/types";

interface TimelineEntry {
  id: string;
  node: string;
  event: string;
  summary: string;
  durationMs?: number;
  tone: "cyan" | "emerald" | "amber" | "rose" | "slate";
}

const NODE_SPECS: Record<string, { role: string; rule: string }> = {
  supervisor: {
    role: "Routes intake requests and enforces the graph step circuit breaker.",
    rule: "Transitions to escalation_fallback when step_count >= 12.",
  },
  triage: {
    role: "Extracts intent, order identifier, and integer-cent amount from ticket text.",
    rule: "Parses thousands separators ($1,200.50) and flags negative monetary strings.",
  },
  policy_rag: {
    role: "Runs hybrid policy retrieval combining cosine vector search and full-text rank.",
    rule: "Reciprocal Rank Fusion (k = 60) over vector(384) HNSW and tsvector GIN.",
  },
  tool_lookup: {
    role: "Reads the deterministic order ledger snapshot for the extracted order ID.",
    rule: "Fetches tier, total cents, delivery age, dispute status, and 90-day refund history.",
  },
  fraud_velocity_check: {
    role: "Parallel Send() worker inspecting prior 90-day refund counts and amount-to-total ratio.",
    rule: "Writes branch findings through the custom _merge_parallel_findings reducer.",
  },
  carrier_claim_check: {
    role: "Parallel Send() worker checking carrier delivery status, age, and region risk.",
    rule: "Flags disputed, refunded, delayed, or in-transit orders concurrently.",
  },
  customer_tenure_check: {
    role: "Parallel Send() worker verifying customer tier alignment and policy window fit.",
    rule: "Evaluates standard, plus, VIP, and enterprise SLA expectations in parallel.",
  },
  risk_aggregator: {
    role: "Fan-in barrier merging all 3 parallel verification branches into unified telemetry.",
    rule: "Deterministically advances step_count and records parallel_risk_check observations.",
  },
  action_guard: {
    role: "Evaluates financial ceilings, dual-control thresholds, policy windows, and velocity flags.",
    rule: "Triggers 2-stage 4-Eyes quorum at >= $1,000 or Enterprise disputed claims.",
  },
  hitl_pause: {
    role: "Suspends LangGraph execution at Gate 1 using interrupt() until an operator signs off.",
    rule: "Emits a SHA-256 stage-1 approval receipt and routes to Gate 2 or execute.",
  },
  second_hitl_pause: {
    role: "Second interrupt() gate enforcing 4-Eyes Quorum on high-value or Enterprise disputes.",
    rule: "Requires a distinct Finance Controller and prohibits raising payout above stage-1 cap.",
  },
  execute: {
    role: "Records an approved or auto-approved ledger adjustment.",
    rule: "Computes SHA-256 idempotency_key from thread_id, order_id, and approved cents.",
  },
  reject_case: {
    role: "Records a policy-cited denial with zero disbursed funds.",
    rule: "Sets approved_amount_cents = 0 and appends appeal instructions.",
  },
  escalation_fallback: {
    role: "Safety circuit breaker stopping infinite supervisor routing loops.",
    rule: "Marks thread loop_guard_escalated for manual operator intervention.",
  },
  respond: {
    role: "Compiles the grounded final resolution citing retrieved policy codes.",
    rule: "Uses optional LLM JSON output with deterministic fallback when keys are absent.",
  },
};

function statusBadgeClass(status: string | undefined): string {
  switch (status) {
    case "completed":
    case "auto_approved":
    case "approved":
      return "border-[#10b981]/40 bg-[#10b981]/10 text-[#6ee7b7]";
    case "interrupted":
    case "awaiting_second_signoff":
      return "border-[#f59e0b]/50 bg-[#f59e0b]/15 text-[#fcd34d]";
    case "rejected":
    case "failed":
    case "blocked_unverified_approval":
      return "border-[#f43f5e]/50 bg-[#f43f5e]/15 text-[#fda4af]";
    case "compensated":
      return "border-[#f59e0b]/45 bg-[#271d0b]/70 text-[#fde68a]";
    default:
      return "border-[#06b6d4]/40 bg-[#06b6d4]/10 text-[#67e8f9]";
  }
}

function slaBadgeClass(slaState: string | undefined): string {
  switch (slaState) {
    case "breached":
      return "border-[#f43f5e]/50 bg-[#f43f5e]/15 text-[#fda4af]";
    case "at_risk":
      return "border-[#f59e0b]/50 bg-[#f59e0b]/15 text-[#fcd34d]";
    case "on_time":
      return "border-[#10b981]/40 bg-[#10b981]/10 text-[#6ee7b7]";
    default:
      return "border-[#334155] bg-[#111827] text-[#cbd5e1]";
  }
}

export default function StudioPage() {
  const [scenarios, setScenarios] = useState<ScenarioPreset[]>([]);
  const [recentThreads, setRecentThreads] = useState<ThreadSummary[]>([]);
  const [selectedScenario, setSelectedScenario] = useState<string>("high_value_damaged");
  const [promptText, setPromptText] = useState<string>(
    "Order #ORD-8841 arrived damaged on day 9, issue a $180 refund and confirm VIP retention credit eligibility."
  );
  const [orderIdInput, setOrderIdInput] = useState<string>("ORD-8841");
  const [amountInput, setAmountInput] = useState<string>("180.00");

  const [activeThread, setActiveThread] = useState<ThreadSummary | null>(null);
  const [checkpoints, setCheckpoints] = useState<CheckpointView[]>([]);
  const [pendingInterrupt, setPendingInterrupt] = useState<InterruptPayload | null>(null);
  const [clauses, setClauses] = useState<PolicyCitation[]>([]);
  const [observations, setObservations] = useState<ToolCallRecord[]>([]);
  const [webhookDeliveries, setWebhookDeliveries] = useState<WebhookDelivery[]>([]);
  const [retryingDeliveryId, setRetryingDeliveryId] = useState<string | null>(null);
  const [timeline, setTimeline] = useState<TimelineEntry[]>([]);
  const [nodeStatuses, setNodeStatuses] = useState<Record<string, NodeRuntimeStatus>>({});
  const [nodeDurations, setNodeDurations] = useState<Record<string, number>>({});
  const [selectedNode, setSelectedNode] = useState<string | null>(null);

  const [running, setRunning] = useState(false);
  const [resuming, setResuming] = useState(false);
  const [queueFilter, setQueueFilter] = useState<
    "all" | "paused" | "finance" | "ops_leads" | "support" | "sla_risk"
  >("all");
  const [sweeping, setSweeping] = useState(false);
  const [compRole, setCompRole] = useState<AuthorityRole>("ops_lead");
  const [compReviewer, setCompReviewer] = useState("Jordan Blake");
  const [compReason, setCompReason] = useState("Duplicate settlement detected after bank reconciliation.");
  const [compensating, setCompensating] = useState(false);
  const [compError, setCompError] = useState<string | null>(null);
  const [notice, setNotice] = useState<{ kind: "error" | "ok"; text: string } | null>(null);

  useEffect(() => {
    fetchScenarios()
      .then((list) => {
        setScenarios(list);
        if (list.length > 0) {
          setSelectedScenario(list[0].key);
          setPromptText(list[0].message);
          setOrderIdInput(list[0].order_id ?? "");
          setAmountInput(
            list[0].requested_amount_cents
              ? (list[0].requested_amount_cents / 100).toFixed(2)
              : ""
          );
        }
      })
      .catch(() => {
        setNotice({
          kind: "error",
          text: "Could not load scenarios. Confirm the Python FastAPI server is running.",
        });
      });

    fetchThreads()
      .then((list) => setRecentThreads(list.slice(0, 25)))
      .catch(() => {});
  }, []);

  function hydrateFromDetail(
    thread: ThreadSummary,
    cps: CheckpointView[],
    intr: InterruptPayload | null
  ) {
    setActiveThread(thread);
    setCheckpoints(cps);
    setPendingInterrupt(intr);

    const nextStatuses: Record<string, NodeRuntimeStatus> = {};
    const nextDurations: Record<string, number> = {};
    const nextTimeline: TimelineEntry[] = [];
    for (const cp of cps) {
      if (cp.node_name === "__start__" || cp.node_name === "initial_state" || cp.node_name === "loop") continue;
      const isRejected = cp.node_name === "reject_case";
      nextStatuses[cp.node_name] = isRejected ? "rejected" : "completed";
      if (cp.duration_ms > 0) nextDurations[cp.node_name] = cp.duration_ms;
      nextTimeline.push({
        id: cp.checkpoint_id,
        node: cp.node_name,
        event: cp.pending_interrupt ? "interrupt" : "node_complete",
        summary: cp.pending_interrupt
          ? cp.pending_interrupt.summary ?? "Paused awaiting manual approval"
          : `Step ${cp.step_index} persisted`,
        durationMs: cp.duration_ms,
        tone: cp.pending_interrupt ? "amber" : isRejected ? "rose" : "emerald",
      });
    }
    if (intr) {
      const pauseNode =
        intr.approval_stage === "awaiting_second" ? "second_hitl_pause" : "hitl_pause";
      nextStatuses[pauseNode] = "interrupted";
    }
    setNodeStatuses(nextStatuses);
    setNodeDurations(nextDurations);
    setTimeline(nextTimeline);

    const latestState = cps.length > 0 ? cps[cps.length - 1].state : {};
    setClauses(
      Array.isArray(latestState.retrieved_clauses)
        ? (latestState.retrieved_clauses as PolicyCitation[])
        : []
    );
    setObservations(
      Array.isArray(latestState.tool_observations)
        ? (latestState.tool_observations as ToolCallRecord[])
        : []
    );
    fetchThreadWebhooks(thread.thread_id)
      .then((list) => setWebhookDeliveries(list))
      .catch(() => setWebhookDeliveries([]));
  }

  function applyScenario(preset: ScenarioPreset) {
    setSelectedScenario(preset.key);
    setPromptText(preset.message);
    setOrderIdInput(preset.order_id ?? "");
    setAmountInput(
      preset.requested_amount_cents
        ? (preset.requested_amount_cents / 100).toFixed(2)
        : ""
    );
    setNotice(null);
  }

  function resetCanvas() {
    setActiveThread(null);
    setCheckpoints([]);
    setPendingInterrupt(null);
    setClauses([]);
    setObservations([]);
    setWebhookDeliveries([]);
    setTimeline([]);
    setNodeStatuses({});
    setNodeDurations({});
    setSelectedNode(null);
    setNotice(null);
  }

  async function handleRun(e: React.FormEvent) {
    e.preventDefault();
    setNotice(null);
    if (promptText.trim().length < 3) {
      setNotice({ kind: "error", text: "Enter at least 3 characters in the ticket message." });
      return;
    }

    let cents: number | null = null;
    if (amountInput.trim() !== "") {
      const parsed = Number(amountInput);
      if (!Number.isFinite(parsed) || parsed < 0) {
        setNotice({ kind: "error", text: "Requested amount must be a valid non-negative number." });
        return;
      }
      cents = Math.round(parsed * 100);
    }

    resetCanvas();
    setRunning(true);
    setNodeStatuses({ supervisor: "active" });

    try {
      await streamStartThread(
        {
          message: promptText.trim(),
          scenario_key: selectedScenario,
          order_id: orderIdInput.trim() || null,
          requested_amount_cents: cents,
        },
        (evt) => {
          const d = evt.data;
          if (evt.event === "node_complete") {
            const node = String(d.node ?? "");
            const nextNode = typeof d.next_node === "string" ? d.next_node : null;
            const ms = typeof d.duration_ms === "number" ? d.duration_ms : undefined;
            setNodeStatuses((prev) => ({
              ...prev,
              [node]: node === "reject_case" ? "rejected" : "completed",
              ...(nextNode && nextNode !== "END" && nextNode !== "hitl_pause"
                ? { [nextNode]: "active" }
                : {}),
            }));
            if (ms) {
              setNodeDurations((prev) => ({ ...prev, [node]: ms }));
            }
            setTimeline((prev) => [
              ...prev,
              {
                id: `${node}-${prev.length}`,
                node,
                event: "node_complete",
                summary:
                  node === "action_guard" && Array.isArray(d.risk_reasons) && d.risk_reasons.length > 0
                    ? `Triggered ${d.risk_reasons.length} policy gate(s), risk ${Number(d.risk_score ?? 0).toFixed(2)}`
                    : node === "triage"
                      ? `Intent: ${humanizeLabel(String(d.intent ?? ""))} | Order: ${String(d.order_id ?? "None")}`
                      : `Step ${String(d.step_count ?? "")} completed`,
                durationMs: ms,
                tone: node === "reject_case" ? "rose" : "emerald",
              },
            ]);
          } else if (evt.event === "rag_hits" && Array.isArray(d.clauses)) {
            setClauses(d.clauses as PolicyCitation[]);
          } else if (evt.event === "tool_result" && Array.isArray(d.observations)) {
            setObservations(d.observations as ToolCallRecord[]);
          } else if (evt.event === "interrupt") {
            const intr = (d.interrupt as InterruptPayload) ?? {};
            const intrNode =
              typeof d.node === "string"
                ? d.node
                : intr.approval_stage === "awaiting_second"
                  ? "second_hitl_pause"
                  : "hitl_pause";
            setPendingInterrupt(intr);
            setNodeStatuses((prev) => ({
              ...prev,
              ...(intrNode === "second_hitl_pause" ? { hitl_pause: "completed" } : {}),
              [intrNode]: "interrupted",
            }));
            setTimeline((prev) => [
              ...prev,
              {
                id: `interrupt-${prev.length}`,
                node: intrNode,
                event: "interrupt",
                summary: intr.summary ?? "Paused for human approval",
                durationMs: typeof d.duration_ms === "number" ? d.duration_ms : undefined,
                tone: "amber",
              },
            ]);
          } else if (evt.event === "final") {
            const thread = d.thread as ThreadSummary;
            const cps = (d.checkpoints as CheckpointView[]) ?? [];
            const intr = (d.pending_interrupt as InterruptPayload | null) ?? null;
            setActiveThread(thread);
            setCheckpoints(cps);
            setPendingInterrupt(intr);
            if (thread.status === "interrupted") {
              setNotice({
                kind: "ok",
                text: `Thread ${shortId(thread.thread_id, 7)} paused at interrupt(). Review and resume below.`,
              });
            } else {
              setNotice({
                kind: "ok",
                text: `Thread ${shortId(thread.thread_id, 7)} completed with outcome ${humanizeLabel(thread.outcome)}.`,
              });
            }
          } else if (evt.event === "error") {
            setNotice({
              kind: "error",
              text: String(d.detail ?? "Graph execution encountered an error."),
            });
          }
        }
      );
      fetchThreads()
        .then((list) => setRecentThreads(list.slice(0, 25)))
        .catch(() => {});
    } catch (err) {
      setNotice({
        kind: "error",
        text: err instanceof Error ? err.message : "Failed to execute LangGraph run.",
      });
    } finally {
      setRunning(false);
    }
  }

  async function handleResumeDecision(payload: {
    decision: HitlDecision;
    reviewer_name: string;
    reviewer_note: string;
    modified_amount_cents?: number;
    actor_type: ActorType;
    actor_id: string;
    authority_role: AuthorityRole;
    source_system: string;
  }) {
    if (!activeThread) return;
    setResuming(true);
    setNotice(null);
    const headCp = checkpoints.length > 0 ? checkpoints[checkpoints.length - 1].checkpoint_id : null;
    let streamError: string | null = null;

    try {
      await streamResumeThread(
        activeThread.thread_id,
        { ...payload, expected_checkpoint_id: headCp },
        (evt) => {
          const d = evt.data;
          if (evt.event === "node_complete") {
            const node = String(d.node ?? "");
            const ms = typeof d.duration_ms === "number" ? d.duration_ms : undefined;
            setNodeStatuses((prev) => ({
              ...prev,
              [node]: node === "reject_case" ? "rejected" : "completed",
            }));
            if (ms) {
              setNodeDurations((prev) => ({ ...prev, [node]: ms }));
            }
            setTimeline((prev) => [
              ...prev,
              {
                id: `resume-${node}-${prev.length}`,
                node,
                event: "node_complete",
                summary:
                  node === "hitl_pause"
                    ? `Reviewer selected ${humanizeLabel(payload.decision)} (${humanizeLabel(payload.authority_role)})`
                    : `Step ${String(d.step_count ?? "")} completed`,
                durationMs: ms,
                tone: node === "reject_case" ? "rose" : "emerald",
              },
            ]);
          } else if (evt.event === "interrupt") {
            const intr = (d.interrupt as InterruptPayload) ?? {};
            const intrNode =
              typeof d.node === "string"
                ? d.node
                : intr.approval_stage === "awaiting_second"
                  ? "second_hitl_pause"
                  : "hitl_pause";
            setPendingInterrupt(intr);
            setNodeStatuses((prev) => ({
              ...prev,
              hitl_pause: "completed",
              [intrNode]: "interrupted",
            }));
            setTimeline((prev) => [
              ...prev,
              {
                id: `resume-interrupt-${prev.length}`,
                node: intrNode,
                event: "interrupt",
                summary: intr.summary ?? "Paused awaiting second 4-Eyes sign-off",
                durationMs: typeof d.duration_ms === "number" ? d.duration_ms : undefined,
                tone: "amber",
              },
            ]);
          } else if (evt.event === "tool_result" && Array.isArray(d.observations)) {
            setObservations(d.observations as ToolCallRecord[]);
          } else if (evt.event === "final") {
            const thread = d.thread as ThreadSummary;
            const cps = (d.checkpoints as CheckpointView[]) ?? [];
            const nextIntr = (d.pending_interrupt as InterruptPayload | null) ?? null;
            setActiveThread(thread);
            setCheckpoints(cps);
            setPendingInterrupt(nextIntr);
            if (thread.status === "interrupted" && nextIntr) {
              setNotice({
                kind: "ok",
                text: "Stage 1 approved. Thread paused at Gate 2 awaiting a distinct Finance Controller.",
              });
            } else {
              setNotice({
                kind: "ok",
                text: `Resumed thread completed (${humanizeLabel(thread.outcome)}).`,
              });
            }
          } else if (evt.event === "error") {
            const statusCode = typeof d.status === "number" ? `HTTP ${d.status}: ` : "";
            streamError = `${statusCode}${String(d.detail ?? "Resume failed.")}`;
            setNotice({ kind: "error", text: streamError });
          }
        }
      );
      if (streamError) {
        throw new Error(streamError);
      }
      fetchThreads()
        .then((list) => setRecentThreads(list.slice(0, 25)))
        .catch(() => {});
      fetchThreadWebhooks(activeThread.thread_id)
        .then((list) => setWebhookDeliveries(list))
        .catch(() => {});
    } finally {
      setResuming(false);
    }
  }

  async function handleRetryWebhook(deliveryId: string) {
    if (!activeThread) return;
    setRetryingDeliveryId(deliveryId);
    setNotice(null);
    try {
      const updated = await retryWebhookDelivery(deliveryId);
      setWebhookDeliveries((prev) =>
        prev.map((d) => (d.delivery_id === deliveryId ? updated : d))
      );
      setNotice({
        kind: updated.status === "delivered" ? "ok" : "error",
        text: `Webhook retry ${updated.status} (attempt ${updated.attempts}${updated.http_status ? `, HTTP ${updated.http_status}` : ""}).`,
      });
    } catch (err) {
      setNotice({
        kind: "error",
        text: err instanceof Error ? err.message : "Webhook retry failed.",
      });
    } finally {
      setRetryingDeliveryId(null);
    }
  }

  async function handleSweepSla() {
    setSweeping(true);
    setNotice(null);
    try {
      const res = await sweepSlaEscalations();
      setNotice({
        kind: "ok",
        text: `SLA sweep checked ${res.checked} paused thread(s), escalated ${res.escalated_count} breach(es).`,
      });
      const list = await fetchThreads();
      setRecentThreads(list.slice(0, 25));
    } catch (err) {
      setNotice({
        kind: "error",
        text: err instanceof Error ? err.message : "SLA sweep failed.",
      });
    } finally {
      setSweeping(false);
    }
  }

  async function handleCompensate(e: React.FormEvent) {
    e.preventDefault();
    if (!activeThread) return;
    setCompError(null);
    setNotice(null);
    setCompensating(true);
    try {
      const updated = await compensateThread(activeThread.thread_id, {
        reviewer_name: compReviewer.trim(),
        reason: compReason.trim(),
        authority_role: compRole,
        actor_type: "human_user",
        source_system: "studio_ui",
      });
      hydrateFromDetail(updated.thread, updated.checkpoints, updated.pending_interrupt);
      setNotice({
        kind: "ok",
        text: `Compensating reversal recorded for ${shortId(activeThread.thread_id, 7)}. Net payout is now $0.00.`,
      });
      const list = await fetchThreads();
      setRecentThreads(list.slice(0, 25));
    } catch (err) {
      setCompError(err instanceof Error ? err.message : "Saga reversal failed.");
    } finally {
      setCompensating(false);
    }
  }

  async function openExistingThread(threadId: string) {
    setNotice(null);
    try {
      const detail = await fetchThreadDetail(threadId);
      hydrateFromDetail(detail.thread, detail.checkpoints, detail.pending_interrupt);
    } catch (err) {
      setNotice({
        kind: "error",
        text: err instanceof Error ? err.message : "Failed to load thread.",
      });
    }
  }

  const selectedNodeCheckpoint = useMemo(() => {
    if (!selectedNode) return null;
    for (let i = checkpoints.length - 1; i >= 0; i -= 1) {
      if (checkpoints[i].node_name === selectedNode) return checkpoints[i];
    }
    return null;
  }, [checkpoints, selectedNode]);

  const headCheckpointId =
    checkpoints.length > 0 ? checkpoints[checkpoints.length - 1].checkpoint_id : null;
  const latestState = checkpoints.length > 0 ? checkpoints[checkpoints.length - 1].state : {};

  const queueCounts = useMemo(() => {
    return {
      all: recentThreads.length,
      paused: recentThreads.filter((t) => t.status === "interrupted").length,
      finance: recentThreads.filter((t) => t.assigned_team === "finance_approvals").length,
      ops_leads: recentThreads.filter((t) => t.assigned_team === "operations_leads").length,
      support: recentThreads.filter((t) => t.assigned_team === "support_ops").length,
      sla_risk: recentThreads.filter(
        (t) =>
          t.status === "interrupted" &&
          (t.sla_status?.sla_state === "at_risk" || t.sla_status?.sla_state === "breached")
      ).length,
    };
  }, [recentThreads]);

  const filteredThreads = useMemo(() => {
    return recentThreads
      .filter((t) => {
        if (queueFilter === "paused") return t.status === "interrupted";
        if (queueFilter === "finance") return t.assigned_team === "finance_approvals";
        if (queueFilter === "ops_leads") return t.assigned_team === "operations_leads";
        if (queueFilter === "support") return t.assigned_team === "support_ops";
        if (queueFilter === "sla_risk") {
          return (
            t.status === "interrupted" &&
            (t.sla_status?.sla_state === "at_risk" || t.sla_status?.sla_state === "breached")
          );
        }
        return true;
      })
      .slice(0, 8);
  }, [queueFilter, recentThreads]);

  const canCompensate =
    activeThread?.status === "completed" &&
    (activeThread.outcome === "auto_approved" ||
      activeThread.outcome === "approved" ||
      activeThread.outcome === "modified");

  return (
    <div className="space-y-5">
      <div className="flex flex-wrap items-end justify-between gap-3">
        <div>
          <h1 className="font-display text-2xl font-semibold tracking-tight text-[#f8fafc] sm:text-3xl">
            Live LangGraph DAG Studio
          </h1>
          <p className="mt-1 max-w-2xl text-sm text-[#94a3b8]">
            Run support and escalation requests through a stateful LangGraph workflow with
            PostgreSQL checkpoints, hybrid RRF policy retrieval, and human-in-the-loop pause gates.
          </p>
        </div>
        {activeThread && (
          <div className="flex flex-wrap items-center gap-2">
            <span
              className={`nowrap-control inline-flex items-center gap-1.5 rounded-md border px-2.5 py-1 text-xs font-medium ${statusBadgeClass(
                activeThread.status
              )}`}
            >
              <Activity className="h-3.5 w-3.5" aria-hidden="true" />
              {humanizeLabel(activeThread.status)}
            </span>
            <Link
              href={`/checkpoints?thread=${encodeURIComponent(activeThread.thread_id)}`}
              className="nowrap-control inline-flex items-center gap-1.5 rounded-md border border-[#334155] bg-[#111827] px-3 py-1.5 text-xs font-medium text-[#f8fafc] transition-colors hover:border-[#06b6d4] hover:text-[#67e8f9]"
            >
              <GitBranch className="h-3.5 w-3.5" aria-hidden="true" />
              <span>Inspect &amp; Fork</span>
            </Link>
          </div>
        )}
      </div>

      {notice && (
        <div
          role={notice.kind === "error" ? "alert" : "status"}
          className={`flex items-center gap-2 rounded-md border px-3 py-2 text-sm ${
            notice.kind === "error"
              ? "border-[#f43f5e]/50 bg-[#2b121b]/70 text-[#fecdd3]"
              : "border-[#10b981]/40 bg-[#0d2420]/80 text-[#a7f3d0]"
          }`}
        >
          {notice.kind === "error" ? (
            <ShieldAlert className="h-4 w-4 shrink-0" aria-hidden="true" />
          ) : (
            <CheckCircle2 className="h-4 w-4 shrink-0" aria-hidden="true" />
          )}
          <span>{notice.text}</span>
        </div>
      )}

      {/* Center-anchored LangGraph DAG Topology */}
      <DagCanvas
        nodeStatuses={nodeStatuses}
        nodeDurations={nodeDurations}
        selectedNode={selectedNode}
        onSelectNode={(id) => setSelectedNode((prev) => (prev === id ? null : id))}
      />

      {selectedNode && (
        <section className="surface-elevated min-w-0 rounded-lg p-3.5">
          <div className="mb-2 flex flex-wrap items-center justify-between gap-2">
            <div>
              <h3 className="font-display text-sm font-semibold text-[#f8fafc]">
                Node Inspector: {humanizeLabel(selectedNode)}
              </h3>
              {NODE_SPECS[selectedNode] && (
                <p className="mt-0.5 text-xs text-[#94a3b8]">
                  {NODE_SPECS[selectedNode].role} Rule:{" "}
                  <span className="text-[#cbd5e1]">{NODE_SPECS[selectedNode].rule}</span>
                </p>
              )}
            </div>
            {selectedNodeCheckpoint && (
              <span className="nowrap-control font-mono-tech text-xs text-[#94a3b8]">
                {shortId(selectedNodeCheckpoint.checkpoint_id, 10)}
              </span>
            )}
          </div>
          {selectedNodeCheckpoint ? (
            <pre className="max-h-56 overflow-auto rounded-md border border-[#1e293b] bg-[#0b1120] p-3 font-mono-tech text-xs text-[#cbd5e1]">
              {JSON.stringify(selectedNodeCheckpoint.state, null, 2)}
            </pre>
          ) : (
            <p className="rounded-md border border-dashed border-[#273549] bg-[#0b1120] px-3 py-3 text-xs text-[#94a3b8]">
              This node has not executed in the current view. Run a workflow to inspect its live
              serialized state snapshot.
            </p>
          )}
        </section>
      )}

      <div className="grid min-w-0 gap-5 lg:grid-cols-12">
        {/* Left column: Scenario Composer & Recent Threads */}
        <div className="min-w-0 space-y-4 lg:col-span-5">
          <form onSubmit={handleRun} className="surface-panel rounded-lg p-4">
            <div className="mb-3 flex items-center justify-between gap-2">
              <h2 className="font-display text-base font-semibold text-[#f8fafc]">
                Ticket Composer
              </h2>
              <button
                type="button"
                onClick={resetCanvas}
                className="nowrap-control inline-flex items-center gap-1 rounded border border-[#273549] bg-[#0b1120] px-2 py-1 text-xs text-[#94a3b8] transition-colors hover:text-[#f8fafc]"
              >
                <RotateCcw className="h-3 w-3" aria-hidden="true" />
                <span>Clear</span>
              </button>
            </div>

            {scenarios.length > 0 && (
              <div className="mb-3">
                <p className="mb-1.5 text-xs font-medium text-[#94a3b8]">
                  Seeded scenarios
                </p>
                <div className="flex flex-wrap gap-1.5">
                  {scenarios.map((preset) => {
                    const active = selectedScenario === preset.key;
                    return (
                      <button
                        key={preset.key}
                        type="button"
                        onClick={() => applyScenario(preset)}
                        className={`nowrap-control rounded-md border px-2.5 py-1 text-xs font-medium transition-colors ${
                          active
                            ? "border-[#06b6d4]/60 bg-[#06b6d4]/15 text-[#f8fafc]"
                            : "border-[#273549] bg-[#0b1120] text-[#cbd5e1] hover:border-[#475569]"
                        }`}
                      >
                        {preset.label}
                      </button>
                    );
                  })}
                </div>
              </div>
            )}

            <label className="block text-xs text-[#cbd5e1]">
              <span className="mb-1 block font-medium">Customer request</span>
              <textarea
                rows={3}
                maxLength={1200}
                value={promptText}
                onChange={(e) => setPromptText(e.target.value)}
                className="w-full resize-y rounded-md border border-[#334155] bg-[#0b1120] px-3 py-2 text-sm text-[#f8fafc] placeholder-[#64748b] focus:border-[#06b6d4] focus:outline-none"
                placeholder="Describe the refund, dispute, or SLA credit request..."
              />
            </label>

            <div className="mt-3 grid min-w-0 gap-3 sm:grid-cols-2">
              <label className="block min-w-0 text-xs text-[#cbd5e1]">
                <span className="mb-1 block font-medium">Order ID override</span>
                <input
                  type="text"
                  value={orderIdInput}
                  onChange={(e) => setOrderIdInput(e.target.value)}
                  placeholder="ORD-8841"
                  maxLength={24}
                  className="w-full rounded-md border border-[#334155] bg-[#0b1120] px-2.5 py-1.5 font-mono-tech text-sm text-[#f8fafc] placeholder-[#64748b] focus:border-[#06b6d4] focus:outline-none"
                />
              </label>

              <label className="block text-xs text-[#cbd5e1]">
                <span className="mb-1 block font-medium">Amount (USD)</span>
                <input
                  type="number"
                  step="0.01"
                  min="0"
                  value={amountInput}
                  onChange={(e) => setAmountInput(e.target.value)}
                  placeholder="Auto-extract"
                  className="w-full rounded-md border border-[#334155] bg-[#0b1120] px-2.5 py-1.5 font-mono-tech text-sm text-[#f8fafc] placeholder-[#64748b] focus:border-[#06b6d4] focus:outline-none"
                />
              </label>
            </div>

            <div className="mt-4 flex flex-wrap items-center justify-between gap-2">
              <span className="text-xs text-[#94a3b8]">
                Auto-approval ceiling: <span className="font-mono-tech text-[#cbd5e1]">$50.00</span>
              </span>
              <button
                type="submit"
                disabled={running}
                className="nowrap-control inline-flex items-center gap-1.5 rounded-md bg-[#06b6d4] px-4 py-2 text-sm font-semibold text-[#042f2e] transition-colors hover:bg-[#22d3ee] disabled:opacity-60"
              >
                {running ? (
                  <Loader2 className="h-4 w-4 animate-spin" aria-hidden="true" />
                ) : (
                  <Play className="h-4 w-4" aria-hidden="true" />
                )}
                <span>{running ? "Streaming Graph" : "Run Workflow"}</span>
              </button>
            </div>
          </form>

          {recentThreads.length > 0 && (
            <section className="surface-panel min-w-0 rounded-lg p-4">
              <div className="mb-2.5 flex flex-wrap items-center justify-between gap-2">
                <h2 className="font-display text-sm font-semibold text-[#f8fafc]">
                  Recent Workspace Threads
                </h2>
                <div className="flex items-center gap-2">
                  <button
                    type="button"
                    disabled={sweeping}
                    onClick={() => void handleSweepSla()}
                    className="nowrap-control inline-flex items-center gap-1 rounded border border-[#334155] bg-[#0b1120] px-2 py-0.5 text-[11px] font-medium text-[#cbd5e1] transition-colors hover:border-[#06b6d4] hover:text-[#f8fafc] disabled:opacity-60"
                  >
                    <RefreshCw
                      className={`h-3 w-3 ${sweeping ? "animate-spin" : ""}`}
                      aria-hidden="true"
                    />
                    <span>Sweep SLA</span>
                  </button>
                  <Link
                    href="/checkpoints"
                    className="nowrap-control text-xs font-medium text-[#67e8f9] hover:text-[#a5f3fc]"
                  >
                    All threads
                  </Link>
                </div>
              </div>

              <div className="mb-2.5 flex flex-wrap gap-1.5">
                {(
                  [
                    { key: "all", label: `All (${queueCounts.all})` },
                    { key: "paused", label: `Paused (${queueCounts.paused})` },
                    { key: "finance", label: `Finance (${queueCounts.finance})` },
                    { key: "ops_leads", label: `Ops Leads (${queueCounts.ops_leads})` },
                    { key: "support", label: `Support (${queueCounts.support})` },
                    { key: "sla_risk", label: `SLA At Risk (${queueCounts.sla_risk})` },
                  ] as const
                ).map((chip) => {
                  const active = queueFilter === chip.key;
                  return (
                    <button
                      key={chip.key}
                      type="button"
                      onClick={() => setQueueFilter(chip.key)}
                      className={`nowrap-control rounded border px-2 py-0.5 font-mono-tech text-[10px] font-medium transition-colors ${
                        active
                          ? "border-[#06b6d4]/60 bg-[#06b6d4]/15 text-[#f8fafc]"
                          : "border-[#273549] bg-[#0b1120] text-[#94a3b8] hover:border-[#475569] hover:text-[#cbd5e1]"
                      }`}
                    >
                      {chip.label}
                    </button>
                  );
                })}
              </div>

              <div className="space-y-1.5">
                {filteredThreads.length === 0 ? (
                  <p className="rounded-md border border-dashed border-[#273549] bg-[#0b1120] px-3 py-3 text-center text-xs text-[#94a3b8]">
                    No threads match this queue filter.
                  </p>
                ) : (
                  filteredThreads.map((t) => (
                    <button
                      key={t.thread_id}
                      type="button"
                      onClick={() => openExistingThread(t.thread_id)}
                      className={`flex w-full items-center justify-between gap-2 rounded-md border px-2.5 py-2 text-left transition-colors ${
                        activeThread?.thread_id === t.thread_id
                          ? "border-[#06b6d4]/50 bg-[#06b6d4]/10"
                          : "border-[#1e293b] bg-[#0b1120] hover:border-[#334155]"
                      }`}
                    >
                      <div className="min-w-0">
                        <p className="truncate text-xs font-medium text-[#f8fafc]">
                          {t.title}
                        </p>
                        <p className="font-mono-tech text-[11px] text-[#94a3b8]">
                          {shortId(t.thread_id, 7)}
                          {t.order_id ? ` | ${t.order_id}` : ""}
                          {t.status === "interrupted" && t.assigned_team
                            ? ` | ${humanizeLabel(t.assigned_team)}`
                            : ""}
                        </p>
                      </div>
                      <div className="flex shrink-0 flex-col items-end gap-1">
                        <span
                          className={`nowrap-control rounded border px-1.5 py-0.5 text-[10px] font-medium ${statusBadgeClass(
                            t.outcome === "compensated" ? "compensated" : t.status
                          )}`}
                        >
                          {humanizeLabel(t.outcome === "compensated" ? "compensated" : t.status)}
                        </span>
                        {t.status === "interrupted" &&
                          t.sla_status?.sla_state &&
                          ["on_time", "at_risk", "breached"].includes(t.sla_status.sla_state) && (
                            <span
                              className={`nowrap-control rounded border px-1.5 py-0.5 text-[10px] font-medium ${slaBadgeClass(
                                t.sla_status.sla_state
                              )}`}
                            >
                              SLA {humanizeLabel(t.sla_status.sla_state)}
                            </span>
                          )}
                      </div>
                    </button>
                  ))
                )}
              </div>
            </section>
          )}
        </div>

        {/* Right column: Interrupt Gate, SSE Timeline, Hybrid RAG, Tool Log, Final Summary */}
        <div className="min-w-0 space-y-4 lg:col-span-7">
          {pendingInterrupt && activeThread && (
            <InterruptPanel
              interrupt={pendingInterrupt}
              checkpointId={headCheckpointId}
              submitting={resuming}
              onSubmitDecision={handleResumeDecision}
            />
          )}

          {activeThread?.final_response && (
            <section className="surface-panel rounded-lg p-4">
              <div className="mb-2 flex flex-wrap items-center justify-between gap-2">
                <h2 className="font-display text-base font-semibold text-[#f8fafc]">
                  Resolution Summary
                </h2>
                <div className="flex flex-wrap items-center gap-1.5">
                  <span
                    className={`nowrap-control rounded border px-2 py-0.5 text-xs font-medium ${statusBadgeClass(
                      activeThread.outcome ?? activeThread.status
                    )}`}
                  >
                    {humanizeLabel(activeThread.outcome ?? activeThread.status)}
                  </span>
                  <span className="nowrap-control rounded border border-[#273549] bg-[#0b1120] px-2 py-0.5 font-mono-tech text-[11px] text-[#94a3b8]">
                    {humanizeLabel(activeThread.execution_mode)}
                  </span>
                </div>
              </div>
              <p className="text-sm leading-relaxed text-[#e2e8f0]">
                {activeThread.final_response}
              </p>
              {Boolean(latestState.hitl_reviewer || latestState.hitl_authority_role) && (
                <div className="mt-3 flex flex-wrap items-center gap-1.5 border-t border-[#1e293b] pt-2.5 text-[11px] text-[#94a3b8]">
                  {Boolean(latestState.hitl_reviewer) && (
                    <span className="nowrap-control rounded border border-[#273549] bg-[#0b1120] px-2 py-0.5 text-[#cbd5e1]">
                      Reviewer: {String(latestState.hitl_reviewer)}
                    </span>
                  )}
                  {Boolean(latestState.hitl_authority_role) && (
                    <span className="nowrap-control rounded border border-[#06b6d4]/35 bg-[#0b1120] px-2 py-0.5 text-[#a5f3fc]">
                      Role: {humanizeLabel(String(latestState.hitl_authority_role))}
                    </span>
                  )}
                  {Boolean(latestState.hitl_actor_type) && (
                    <span className="nowrap-control rounded border border-[#273549] bg-[#0b1120] px-2 py-0.5 text-[#cbd5e1]">
                      {humanizeLabel(String(latestState.hitl_actor_type))}
                    </span>
                  )}
                  {Boolean(latestState.hitl_source_system) && (
                    <span className="nowrap-control rounded border border-[#273549] bg-[#0b1120] px-2 py-0.5 text-[#cbd5e1]">
                      {humanizeLabel(String(latestState.hitl_source_system))}
                    </span>
                  )}
                  {Boolean(latestState.hitl_auth_method) && (
                    <span className="nowrap-control rounded border border-[#273549] bg-[#0b1120] px-2 py-0.5 font-mono-tech text-[#cbd5e1]">
                      {humanizeLabel(String(latestState.hitl_auth_method))}
                    </span>
                  )}
                  {typeof latestState.hitl_role_cap_cents === "number" && (
                    <span className="nowrap-control rounded border border-[#10b981]/35 bg-[#0b1120] px-2 py-0.5 font-mono-tech text-[#a7f3d0]">
                      {formatCents(latestState.hitl_role_cap_cents)} cap
                    </span>
                  )}
                  {Boolean(latestState.authority_policy_version) && (
                    <span className="nowrap-control rounded border border-[#273549] bg-[#0b1120] px-2 py-0.5 font-mono-tech text-[#94a3b8]">
                      {String(latestState.authority_policy_version)}
                    </span>
                  )}
                  {Boolean(latestState.hitl_delegated_by) && (
                    <span className="nowrap-control rounded border border-[#273549] bg-[#0b1120] px-2 py-0.5 text-[#cbd5e1]">
                      Delegated by: {String(latestState.hitl_delegated_by)}
                    </span>
                  )}
                  {Boolean(latestState.hitl_approval_payload_hash) && (
                    <span
                      title={String(latestState.hitl_approval_payload_hash)}
                      className="nowrap-control rounded border border-[#10b981]/35 bg-[#0b1120] px-2 py-0.5 font-mono-tech text-[#a7f3d0]"
                    >
                      Receipt: {shortId(String(latestState.hitl_approval_payload_hash), 8)}
                    </span>
                  )}
                  {typeof latestState.compensated_from_cents === "number" && (
                    <span className="nowrap-control rounded border border-[#f59e0b]/45 bg-[#271d0b]/70 px-2 py-0.5 font-mono-tech text-[#fde68a]">
                      Reversed: {formatCents(latestState.compensated_from_cents)}
                    </span>
                  )}
                </div>
              )}

              {canCompensate && (
                <form
                  onSubmit={handleCompensate}
                  className="mt-3 space-y-2.5 rounded-md border border-[#f59e0b]/35 bg-[#0b1120]/85 p-3"
                >
                  <div className="flex flex-wrap items-center justify-between gap-2">
                    <h3 className="font-display text-xs font-semibold text-[#fde68a]">
                      Saga Reversal (Finance Controller)
                    </h3>
                    <span className="nowrap-control font-mono-tech text-[11px] text-[#94a3b8]">
                      Net payout: {formatCents(Number(latestState.approved_amount_cents ?? 0))}
                    </span>
                  </div>
                  <div className="grid min-w-0 gap-2 sm:grid-cols-2">
                    <label className="block min-w-0 text-[11px] text-[#cbd5e1]">
                      <span className="mb-1 block font-medium">Authority role</span>
                      <select
                        value={compRole}
                        onChange={(e) => {
                          setCompRole(e.target.value as AuthorityRole);
                          setCompError(null);
                        }}
                        className="w-full min-w-0 rounded border border-[#334155] bg-[#111827] px-2 py-1 text-xs text-[#f8fafc] focus:border-[#06b6d4] focus:outline-none"
                      >
                        <option value="ops_lead">Ops Lead (tests 403 block)</option>
                        <option value="finance_controller">Finance Controller (authorized)</option>
                      </select>
                    </label>
                    <label className="block min-w-0 text-[11px] text-[#cbd5e1]">
                      <span className="mb-1 block font-medium">Operator name</span>
                      <input
                        type="text"
                        value={compReviewer}
                        onChange={(e) => setCompReviewer(e.target.value)}
                        maxLength={80}
                        className="w-full min-w-0 rounded border border-[#334155] bg-[#111827] px-2 py-1 text-xs text-[#f8fafc] focus:border-[#06b6d4] focus:outline-none"
                      />
                    </label>
                  </div>
                  <label className="block min-w-0 text-[11px] text-[#cbd5e1]">
                    <span className="mb-1 block font-medium">Reversal rationale</span>
                    <input
                      type="text"
                      minLength={5}
                      maxLength={500}
                      value={compReason}
                      onChange={(e) => setCompReason(e.target.value)}
                      className="w-full min-w-0 rounded border border-[#334155] bg-[#111827] px-2 py-1 text-xs text-[#f8fafc] focus:border-[#06b6d4] focus:outline-none"
                    />
                  </label>
                  {compError && (
                    <p role="alert" className="text-xs text-[#fecdd3]">
                      {compError}
                    </p>
                  )}
                  <div className="flex justify-end">
                    <button
                      type="submit"
                      disabled={compensating}
                      className="nowrap-control inline-flex items-center gap-1.5 rounded border border-[#f59e0b]/60 bg-[#f59e0b]/20 px-3 py-1 text-xs font-semibold text-[#fde68a] transition-colors hover:bg-[#f59e0b]/30 disabled:opacity-60"
                    >
                      {compensating && <Loader2 className="h-3.5 w-3.5 animate-spin" aria-hidden="true" />}
                      <span>Reverse Payout</span>
                    </button>
                  </div>
                </form>
              )}
            </section>
          )}

          <section className="surface-panel rounded-lg p-4">
            <h2 className="mb-2.5 font-display text-base font-semibold text-[#f8fafc]">
              Execution Timeline
            </h2>
            {timeline.length === 0 ? (
              <p className="rounded-md border border-dashed border-[#273549] bg-[#0b1120] px-3 py-5 text-center text-xs text-[#94a3b8]">
                Run a scenario or submit a custom request to stream LangGraph node transitions over SSE.
              </p>
            ) : (
              <ol className="space-y-1.5">
                {timeline.map((entry) => (
                  <li
                    key={entry.id}
                    className="flex flex-wrap items-center justify-between gap-2 rounded-md border border-[#1e293b] bg-[#0b1120] px-3 py-2 text-xs"
                  >
                    <div className="min-w-0 flex-1">
                      <span
                        className={`font-semibold ${
                          entry.tone === "amber"
                            ? "text-[#fcd34d]"
                            : entry.tone === "rose"
                              ? "text-[#fda4af]"
                              : "text-[#6ee7b7]"
                        }`}
                      >
                        {humanizeLabel(entry.node)}
                      </span>
                      <span className="ml-2 text-[#cbd5e1]">{entry.summary}</span>
                    </div>
                    {entry.durationMs !== undefined && entry.durationMs > 0 && (
                      <span className="nowrap-control font-mono-tech text-[11px] text-[#94a3b8]">
                        {entry.durationMs} ms
                      </span>
                    )}
                  </li>
                ))}
              </ol>
            )}
          </section>

          {clauses.length > 0 && (
            <section className="surface-panel min-w-0 rounded-lg p-4">
              <h2 className="mb-2.5 font-display text-base font-semibold text-[#f8fafc]">
                Hybrid Policy RAG Citations (RRF k=60)
              </h2>
              <div className="space-y-2">
                {clauses.map((c) => (
                  <article
                    key={c.policy_code}
                    className="rounded-md border border-[#1e293b] bg-[#0b1120] p-3"
                  >
                    <div className="mb-1 flex min-w-0 flex-wrap items-center justify-between gap-2">
                      <div className="flex min-w-0 items-center gap-2">
                        <span className="nowrap-control rounded border border-[#06b6d4]/40 bg-[#06b6d4]/10 px-1.5 py-0.5 font-mono-tech text-[11px] font-semibold text-[#67e8f9]">
                          {c.policy_code}
                        </span>
                        <h3 className="truncate text-xs font-semibold text-[#f8fafc]">
                          {c.title}
                        </h3>
                      </div>
                      <span className="font-mono-tech text-[11px] text-[#94a3b8]">
                        RRF {c.rrf_score.toFixed(4)} | cos {c.cosine_score.toFixed(2)} | v#
                        {c.vector_pos ?? "-"} f#{c.fts_pos ?? "-"}
                      </span>
                    </div>
                    <p className="text-xs leading-relaxed text-[#cbd5e1]">{c.content}</p>
                  </article>
                ))}
              </div>
            </section>
          )}

          {observations.length > 0 && (
            <section className="surface-panel rounded-lg p-4">
              <div className="mb-2.5 flex items-center gap-2">
                <Wrench className="h-4 w-4 text-[#94a3b8]" aria-hidden="true" />
                <h2 className="font-display text-base font-semibold text-[#f8fafc]">
                  Tool Execution Log
                </h2>
              </div>
              <div className="space-y-2">
                {observations.map((obs, idx) => (
                  <div
                    key={`${obs.tool_name}-${idx}`}
                    className="min-w-0 rounded-md border border-[#1e293b] bg-[#0b1120] p-2.5 text-xs"
                  >
                    <div className="mb-1 flex min-w-0 flex-wrap items-center justify-between gap-2">
                      <span className="break-all font-mono-tech font-semibold text-[#f8fafc] sm:break-normal">
                        {obs.tool_name}
                      </span>
                      <span className="nowrap-control font-mono-tech text-[11px] text-[#94a3b8]">
                        {obs.status === "ok"
                          ? "OK"
                          : obs.status === "warning"
                            ? "Flagged"
                            : obs.status === "blocked"
                              ? "Denied"
                              : "Skipped"}
                      </span>
                    </div>
                    <p className="text-[#cbd5e1]">{obs.output_summary}</p>
                    {obs.data && typeof obs.data.amount_cents === "number" && (
                      <p className="mt-1 font-mono-tech text-[11px] text-[#6ee7b7]">
                        Recorded amount: {formatCents(obs.data.amount_cents)}
                      </p>
                    )}
                  </div>
                ))}
              </div>
            </section>
          )}

          {webhookDeliveries.length > 0 && (
            <section className="surface-panel min-w-0 rounded-lg p-4">
              <div className="mb-2.5 flex flex-wrap items-center justify-between gap-2">
                <h2 className="font-display text-base font-semibold text-[#f8fafc]">
                  Webhook Deliveries ({webhookDeliveries.length})
                </h2>
              </div>
              <div className="space-y-2">
                {webhookDeliveries.map((wh) => (
                  <div
                    key={wh.delivery_id}
                    className="flex min-w-0 flex-wrap items-center justify-between gap-2 rounded-md border border-[#1e293b] bg-[#0b1120] p-2.5 text-xs"
                  >
                    <div className="min-w-0 flex-1">
                      <p className="font-mono-tech font-semibold text-[#f8fafc]">
                        {wh.event_type}
                      </p>
                      <p className="truncate font-mono-tech text-[11px] text-[#94a3b8]">
                        {wh.target_url_redacted} | attempt {wh.attempts}
                        {wh.http_status ? ` | HTTP ${wh.http_status}` : ""}
                        {wh.last_error ? ` | ${wh.last_error}` : ""}
                      </p>
                    </div>
                    <div className="flex shrink-0 items-center gap-2">
                      <span
                        className={`nowrap-control rounded border px-1.5 py-0.5 text-[10px] font-medium ${
                          wh.status === "delivered"
                            ? "border-[#10b981]/40 bg-[#10b981]/10 text-[#6ee7b7]"
                            : "border-[#f43f5e]/45 bg-[#f43f5e]/15 text-[#fda4af]"
                        }`}
                      >
                        {humanizeLabel(wh.status)}
                      </span>
                      <button
                        type="button"
                        disabled={retryingDeliveryId === wh.delivery_id}
                        onClick={() => void handleRetryWebhook(wh.delivery_id)}
                        className="nowrap-control rounded border border-[#334155] bg-[#111827] px-2 py-0.5 text-[11px] font-medium text-[#cbd5e1] hover:border-[#06b6d4] hover:text-[#f8fafc] disabled:opacity-60"
                      >
                        {retryingDeliveryId === wh.delivery_id ? "Retrying" : "Retry"}
                      </button>
                    </div>
                  </div>
                ))}
              </div>
            </section>
          )}
        </div>
      </div>
    </div>
  );
}
