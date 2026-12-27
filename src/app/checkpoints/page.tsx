"use client";

import { Suspense, useCallback, useEffect, useState } from "react";
import { useSearchParams } from "next/navigation";
import {
  CheckCircle2,
  Download,
  GitBranch,
  GitFork,
  Loader2,
  Minimize2,
  ShieldAlert,
  ShieldCheck,
  Trash2,
} from "lucide-react";
import {
  compactThread,
  deleteThread,
  downloadThreadExport,
  fetchThreadDetail,
  fetchThreads,
  forkThread,
} from "@/lib/api";
import { formatCents, formatRelativeTime, humanizeLabel, shortId } from "@/lib/format";
import type { CheckpointView, CustomerTier, ParentSummary, ThreadSummary } from "@/lib/types";

function CheckpointsContent() {
  const searchParams = useSearchParams();
  const initialThreadId = searchParams.get("thread");

  const [threads, setThreads] = useState<ThreadSummary[]>([]);
  const [selectedThreadId, setSelectedThreadId] = useState<string | null>(initialThreadId);
  const [activeThread, setActiveThread] = useState<ThreadSummary | null>(null);
  const [parentSummary, setParentSummary] = useState<ParentSummary | null>(null);
  const [checkpoints, setCheckpoints] = useState<CheckpointView[]>([]);
  const [selectedCpId, setSelectedCpId] = useState<string | null>(null);

  const [forkTitle, setForkTitle] = useState("");
  const [forkMessage, setForkMessage] = useState("");
  const [forkOrderId, setForkOrderId] = useState("");
  const [forkDollars, setForkDollars] = useState("");
  const [forkTier, setForkTier] = useState<"" | CustomerTier>("");
  const [forkNote, setForkNote] = useState("");

  const [loading, setLoading] = useState(true);
  const [forking, setForking] = useState(false);
  const [compacting, setCompacting] = useState(false);
  const [notice, setNotice] = useState<{ kind: "error" | "ok"; text: string } | null>(null);

  const loadThreadList = useCallback(async (preferredId?: string | null) => {
    setLoading(true);
    try {
      const list = await fetchThreads();
      setThreads(list);
      const nextId =
        preferredId && list.some((t) => t.thread_id === preferredId)
          ? preferredId
          : list[0]?.thread_id ?? null;
      setSelectedThreadId(nextId);
    } catch (err) {
      setNotice({
        kind: "error",
        text: err instanceof Error ? err.message : "Failed to fetch threads.",
      });
    } finally {
      setLoading(false);
    }
  }, []);

  useEffect(() => {
    void loadThreadList(initialThreadId);
  }, [initialThreadId, loadThreadList]);

  useEffect(() => {
    if (!selectedThreadId) {
      setActiveThread(null);
      setCheckpoints([]);
      setSelectedCpId(null);
      return;
    }
    let active = true;
    fetchThreadDetail(selectedThreadId)
      .then((detail) => {
        if (!active) return;
        setActiveThread(detail.thread);
        setParentSummary(detail.parent_summary ?? null);
        setCheckpoints(detail.checkpoints);
        const preferredCp =
          detail.checkpoints.find((c) => c.node_name === "tool_lookup") ??
          detail.checkpoints[detail.checkpoints.length - 1] ??
          null;
        setSelectedCpId(preferredCp?.checkpoint_id ?? null);
        if (preferredCp) {
          const amt = Number(preferredCp.state.requested_amount_cents ?? 0);
          setForkOrderId(String(preferredCp.state.order_id ?? ""));
          setForkDollars(amt > 0 ? (amt / 100).toFixed(2) : "");
        }
      })
      .catch((err) => {
        if (!active) return;
        setNotice({
          kind: "error",
          text: err instanceof Error ? err.message : "Failed to load checkpoints.",
        });
      });
    return () => {
      active = false;
    };
  }, [selectedThreadId]);

  const selectedCp = checkpoints.find((c) => c.checkpoint_id === selectedCpId) ?? null;
  const latestCpState = checkpoints.length > 0 ? checkpoints[checkpoints.length - 1].state : {};

  function slaPillClass(slaState: string | undefined): string {
    if (slaState === "breached") return "border-[#f43f5e]/50 bg-[#f43f5e]/15 text-[#fda4af]";
    if (slaState === "at_risk") return "border-[#f59e0b]/50 bg-[#f59e0b]/15 text-[#fcd34d]";
    if (slaState === "on_time") return "border-[#10b981]/40 bg-[#10b981]/10 text-[#6ee7b7]";
    return "border-[#273549] bg-[#111827] text-[#cbd5e1]";
  }

  async function handleFork(e: React.FormEvent) {
    e.preventDefault();
    if (!activeThread || !selectedCp) return;
    setForking(true);
    setNotice(null);

    const patch: Record<string, unknown> = {};
    if (forkMessage.trim()) patch.user_message = forkMessage.trim();
    if (forkOrderId.trim()) patch.order_id = forkOrderId.trim().toUpperCase();
    if (forkDollars.trim()) {
      const parsed = Number(forkDollars);
      if (!Number.isFinite(parsed) || parsed < 0) {
        setNotice({ kind: "error", text: "Enter a valid non-negative USD amount for the fork." });
        setForking(false);
        return;
      }
      patch.requested_amount_cents = Math.round(parsed * 100);
    }
    if (forkTier) patch.customer_tier_override = forkTier;
    if (forkNote.trim()) patch.policy_override_note = forkNote.trim();

    try {
      const forked = await forkThread(activeThread.thread_id, {
        checkpoint_id: selectedCp.checkpoint_id,
        title: forkTitle.trim() || undefined,
        patch,
      });
      setNotice({
        kind: "ok",
        text: `Forked immutable branch ${shortId(forked.thread.thread_id, 7)} (${humanizeLabel(
          forked.thread.outcome ?? forked.thread.status
        )}). Original thread unchanged.`,
      });
      setForkTitle("");
      setForkMessage("");
      setForkNote("");
      await loadThreadList(forked.thread.thread_id);
    } catch (err) {
      setNotice({
        kind: "error",
        text: err instanceof Error ? err.message : "Failed to fork thread.",
      });
    } finally {
      setForking(false);
    }
  }

  async function handleCompact() {
    if (!activeThread) return;
    setCompacting(true);
    setNotice(null);
    try {
      const res = await compactThread(activeThread.thread_id);
      setActiveThread(res.detail.thread);
      setCheckpoints(res.detail.checkpoints);
      setNotice({
        kind: "ok",
        text: `Compacted history: kept ${res.kept_checkpoints}, pruned ${res.removed_checkpoints}, reclaimed ${res.reclaimed_bytes} bytes.`,
      });
      await loadThreadList(activeThread.thread_id);
    } catch (err) {
      setNotice({
        kind: "error",
        text: err instanceof Error ? err.message : "Compaction failed.",
      });
    } finally {
      setCompacting(false);
    }
  }

  async function handleDelete(threadId: string) {
    setNotice(null);
    try {
      await deleteThread(threadId);
      setNotice({ kind: "ok", text: `Deleted thread ${shortId(threadId, 7)}.` });
      await loadThreadList(threadId === selectedThreadId ? null : selectedThreadId);
    } catch (err) {
      setNotice({
        kind: "error",
        text: err instanceof Error ? err.message : "Failed to delete thread.",
      });
    }
  }

  return (
    <div className="space-y-5">
      <div className="flex flex-wrap items-end justify-between gap-3">
        <div>
          <h1 className="font-display text-2xl font-semibold tracking-tight text-[#f8fafc] sm:text-3xl">
            Checkpoint History &amp; Time-Travel Forking
          </h1>
          <p className="mt-1 max-w-2xl text-sm text-[#94a3b8]">
            Inspect serialized LangGraph state deltas between steps and branch any historical
            checkpoint into a new thread without mutating the source audit log.
          </p>
        </div>

        {activeThread && (
          <div className="flex flex-wrap items-center gap-2">
            {activeThread.status === "completed" && (
              <button
                type="button"
                disabled={compacting}
                onClick={() => void handleCompact()}
                className="nowrap-control inline-flex items-center gap-1.5 rounded-md border border-[#f59e0b]/45 bg-[#271d0b]/70 px-3 py-1.5 text-xs font-medium text-[#fde68a] hover:border-[#f59e0b] disabled:opacity-60"
              >
                {compacting ? (
                  <Loader2 className="h-3.5 w-3.5 animate-spin" aria-hidden="true" />
                ) : (
                  <Minimize2 className="h-3.5 w-3.5" aria-hidden="true" />
                )}
                <span>Compact History</span>
              </button>
            )}
            <button
              type="button"
              onClick={() => void downloadThreadExport(activeThread.thread_id, "signed_bundle")}
              className="nowrap-control inline-flex items-center gap-1.5 rounded-md border border-[#10b981]/45 bg-[#0d2420]/80 px-3 py-1.5 text-xs font-medium text-[#a7f3d0] hover:border-[#10b981]"
            >
              <ShieldCheck className="h-3.5 w-3.5" aria-hidden="true" />
              <span>Export Signed Bundle</span>
            </button>
            <button
              type="button"
              onClick={() => void downloadThreadExport(activeThread.thread_id, "json")}
              className="nowrap-control inline-flex items-center gap-1.5 rounded-md border border-[#334155] bg-[#111827] px-3 py-1.5 text-xs font-medium text-[#f8fafc] hover:border-[#06b6d4]"
            >
              <Download className="h-3.5 w-3.5" aria-hidden="true" />
              <span>Export JSON</span>
            </button>
            <button
              type="button"
              onClick={() => void downloadThreadExport(activeThread.thread_id, "csv")}
              className="nowrap-control inline-flex items-center gap-1.5 rounded-md border border-[#334155] bg-[#111827] px-3 py-1.5 text-xs font-medium text-[#f8fafc] hover:border-[#06b6d4]"
            >
              <Download className="h-3.5 w-3.5" aria-hidden="true" />
              <span>Export CSV</span>
            </button>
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

      {loading ? (
        <div className="surface-panel flex items-center justify-center gap-2 rounded-lg p-10 text-sm text-[#94a3b8]">
          <Loader2 className="h-4 w-4 animate-spin" aria-hidden="true" />
          <span>Loading persisted threads...</span>
        </div>
      ) : threads.length === 0 ? (
        <div className="surface-panel rounded-lg p-8 text-center text-sm text-[#94a3b8]">
          No threads recorded in this workspace yet. Run a workflow from DAG Studio first.
        </div>
      ) : (
        <div className="grid min-w-0 gap-5 lg:grid-cols-12">
          {/* Thread selector */}
          <aside className="surface-panel min-w-0 space-y-2 rounded-lg p-4 lg:col-span-4">
            <h2 className="font-display text-sm font-semibold text-[#f8fafc]">
              Threads ({threads.length})
            </h2>
            <div className="max-h-[560px] space-y-1.5 overflow-y-auto pr-1">
              {threads.map((t) => (
                <div
                  key={t.thread_id}
                  className={`flex items-start justify-between gap-2 rounded-md border p-2.5 transition-colors ${
                    selectedThreadId === t.thread_id
                      ? "border-[#06b6d4]/60 bg-[#06b6d4]/10"
                      : "border-[#1e293b] bg-[#0b1120] hover:border-[#334155]"
                  }`}
                >
                  <button
                    type="button"
                    onClick={() => setSelectedThreadId(t.thread_id)}
                    className="min-w-0 flex-1 text-left"
                  >
                    <p className="truncate text-xs font-semibold text-[#f8fafc]">{t.title}</p>
                    <p className="mt-0.5 font-mono-tech text-[11px] text-[#94a3b8]">
                      {shortId(t.thread_id, 7)} | {formatRelativeTime(t.updated_at)}
                    </p>
                    <div className="mt-1.5 flex flex-wrap items-center gap-1.5">
                      <span className="nowrap-control rounded border border-[#273549] bg-[#111827] px-1.5 py-0.5 text-[10px] font-medium text-[#cbd5e1]">
                        {humanizeLabel(t.outcome ?? t.status)}
                      </span>
                      {t.status === "interrupted" && t.assigned_team && (
                        <span className="nowrap-control rounded border border-[#06b6d4]/35 bg-[#0b1120] px-1.5 py-0.5 text-[10px] text-[#a5f3fc]">
                          {humanizeLabel(t.assigned_team)}
                        </span>
                      )}
                      {t.status === "interrupted" &&
                        t.sla_status?.sla_state &&
                        ["on_time", "at_risk", "breached"].includes(t.sla_status.sla_state) && (
                          <span
                            className={`nowrap-control rounded border px-1.5 py-0.5 text-[10px] font-medium ${slaPillClass(
                              t.sla_status.sla_state
                            )}`}
                          >
                            SLA {humanizeLabel(t.sla_status.sla_state)}
                          </span>
                        )}
                      {t.parent_thread_id && (
                        <span className="nowrap-control inline-flex items-center gap-1 rounded border border-[#06b6d4]/40 bg-[#06b6d4]/10 px-1.5 py-0.5 text-[10px] text-[#67e8f9]">
                          <GitFork className="h-2.5 w-2.5" aria-hidden="true" />
                          Forked
                        </span>
                      )}
                    </div>
                  </button>
                  <button
                    type="button"
                    aria-label={`Delete thread ${t.title}`}
                    onClick={() => void handleDelete(t.thread_id)}
                    className="rounded p-1 text-[#64748b] transition-colors hover:bg-[#2b121b] hover:text-[#fda4af]"
                  >
                    <Trash2 className="h-3.5 w-3.5" aria-hidden="true" />
                  </button>
                </div>
              ))}
            </div>
          </aside>

          {/* Checkpoint detail + Fork form */}
          <div className="min-w-0 space-y-4 lg:col-span-8">
            {activeThread && (
              <section className="surface-panel min-w-0 rounded-lg p-4">
                <div className="mb-3 flex min-w-0 flex-wrap items-center justify-between gap-2">
                  <div className="min-w-0">
                    <h2 className="break-words font-display text-base font-semibold text-[#f8fafc]">
                      {activeThread.title}
                    </h2>
                    <p className="break-all font-mono-tech text-xs text-[#94a3b8] sm:break-normal">
                      {activeThread.thread_id}
                      {activeThread.parent_thread_id
                        ? ` | forked from ${shortId(activeThread.parent_thread_id, 7)} @ ${humanizeLabel(
                            activeThread.fork_from_node
                          )}`
                        : ""}
                    </p>
                  </div>
                  <div className="flex flex-wrap items-center gap-1.5">
                    {latestCpState.schema_version !== undefined && (
                      <span className="nowrap-control rounded border border-[#273549] bg-[#0b1120] px-2 py-0.5 font-mono-tech text-xs text-[#94a3b8]">
                        schema v{String(latestCpState.schema_version)}
                      </span>
                    )}
                    {Boolean(latestCpState.graph_version) && (
                      <span className="nowrap-control rounded border border-[#273549] bg-[#0b1120] px-2 py-0.5 font-mono-tech text-xs text-[#94a3b8]">
                        {String(latestCpState.graph_version)}
                      </span>
                    )}
                    <span className="nowrap-control rounded border border-[#334155] bg-[#0b1120] px-2 py-0.5 text-xs text-[#cbd5e1]">
                      {checkpoints.length} checkpoints
                    </span>
                  </div>
                </div>
                {Boolean(
                  latestCpState.assigned_team ||
                    latestCpState.hitl_authority_role ||
                    latestCpState.hitl_reviewer
                ) && (
                  <div className="mb-3 flex flex-wrap items-center gap-1.5 text-[11px]">
                    {Boolean(latestCpState.assigned_team) && (
                      <span className="nowrap-control rounded border border-[#06b6d4]/35 bg-[#0b1120] px-2 py-0.5 text-[#a5f3fc]">
                        Team: {humanizeLabel(String(latestCpState.assigned_team))}
                      </span>
                    )}
                    {Boolean(latestCpState.required_authority_role) && (
                      <span className="nowrap-control rounded border border-[#f59e0b]/35 bg-[#0b1120] px-2 py-0.5 text-[#fde68a]">
                        Required: {humanizeLabel(String(latestCpState.required_authority_role))}
                      </span>
                    )}
                    {Boolean(latestCpState.hitl_reviewer) && (
                      <span className="nowrap-control rounded border border-[#273549] bg-[#0b1120] px-2 py-0.5 text-[#cbd5e1]">
                        Reviewer: {String(latestCpState.hitl_reviewer)}
                      </span>
                    )}
                    {Boolean(latestCpState.hitl_authority_role) && (
                      <span className="nowrap-control rounded border border-[#10b981]/35 bg-[#0b1120] px-2 py-0.5 text-[#a7f3d0]">
                        Role: {humanizeLabel(String(latestCpState.hitl_authority_role))}
                      </span>
                    )}
                    {Boolean(latestCpState.hitl_actor_type) && (
                      <span className="nowrap-control rounded border border-[#273549] bg-[#0b1120] px-2 py-0.5 text-[#cbd5e1]">
                        {humanizeLabel(String(latestCpState.hitl_actor_type))}
                      </span>
                    )}
                    {Boolean(latestCpState.hitl_source_system) && (
                      <span className="nowrap-control rounded border border-[#273549] bg-[#0b1120] px-2 py-0.5 text-[#cbd5e1]">
                        {humanizeLabel(String(latestCpState.hitl_source_system))}
                      </span>
                    )}
                    {Boolean(latestCpState.hitl_auth_method) && (
                      <span className="nowrap-control rounded border border-[#273549] bg-[#0b1120] px-2 py-0.5 font-mono-tech text-[#cbd5e1]">
                        {humanizeLabel(String(latestCpState.hitl_auth_method))}
                      </span>
                    )}
                    {typeof latestCpState.hitl_role_cap_cents === "number" && (
                      <span className="nowrap-control rounded border border-[#10b981]/35 bg-[#0b1120] px-2 py-0.5 font-mono-tech text-[#a7f3d0]">
                        {formatCents(latestCpState.hitl_role_cap_cents)} cap
                      </span>
                    )}
                    {Boolean(latestCpState.authority_policy_version) && (
                      <span className="nowrap-control rounded border border-[#273549] bg-[#0b1120] px-2 py-0.5 font-mono-tech text-[#94a3b8]">
                        {String(latestCpState.authority_policy_version)}
                      </span>
                    )}
                    {Boolean(latestCpState.hitl_delegated_by) && (
                      <span className="nowrap-control rounded border border-[#273549] bg-[#0b1120] px-2 py-0.5 text-[#cbd5e1]">
                        Delegated by: {String(latestCpState.hitl_delegated_by)}
                      </span>
                    )}
                    {Boolean(latestCpState.hitl_approval_payload_hash) && (
                      <span
                        title={String(latestCpState.hitl_approval_payload_hash)}
                        className="nowrap-control rounded border border-[#10b981]/35 bg-[#0b1120] px-2 py-0.5 font-mono-tech text-[#a7f3d0]"
                      >
                        Receipt: {shortId(String(latestCpState.hitl_approval_payload_hash), 8)}
                      </span>
                    )}
                  </div>
                )}

                {/* Step rail */}
                <div className="flex w-full min-w-0 gap-1.5 overflow-x-auto pb-2">
                  {checkpoints
                    .filter((cp) => cp.node_name !== "initial_state" && cp.node_name !== "loop")
                    .map((cp) => {
                    const active = cp.checkpoint_id === selectedCpId;
                    return (
                      <button
                        key={cp.checkpoint_id}
                        type="button"
                        onClick={() => {
                          setSelectedCpId(cp.checkpoint_id);
                          const amt = Number(cp.state.requested_amount_cents ?? 0);
                          setForkOrderId(String(cp.state.order_id ?? ""));
                          setForkDollars(amt > 0 ? (amt / 100).toFixed(2) : "");
                        }}
                        className={`nowrap-control rounded-md border px-2.5 py-1.5 text-left text-xs transition-colors ${
                          active
                            ? "border-[#06b6d4] bg-[#06b6d4]/15 text-[#f8fafc]"
                            : cp.pending_interrupt
                              ? "border-[#f59e0b]/50 bg-[#271d0b]/70 text-[#fde68a]"
                              : "border-[#273549] bg-[#0b1120] text-[#cbd5e1] hover:border-[#475569]"
                        }`}
                      >
                        <span className="font-mono-tech text-[10px] text-[#94a3b8]">
                          S{cp.step_index}
                        </span>{" "}
                        {humanizeLabel(cp.node_name)}
                      </button>
                    );
                  })}
                </div>
                {parentSummary && (
                  <div className="mt-3 min-w-0 rounded-md border border-[#06b6d4]/35 bg-[#0b1120] p-3 text-xs">
                    <p className="mb-2 font-display font-semibold text-[#67e8f9]">
                      Parent vs Fork Comparison
                    </p>
                    <div className="grid gap-2 sm:grid-cols-2">
                      <div className="rounded border border-[#1e293b] bg-[#111827] p-2">
                        <p className="text-[11px] text-[#94a3b8]">Parent ({shortId(parentSummary.thread_id, 7)})</p>
                        <p className="mt-0.5 font-medium text-[#f8fafc]">
                          {humanizeLabel(parentSummary.outcome ?? parentSummary.status)}
                        </p>
                        <p className="mt-0.5 font-mono-tech text-[11px] text-[#cbd5e1]">
                          Order {parentSummary.order_id ?? "N/A"} | Req{" "}
                          {formatCents(parentSummary.requested_amount_cents)} | App{" "}
                          {formatCents(parentSummary.approved_amount_cents)} | Risk{" "}
                          {parentSummary.risk_score.toFixed(2)}
                        </p>
                      </div>
                      <div className="rounded border border-[#06b6d4]/30 bg-[#111827] p-2">
                        <p className="text-[11px] text-[#67e8f9]">
                          Fork ({shortId(activeThread.thread_id, 7)})
                        </p>
                        <p className="mt-0.5 font-medium text-[#f8fafc]">
                          {humanizeLabel(activeThread.outcome ?? activeThread.status)}
                        </p>
                        <p className="mt-0.5 font-mono-tech text-[11px] text-[#cbd5e1]">
                          Order {activeThread.order_id ?? "N/A"} | Req{" "}
                          {formatCents(
                            Number(checkpoints[checkpoints.length - 1]?.state.requested_amount_cents ?? 0)
                          )}{" "}
                          | App{" "}
                          {formatCents(
                            Number(checkpoints[checkpoints.length - 1]?.state.approved_amount_cents ?? 0)
                          )}{" "}
                          | Risk{" "}
                          {Number(checkpoints[checkpoints.length - 1]?.state.risk_score ?? 0).toFixed(2)}
                        </p>
                      </div>
                    </div>
                  </div>
                )}
              </section>
            )}

            {selectedCp && (
              <>
                <section className="surface-panel min-w-0 rounded-lg p-4">
                  <div className="mb-2.5 flex min-w-0 flex-wrap items-center justify-between gap-2">
                    <h3 className="font-display text-sm font-semibold text-[#f8fafc]">
                      State Delta at Step {selectedCp.step_index} ({humanizeLabel(selectedCp.node_name)})
                    </h3>
                    <span className="nowrap-control font-mono-tech text-[11px] text-[#94a3b8]">
                      {shortId(selectedCp.checkpoint_id, 10)}
                    </span>
                  </div>
                  {selectedCp.deltas.length === 0 ? (
                    <p className="text-xs text-[#94a3b8]">No state mutations recorded at this step.</p>
                  ) : (
                    <div className="w-full min-w-0 overflow-x-auto">
                      <table className="w-full text-left text-xs">
                        <thead>
                          <tr className="border-b border-[#273549] text-[#94a3b8]">
                            <th className="py-1.5 pr-3 font-medium">Field</th>
                            <th className="py-1.5 pr-3 font-medium">Change</th>
                            <th className="py-1.5 font-medium">New value</th>
                          </tr>
                        </thead>
                        <tbody className="divide-y divide-[#1e293b]">
                          {selectedCp.deltas.map((d) => (
                            <tr key={d.field}>
                              <td className="py-1.5 pr-3 font-mono-tech text-[#f8fafc]">
                                {d.field}
                              </td>
                              <td className="py-1.5 pr-3">
                                <span
                                  className={`nowrap-control rounded px-1.5 py-0.5 text-[10px] font-medium ${
                                    d.kind === "added"
                                      ? "bg-[#10b981]/15 text-[#6ee7b7]"
                                      : d.kind === "removed"
                                        ? "bg-[#f43f5e]/15 text-[#fda4af]"
                                        : "bg-[#06b6d4]/15 text-[#67e8f9]"
                                  }`}
                                >
                                  {d.kind}
                                </span>
                              </td>
                              <td className="max-w-[160px] truncate py-1.5 font-mono-tech text-[#cbd5e1] sm:max-w-xs">
                                {d.field.endsWith("_cents") && typeof d.after === "number"
                                  ? formatCents(d.after)
                                  : JSON.stringify(d.after)}
                              </td>
                            </tr>
                          ))}
                        </tbody>
                      </table>
                    </div>
                  )}
                </section>

                {/* Time-Travel Fork Form */}
                <form onSubmit={handleFork} className="surface-panel min-w-0 rounded-lg p-4">
                  <div className="mb-3 flex items-center gap-2">
                    <GitBranch className="h-4 w-4 text-[#06b6d4]" aria-hidden="true" />
                    <h3 className="font-display text-sm font-semibold text-[#f8fafc]">
                      Fork Thread from Checkpoint S{selectedCp.step_index}
                    </h3>
                  </div>
                  <p className="mb-3 text-xs text-[#94a3b8]">
                    Patches only whitelisted fields and spawns a new immutable branch linked to{" "}
                    <span className="font-mono-tech text-[#cbd5e1]">
                      {shortId(selectedCp.checkpoint_id, 8)}
                    </span>
                    . For example, lower the amount to <span className="font-mono-tech">$40.00</span>{" "}
                    to test auto-approval.
                  </p>

                  <div className="grid gap-3 sm:grid-cols-2">
                    <label className="block text-xs text-[#cbd5e1]">
                      <span className="mb-1 block font-medium">Branch title</span>
                      <input
                        type="text"
                        maxLength={120}
                        value={forkTitle}
                        onChange={(e) => setForkTitle(e.target.value)}
                        placeholder={`Fork: ${activeThread?.title.slice(0, 28) ?? ""}`}
                        className="w-full rounded-md border border-[#334155] bg-[#0b1120] px-2.5 py-1.5 text-sm text-[#f8fafc] placeholder-[#64748b] focus:border-[#06b6d4] focus:outline-none"
                      />
                    </label>
                    <label className="block text-xs text-[#cbd5e1]">
                      <span className="mb-1 block font-medium">Override amount (USD)</span>
                      <input
                        type="number"
                        step="0.01"
                        min="0"
                        value={forkDollars}
                        onChange={(e) => setForkDollars(e.target.value)}
                        className="w-full rounded-md border border-[#334155] bg-[#0b1120] px-2.5 py-1.5 font-mono-tech text-sm text-[#f8fafc] focus:border-[#06b6d4] focus:outline-none"
                      />
                    </label>
                    <label className="block text-xs text-[#cbd5e1]">
                      <span className="mb-1 block font-medium">Override order ID</span>
                      <input
                        type="text"
                        maxLength={24}
                        value={forkOrderId}
                        onChange={(e) => setForkOrderId(e.target.value)}
                        className="w-full rounded-md border border-[#334155] bg-[#0b1120] px-2.5 py-1.5 font-mono-tech text-sm text-[#f8fafc] focus:border-[#06b6d4] focus:outline-none"
                      />
                    </label>
                    <label className="block text-xs text-[#cbd5e1]">
                      <span className="mb-1 block font-medium">Customer tier override</span>
                      <select
                        value={forkTier}
                        onChange={(e) => setForkTier(e.target.value as "" | CustomerTier)}
                        className="w-full rounded-md border border-[#334155] bg-[#0b1120] px-2.5 py-1.5 text-sm text-[#f8fafc] focus:border-[#06b6d4] focus:outline-none"
                      >
                        <option value="">Keep original</option>
                        <option value="standard">Standard</option>
                        <option value="plus">Plus</option>
                        <option value="vip">VIP</option>
                        <option value="enterprise">Enterprise</option>
                      </select>
                    </label>
                  </div>

                  <label className="mt-3 block text-xs text-[#cbd5e1]">
                    <span className="mb-1 block font-medium">Override message (optional, re-triages branch)</span>
                    <input
                      type="text"
                      maxLength={1200}
                      value={forkMessage}
                      onChange={(e) => setForkMessage(e.target.value)}
                      placeholder="Leave empty to keep the original ticket message."
                      className="w-full rounded-md border border-[#334155] bg-[#0b1120] px-2.5 py-1.5 text-sm text-[#f8fafc] placeholder-[#64748b] focus:border-[#06b6d4] focus:outline-none"
                    />
                  </label>

                  <label className="mt-3 block text-xs text-[#cbd5e1]">
                    <span className="mb-1 block font-medium">Policy override note (optional)</span>
                    <input
                      type="text"
                      maxLength={400}
                      value={forkNote}
                      onChange={(e) => setForkNote(e.target.value)}
                      placeholder="Document why this simulation branch modifies inputs."
                      className="w-full rounded-md border border-[#334155] bg-[#0b1120] px-2.5 py-1.5 text-sm text-[#f8fafc] placeholder-[#64748b] focus:border-[#06b6d4] focus:outline-none"
                    />
                  </label>

                  <div className="mt-3 flex justify-end">
                    <button
                      type="submit"
                      disabled={forking}
                      className="nowrap-control inline-flex items-center gap-1.5 rounded-md bg-[#06b6d4] px-4 py-1.5 text-sm font-semibold text-[#042f2e] transition-colors hover:bg-[#22d3ee] disabled:opacity-60"
                    >
                      {forking ? (
                        <Loader2 className="h-4 w-4 animate-spin" aria-hidden="true" />
                      ) : (
                        <GitFork className="h-4 w-4" aria-hidden="true" />
                      )}
                      <span>Fork Thread from Here</span>
                    </button>
                  </div>
                </form>

                <section className="surface-panel min-w-0 rounded-lg p-4">
                  <h3 className="mb-2 font-display text-sm font-semibold text-[#f8fafc]">
                    Raw Serialized State JSON
                  </h3>
                  <pre className="max-h-72 w-full max-w-full min-w-0 overflow-auto rounded-md border border-[#1e293b] bg-[#0b1120] p-3 font-mono-tech text-xs text-[#cbd5e1]">
                    {JSON.stringify(selectedCp.state, null, 2)}
                  </pre>
                </section>
              </>
            )}
          </div>
        </div>
      )}
    </div>
  );
}

export default function CheckpointsPage() {
  return (
    <Suspense
      fallback={
        <div className="surface-panel flex items-center justify-center gap-2 rounded-lg p-10 text-sm text-[#94a3b8]">
          <Loader2 className="h-4 w-4 animate-spin" aria-hidden="true" />
          <span>Loading checkpoints...</span>
        </div>
      }
    >
      <CheckpointsContent />
    </Suspense>
  );
}
