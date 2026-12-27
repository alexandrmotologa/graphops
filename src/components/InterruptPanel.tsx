"use client";

import { useEffect, useState } from "react";
import {
  AlertTriangle,
  CheckCircle2,
  Clock,
  Copy,
  Edit3,
  KeyRound,
  Loader2,
  Shield,
  Users,
  XCircle,
} from "lucide-react";
import { createScopedResumeToken } from "@/lib/api";
import { formatCents, formatRelativeTime, formatSlaRemaining, humanizeLabel } from "@/lib/format";
import type {
  ActorType,
  AuthorityRole,
  HitlDecision,
  InterruptPayload,
  ScopedTokenResponse,
} from "@/lib/types";

const ROLE_RANK: Record<AuthorityRole, number> = {
  external_agent: 1,
  support_l2: 2,
  ops_lead: 3,
  finance_controller: 4,
};

interface InterruptPanelProps {
  interrupt: InterruptPayload;
  checkpointId: string | null;
  submitting: boolean;
  onSubmitDecision: (payload: {
    decision: HitlDecision;
    reviewer_name: string;
    reviewer_note: string;
    modified_amount_cents?: number;
    actor_type: ActorType;
    actor_id: string;
    authority_role: AuthorityRole;
    source_system: string;
  }) => Promise<void>;
}

export function InterruptPanel({
  interrupt,
  checkpointId,
  submitting,
  onSubmitDecision,
}: InterruptPanelProps) {
  const defaultDollars = ((interrupt.requested_amount_cents ?? 0) / 100).toFixed(2);
  const isStage2 = interrupt.approval_stage === "awaiting_second";
  const initialRole: AuthorityRole = isStage2
    ? "finance_controller"
    : (interrupt.required_authority_role ?? "ops_lead");
  const defaultStageName = isStage2 ? "Marcus Holloway" : "Elena Vance";
  const [reviewerName, setReviewerName] = useState(defaultStageName);
  const [authorityRole, setAuthorityRole] = useState<AuthorityRole>(initialRole);
  const [sourceSystem, setSourceSystem] = useState<string>("studio_ui");
  const [reviewerNote, setReviewerNote] = useState("");
  const [modifiedDollars, setModifiedDollars] = useState(defaultDollars);
  const [mode, setMode] = useState<HitlDecision>("approved");
  const [error, setError] = useState<string | null>(null);
  const [tokenOpen, setTokenOpen] = useState(false);
  const [issuingToken, setIssuingToken] = useState(false);
  const [scopedToken, setScopedToken] = useState<ScopedTokenResponse | null>(null);
  const [tokenError, setTokenError] = useState<string | null>(null);
  const [copiedToken, setCopiedToken] = useState(false);

  useEffect(() => {
    const stage2 = interrupt.approval_stage === "awaiting_second";
    setAuthorityRole(
      stage2 ? "finance_controller" : (interrupt.required_authority_role ?? "ops_lead")
    );
    if (stage2) {
      setReviewerName((prev) => {
        const firstId = String(interrupt.first_approver_actor_id ?? "").toLowerCase();
        if (!prev || firstId.includes(prev.trim().toLowerCase().replace(/\s+/g, "_"))) {
          return "Marcus Holloway";
        }
        return prev;
      });
    }
    setModifiedDollars(((interrupt.requested_amount_cents ?? 0) / 100).toFixed(2));
    setError(null);
    setScopedToken(null);
    setTokenError(null);
    setCopiedToken(false);
  }, [
    checkpointId,
    interrupt.approval_stage,
    interrupt.first_approver_actor_id,
    interrupt.required_authority_role,
    interrupt.requested_amount_cents,
  ]);

  async function handleIssueScopedToken() {
    if (!interrupt.thread_id) return;
    setIssuingToken(true);
    setTokenError(null);
    setCopiedToken(false);
    try {
      const issued = await createScopedResumeToken(interrupt.thread_id, {
        authority_role: authorityRole,
        source_system: sourceSystem,
        ttl_seconds: 900,
      });
      setScopedToken(issued);
    } catch (err) {
      setTokenError(err instanceof Error ? err.message : "Could not issue scoped token.");
    } finally {
      setIssuingToken(false);
    }
  }

  async function handleCopyToken() {
    if (!scopedToken) return;
    try {
      await navigator.clipboard.writeText(scopedToken.token);
      setCopiedToken(true);
      setTimeout(() => setCopiedToken(false), 1800);
    } catch {
      setTokenError("Clipboard write blocked by browser permissions.");
    }
  }

  const reasons = interrupt.reasons ?? [];
  const cited = interrupt.cited_policies ?? [];
  const orderTotalCents = interrupt.order_snapshot?.total_cents;
  const isOverpayment =
    typeof orderTotalCents === "number" &&
    typeof interrupt.requested_amount_cents === "number" &&
    interrupt.requested_amount_cents > orderTotalCents;

  const requiredRole: AuthorityRole = isStage2
    ? "finance_controller"
    : (interrupt.required_authority_role ?? "support_l2");
  const willDenyRole = ROLE_RANK[authorityRole] < ROLE_RANK[requiredRole];
  const candidateActorId = `${authorityRole}:${reviewerName.trim().toLowerCase().replace(/\s+/g, "_")}`;
  const isDuplicateFourEyes =
    isStage2 &&
    Boolean(interrupt.first_approver_actor_id) &&
    candidateActorId.toLowerCase() === String(interrupt.first_approver_actor_id).toLowerCase();
  const stage1CapCents =
    typeof interrupt.first_approved_amount_cents === "number"
      ? interrupt.first_approved_amount_cents
      : null;
  const parsedModCents = Math.round(Number(modifiedDollars || "0") * 100);
  const exceedsStage1Cap =
    isStage2 &&
    stage1CapCents !== null &&
    Number.isFinite(parsedModCents) &&
    parsedModCents > stage1CapCents;

  const slaRemainingSeconds = interrupt.sla_due_at
    ? Math.floor((new Date(interrupt.sla_due_at).getTime() - Date.now()) / 1000)
    : null;
  const slaLabel =
    slaRemainingSeconds !== null && Number.isFinite(slaRemainingSeconds)
      ? formatSlaRemaining(slaRemainingSeconds)
      : "";

  async function handleAction(decision: HitlDecision) {
    setError(null);
    if (reviewerName.trim().length < 2) {
      setError("Enter a reviewer name (at least 2 characters) before resuming.");
      return;
    }
    let modifiedCents: number | undefined;
    if (decision === "modified") {
      const parsed = Number(modifiedDollars);
      if (!Number.isFinite(parsed) || parsed < 0) {
        setError("Enter a valid non-negative payout amount in USD.");
        return;
      }
      modifiedCents = Math.round(parsed * 100);
    }
    const actorType: ActorType =
      authorityRole === "external_agent" || sourceSystem === "peer_agent"
        ? "external_agent"
        : sourceSystem === "slack_bridge" || sourceSystem === "n8n_workflow"
          ? "webhook_callback"
          : "human_user";
    try {
      await onSubmitDecision({
        decision,
        reviewer_name: reviewerName.trim(),
        reviewer_note: reviewerNote.trim(),
        modified_amount_cents: modifiedCents,
        actor_type: actorType,
        actor_id: `${authorityRole}:${reviewerName.trim().toLowerCase().replace(/\s+/g, "_")}`,
        authority_role: authorityRole,
        source_system: sourceSystem,
      });
    } catch (err) {
      setError(err instanceof Error ? err.message : "Failed to resume thread.");
    }
  }

  return (
    <section
      aria-label="Human-in-the-loop approval gate"
      className="min-w-0 rounded-lg border border-[#f59e0b]/60 bg-[#271d0b]/55 p-4"
    >
      <div className="mb-3 flex flex-wrap items-start justify-between gap-2">
        <div className="flex items-start gap-2.5">
          <AlertTriangle className="mt-0.5 h-5 w-5 shrink-0 text-[#f59e0b]" aria-hidden="true" />
          <div>
            <h3 className="font-display text-base font-semibold text-[#f8fafc]">
              {isStage2
                ? "Second Sign-Off (4-Eyes Quorum Required)"
                : interrupt.dual_control_required
                  ? "First Sign-Off at interrupt() Gate 1"
                  : "Execution Paused at interrupt() Gate"}
            </h3>
            <p className="text-xs text-[#fde68a]">
              {isStage2
                ? "Stage 1 cleared. A distinct Finance Controller must approve checkpoint "
                : "Thread halted in persisted checkpoint "}
              <span className="font-mono-tech">
                {checkpointId ? checkpointId.slice(-10) : "head"}
              </span>{" "}
              awaiting operator sign-off.
            </p>
          </div>
        </div>
        <span className="nowrap-control rounded border border-[#f59e0b]/50 bg-[#f59e0b]/15 px-2 py-0.5 font-mono-tech text-xs font-semibold text-[#fcd34d]">
          {formatCents(interrupt.requested_amount_cents)}
        </span>
      </div>

      {(interrupt.assigned_team || interrupt.required_authority_role || interrupt.sla_due_at) && (
        <div className="mb-3 flex flex-wrap items-center gap-1.5 text-[11px]">
          {interrupt.assigned_team && (
            <span className="nowrap-control inline-flex items-center gap-1 rounded border border-[#06b6d4]/45 bg-[#0b1120]/85 px-2 py-0.5 font-medium text-[#a5f3fc]">
              <Users className="h-3 w-3 shrink-0" aria-hidden="true" />
              Assigned: {humanizeLabel(interrupt.assigned_team)}
            </span>
          )}
          {interrupt.required_authority_role && (
            <span className="nowrap-control inline-flex items-center gap-1 rounded border border-[#f59e0b]/45 bg-[#0b1120]/85 px-2 py-0.5 font-medium text-[#fde68a]">
              <Shield className="h-3 w-3 shrink-0" aria-hidden="true" />
              Requires: {humanizeLabel(interrupt.required_authority_role)}
            </span>
          )}
          {interrupt.dual_control_required && (
            <span className="nowrap-control inline-flex items-center gap-1 rounded border border-[#f59e0b]/55 bg-[#f59e0b]/20 px-2 py-0.5 font-medium text-[#fef3c7]">
              4-Eyes {isStage2 ? "Stage 2/2" : "Stage 1/2"}
            </span>
          )}
          {interrupt.sla_due_at && (
            <span
              title={formatRelativeTime(interrupt.sla_due_at)}
              className={`nowrap-control inline-flex items-center gap-1 rounded border px-2 py-0.5 font-mono-tech font-medium ${
                slaRemainingSeconds !== null && slaRemainingSeconds <= 0
                  ? "border-[#f43f5e]/50 bg-[#2b121b]/80 text-[#fecdd3]"
                  : "border-[#10b981]/40 bg-[#0b1120]/85 text-[#a7f3d0]"
              }`}
            >
              <Clock className="h-3 w-3 shrink-0" aria-hidden="true" />
              SLA {slaLabel || formatRelativeTime(interrupt.sla_due_at)}
            </span>
          )}
        </div>
      )}

      {isStage2 && interrupt.first_approver_actor_id && (
        <div className="mb-3 rounded-md border border-[#06b6d4]/40 bg-[#0b1120]/85 px-2.5 py-2 text-xs text-[#a5f3fc]">
          Stage-1 signed by{" "}
          <span className="font-mono-tech font-semibold text-[#f8fafc]">
            {interrupt.first_approver_actor_id}
          </span>
          {interrupt.first_approver_role ? ` (${humanizeLabel(interrupt.first_approver_role)})` : ""}
          {stage1CapCents !== null ? ` capped at ${formatCents(stage1CapCents)}.` : "."}
        </div>
      )}

      {isDuplicateFourEyes && (
        <p
          role="status"
          className="mb-3 rounded-md border border-[#f43f5e]/50 bg-[#2b121b]/80 px-2.5 py-2 text-xs text-[#fecdd3]"
        >
          4-Eyes guard: actor ID <span className="font-mono-tech">{candidateActorId}</span> matches
          the stage-1 approver. Submitting will test the backend HTTP 403 block.
        </p>
      )}

      {exceedsStage1Cap && (
        <p
          role="status"
          className="mb-3 rounded-md border border-[#f43f5e]/50 bg-[#2b121b]/80 px-2.5 py-2 text-xs text-[#fecdd3]"
        >
          Stage-2 cap guard: modified amount exceeds the stage-1 approved cap of{" "}
          {formatCents(stage1CapCents)}. Submitting will return HTTP 400.
        </p>
      )}

      {isOverpayment && (
        <p
          role="alert"
          className="mb-3 rounded-md border border-[#f43f5e]/50 bg-[#2b121b]/80 px-2.5 py-2 text-xs text-[#fecdd3]"
        >
          Overpayment guard: requested {formatCents(interrupt.requested_amount_cents)} exceeds the
          order total of {formatCents(orderTotalCents)}. Consider modifying the payout amount or
          rejecting the claim.
        </p>
      )}

      {reasons.length > 0 && (
        <ul className="mb-3 space-y-1 rounded-md border border-[#f59e0b]/25 bg-[#0b1120]/70 p-2.5 text-xs text-[#fde68a]">
          {reasons.map((r, i) => (
            <li key={i} className="leading-relaxed">
              - {r}
            </li>
          ))}
        </ul>
      )}

      {cited.length > 0 && (
        <div className="mb-3 flex flex-wrap items-center gap-1.5 text-[11px]">
          <span className="text-[#94a3b8]">Cited clauses:</span>
          {cited.map((code) => (
            <span
              key={code}
              className="nowrap-control rounded border border-[#273549] bg-[#111827] px-1.5 py-0.5 font-mono-tech text-[#cbd5e1]"
            >
              {code}
            </span>
          ))}
          <span className="nowrap-control ml-auto font-mono-tech text-[#fcd34d]">
            Risk {(interrupt.risk_score ?? 0).toFixed(2)}
          </span>
        </div>
      )}

      <div className="grid min-w-0 gap-3 sm:grid-cols-2">
        <label className="block min-w-0 text-xs text-[#fef3c7]">
          <span className="mb-1 block font-medium">Reviewer name</span>
          <input
            type="text"
            value={reviewerName}
            onChange={(e) => setReviewerName(e.target.value)}
            maxLength={80}
            className="w-full rounded-md border border-[#334155] bg-[#0b1120] px-2.5 py-1.5 text-sm text-[#f8fafc] focus:border-[#06b6d4] focus:outline-none"
          />
        </label>

        <label className="block text-xs text-[#fef3c7]">
          <span className="mb-1 block font-medium">Modified payout (USD)</span>
          <input
            type="number"
            min="0"
            step="0.01"
            value={modifiedDollars}
            onChange={(e) => {
              setModifiedDollars(e.target.value);
              setMode("modified");
            }}
            className="w-full rounded-md border border-[#334155] bg-[#0b1120] px-2.5 py-1.5 font-mono-tech text-sm text-[#f8fafc] focus:border-[#06b6d4] focus:outline-none"
          />
        </label>

        <label className="block min-w-0 text-xs text-[#fef3c7]">
          <span className="mb-1 block font-medium">Acting role / principal</span>
          <select
            value={authorityRole}
            onChange={(e) => {
              setAuthorityRole(e.target.value as AuthorityRole);
              setError(null);
            }}
            className="w-full min-w-0 rounded-md border border-[#334155] bg-[#0b1120] px-2.5 py-1.5 text-sm text-[#f8fafc] focus:border-[#06b6d4] focus:outline-none"
          >
            <option value="ops_lead">Ops Lead (up to $500 / VIP)</option>
            <option value="finance_controller">Finance Controller (All tiers / Enterprise)</option>
            <option value="support_l2">Support L2 (Standard/Plus &lt;= $100)</option>
            <option value="external_agent">External Agent Sim (&lt;= $50, low risk)</option>
          </select>
        </label>

        <label className="block text-xs text-[#fef3c7]">
          <span className="mb-1 block font-medium">Source channel</span>
          <select
            value={sourceSystem}
            onChange={(e) => setSourceSystem(e.target.value)}
            className="w-full rounded-md border border-[#334155] bg-[#0b1120] px-2.5 py-1.5 text-sm text-[#f8fafc] focus:border-[#06b6d4] focus:outline-none"
          >
            <option value="studio_ui">Studio UI</option>
            <option value="slack_bridge">Slack Bridge</option>
            <option value="n8n_workflow">n8n Workflow</option>
            <option value="peer_agent">Peer Agent</option>
          </select>
        </label>
      </div>

      {willDenyRole && (
        <p
          role="status"
          className="mt-2.5 rounded-md border border-[#f43f5e]/45 bg-[#2b121b]/75 px-2.5 py-2 text-xs text-[#fecdd3]"
        >
          Authority preview: {humanizeLabel(authorityRole)} is below the required{" "}
          {humanizeLabel(requiredRole)} rank for this hold. Clicking a decision button will test
          the live backend 403 Forbidden guard without altering the paused checkpoint.
        </p>
      )}

      <label className="mt-3 block text-xs text-[#fef3c7]">
        <span className="mb-1 block font-medium">Audit note (optional)</span>
        <textarea
          rows={2}
          maxLength={500}
          value={reviewerNote}
          onChange={(e) => setReviewerNote(e.target.value)}
          placeholder="Add carrier proof reference, exception rationale, or denial note."
          className="w-full resize-none rounded-md border border-[#334155] bg-[#0b1120] px-2.5 py-1.5 text-sm text-[#f8fafc] placeholder-[#64748b] focus:border-[#06b6d4] focus:outline-none"
        />
      </label>

      {error && (
        <p role="alert" className="mt-2 text-xs text-[#fda4af]">
          {error}
        </p>
      )}

      <div className="mt-3 flex flex-wrap items-center gap-2">
        <button
          type="button"
          disabled={submitting}
          onClick={() => handleAction("approved")}
          className="nowrap-control inline-flex items-center gap-1.5 rounded-md bg-[#10b981] px-3 py-1.5 text-sm font-semibold text-[#052e16] transition-colors hover:bg-[#34d399] disabled:opacity-60"
        >
          {submitting && mode === "approved" ? (
            <Loader2 className="h-4 w-4 animate-spin" aria-hidden="true" />
          ) : (
            <CheckCircle2 className="h-4 w-4" aria-hidden="true" />
          )}
          <span>Approve &amp; Resume</span>
        </button>

        <button
          type="button"
          disabled={submitting}
          onClick={() => {
            setMode("modified");
            void handleAction("modified");
          }}
          className="nowrap-control inline-flex items-center gap-1.5 rounded-md border border-[#f59e0b]/60 bg-[#f59e0b]/20 px-3 py-1.5 text-sm font-semibold text-[#fde68a] transition-colors hover:bg-[#f59e0b]/30 disabled:opacity-60"
        >
          {submitting && mode === "modified" ? (
            <Loader2 className="h-4 w-4 animate-spin" aria-hidden="true" />
          ) : (
            <Edit3 className="h-4 w-4" aria-hidden="true" />
          )}
          <span>Modify Amount</span>
        </button>

        <button
          type="button"
          disabled={submitting}
          onClick={() => {
            setMode("rejected");
            void handleAction("rejected");
          }}
          className="nowrap-control inline-flex items-center gap-1.5 rounded-md border border-[#f43f5e]/60 bg-[#f43f5e]/15 px-3 py-1.5 text-sm font-semibold text-[#fda4af] transition-colors hover:bg-[#f43f5e]/25 disabled:opacity-60"
        >
          {submitting && mode === "rejected" ? (
            <Loader2 className="h-4 w-4 animate-spin" aria-hidden="true" />
          ) : (
            <XCircle className="h-4 w-4" aria-hidden="true" />
          )}
          <span>Reject Claim</span>
        </button>
      </div>

      {interrupt.thread_id && (
        <div className="mt-3 border-t border-[#f59e0b]/25 pt-2.5">
          <div className="flex flex-wrap items-center justify-between gap-2">
            <button
              type="button"
              onClick={() => setTokenOpen((prev) => !prev)}
              className="nowrap-control inline-flex items-center gap-1.5 rounded border border-[#f59e0b]/40 bg-[#0b1120]/80 px-2.5 py-1 text-xs font-medium text-[#fde68a] hover:border-[#f59e0b]"
            >
              <KeyRound className="h-3.5 w-3.5 shrink-0" aria-hidden="true" />
              <span>Scoped Resume Link</span>
            </button>
            {tokenOpen && (
              <button
                type="button"
                disabled={issuingToken}
                onClick={() => void handleIssueScopedToken()}
                className="nowrap-control inline-flex items-center gap-1.5 rounded border border-[#06b6d4]/50 bg-[#06b6d4]/15 px-2.5 py-1 text-xs font-medium text-[#a5f3fc] hover:bg-[#06b6d4]/25 disabled:opacity-60"
              >
                {issuingToken && <Loader2 className="h-3 w-3 animate-spin" aria-hidden="true" />}
                <span>Generate 15m Token</span>
              </button>
            )}
          </div>

          {tokenOpen && (
            <div className="mt-2 min-w-0 space-y-2 rounded-md border border-[#273549] bg-[#0b1120]/90 p-2.5 text-[11px] text-[#cbd5e1]">
              <p>
                Issues a single-use HMAC-SHA256 token bound to this thread, pause checkpoint, and
                selected role ({humanizeLabel(authorityRole)}).
              </p>
              {tokenError && (
                <p role="alert" className="text-[#fecdd3]">
                  {tokenError}
                </p>
              )}
              {scopedToken && (
                <div className="min-w-0 space-y-1.5">
                  <div className="flex flex-wrap items-center justify-between gap-2">
                    <span className="font-mono-tech text-[#a7f3d0]">
                      {scopedToken.jti} | exp {formatRelativeTime(scopedToken.expires_at)}
                    </span>
                    <button
                      type="button"
                      onClick={() => void handleCopyToken()}
                      className="nowrap-control inline-flex items-center gap-1 rounded border border-[#334155] bg-[#111827] px-2 py-0.5 text-[11px] text-[#f8fafc] hover:border-[#06b6d4]"
                    >
                      <Copy className="h-3 w-3 shrink-0" aria-hidden="true" />
                      <span>{copiedToken ? "Copied" : "Copy Token"}</span>
                    </button>
                  </div>
                  <pre className="w-full max-w-full overflow-x-auto rounded border border-[#1e293b] bg-[#111827] p-2 font-mono-tech text-[10px] text-[#94a3b8]">
                    {`POST ${scopedToken.endpoint}\n{"token":"${scopedToken.token}","decision":"approved","reviewer_name":"${reviewerName.trim() || "Ops Lead"}"}`}
                  </pre>
                </div>
              )}
            </div>
          )}
        </div>
      )}
    </section>
  );
}
