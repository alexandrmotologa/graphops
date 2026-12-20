"use client";

import { useState } from "react";
import { AlertTriangle, CheckCircle2, Edit3, Loader2, XCircle } from "lucide-react";
import { formatCents } from "@/lib/format";
import type { HitlDecision, InterruptPayload } from "@/lib/types";

interface InterruptPanelProps {
  interrupt: InterruptPayload;
  checkpointId: string | null;
  submitting: boolean;
  onSubmitDecision: (payload: {
    decision: HitlDecision;
    reviewer_name: string;
    reviewer_note: string;
    modified_amount_cents?: number;
  }) => Promise<void>;
}

export function InterruptPanel({
  interrupt,
  checkpointId,
  submitting,
  onSubmitDecision,
}: InterruptPanelProps) {
  const defaultDollars = ((interrupt.requested_amount_cents ?? 0) / 100).toFixed(2);
  const [reviewerName, setReviewerName] = useState("Elena Vance");
  const [reviewerNote, setReviewerNote] = useState("");
  const [modifiedDollars, setModifiedDollars] = useState(defaultDollars);
  const [mode, setMode] = useState<HitlDecision>("approved");
  const [error, setError] = useState<string | null>(null);

  const reasons = interrupt.reasons ?? [];
  const cited = interrupt.cited_policies ?? [];
  const orderTotalCents = interrupt.order_snapshot?.total_cents;
  const isOverpayment =
    typeof orderTotalCents === "number" &&
    typeof interrupt.requested_amount_cents === "number" &&
    interrupt.requested_amount_cents > orderTotalCents;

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
    try {
      await onSubmitDecision({
        decision,
        reviewer_name: reviewerName.trim(),
        reviewer_note: reviewerNote.trim(),
        modified_amount_cents: modifiedCents,
      });
    } catch (err) {
      setError(err instanceof Error ? err.message : "Failed to resume thread.");
    }
  }

  return (
    <section
      aria-label="Human-in-the-loop approval gate"
      className="rounded-lg border border-[#f59e0b]/60 bg-[#271d0b]/55 p-4"
    >
      <div className="mb-3 flex flex-wrap items-start justify-between gap-2">
        <div className="flex items-start gap-2.5">
          <AlertTriangle className="mt-0.5 h-5 w-5 shrink-0 text-[#f59e0b]" aria-hidden="true" />
          <div>
            <h3 className="font-display text-base font-semibold text-[#f8fafc]">
              Execution Paused at interrupt() Gate
            </h3>
            <p className="text-xs text-[#fde68a]">
              Thread halted in PostgreSQL checkpoint{" "}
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

      <div className="grid gap-3 sm:grid-cols-2">
        <label className="block text-xs text-[#cbd5e1]">
          <span className="mb-1 block font-medium">Reviewer name</span>
          <input
            type="text"
            value={reviewerName}
            onChange={(e) => setReviewerName(e.target.value)}
            maxLength={80}
            className="w-full rounded-md border border-[#334155] bg-[#0b1120] px-2.5 py-1.5 text-sm text-[#f8fafc] focus:border-[#06b6d4] focus:outline-none"
          />
        </label>

        <label className="block text-xs text-[#cbd5e1]">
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
      </div>

      <label className="mt-3 block text-xs text-[#cbd5e1]">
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
    </section>
  );
}
