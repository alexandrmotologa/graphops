"use client";

import { useEffect, useState } from "react";
import {
  Activity,
  CheckCircle2,
  Loader2,
  Plus,
  Printer,
  Search,
  ShieldAlert,
  Trash2,
} from "lucide-react";
import {
  createPolicy,
  deletePolicy,
  fetchOrders,
  fetchPolicies,
  searchPolicies,
  simulatePolicyImpact,
} from "@/lib/api";
import { formatCents, humanizeLabel, shortId } from "@/lib/format";
import type { OrderRecord, PolicyCitation, PolicyImpactResponse, PolicyRecord } from "@/lib/types";

export default function PoliciesPage() {
  const [policies, setPolicies] = useState<PolicyRecord[]>([]);
  const [orders, setOrders] = useState<OrderRecord[]>([]);
  const [loading, setLoading] = useState(true);

  const [query, setQuery] = useState("SLA-P1-CREDIT outage downtime credit");
  const [hits, setHits] = useState<PolicyCitation[]>([]);
  const [searching, setSearching] = useState(false);

  const [code, setCode] = useState("");
  const [title, setTitle] = useState("");
  const [category, setCategory] = useState("refund");
  const [windowDays, setWindowDays] = useState("30");
  const [autoLimitDollars, setAutoLimitDollars] = useState("50");
  const [content, setContent] = useState("");
  const [saving, setSaving] = useState(false);
  const [simulating, setSimulating] = useState(false);
  const [impact, setImpact] = useState<PolicyImpactResponse | null>(null);
  const [notice, setNotice] = useState<{ kind: "error" | "ok"; text: string } | null>(null);

  async function refreshAll() {
    setLoading(true);
    try {
      const [pols, ords] = await Promise.all([fetchPolicies(), fetchOrders()]);
      setPolicies(pols);
      setOrders(ords);
    } catch (err) {
      setNotice({
        kind: "error",
        text: err instanceof Error ? err.message : "Failed to load knowledge base.",
      });
    } finally {
      setLoading(false);
    }
  }

  useEffect(() => {
    void refreshAll();
  }, []);

  async function handleSearch(e: React.FormEvent) {
    e.preventDefault();
    if (!query.trim()) return;
    setSearching(true);
    setNotice(null);
    try {
      const res = await searchPolicies(query.trim(), 5);
      setHits(res.hits);
    } catch (err) {
      setNotice({
        kind: "error",
        text: err instanceof Error ? err.message : "Hybrid search failed.",
      });
    } finally {
      setSearching(false);
    }
  }

  async function handleCreatePolicy(e: React.FormEvent) {
    e.preventDefault();
    setNotice(null);
    setSaving(true);
    try {
      const limitCents = Math.max(0, Math.round(Number(autoLimitDollars || "0") * 100));
      const days = Math.max(0, Math.round(Number(windowDays || "30")));
      await createPolicy({
        policy_code: code.trim().toUpperCase(),
        title: title.trim(),
        category,
        policy_window_days: days,
        auto_limit_cents: limitCents,
        content: content.trim(),
      });
      setNotice({
        kind: "ok",
        text: `Indexed policy ${code.trim().toUpperCase()} into vector and full-text stores.`,
      });
      setCode("");
      setTitle("");
      setContent("");
      await refreshAll();
    } catch (err) {
      setNotice({
        kind: "error",
        text: err instanceof Error ? err.message : "Could not save policy.",
      });
    } finally {
      setSaving(false);
    }
  }

  async function handleDelete(policyCode: string) {
    setNotice(null);
    try {
      await deletePolicy(policyCode);
      setNotice({ kind: "ok", text: `Removed custom policy ${policyCode}.` });
      await refreshAll();
    } catch (err) {
      setNotice({
        kind: "error",
        text: err instanceof Error ? err.message : "Failed to delete policy.",
      });
    }
  }

  function loadPolicyForOverride(p: PolicyRecord) {
    setCode(p.policy_code);
    setTitle(p.title);
    setCategory(p.category);
    setWindowDays(String(p.policy_window_days));
    setAutoLimitDollars((p.auto_limit_cents / 100).toFixed(2));
    setContent(p.content);
    setImpact(null);
    setNotice({
      kind: "ok",
      text: `Loaded ${p.policy_code} into the editor. Adjust limits and click Simulate Blast Radius.`,
    });
  }

  async function handleSimulateImpact() {
    setNotice(null);
    if (code.trim().length < 3 || title.trim().length < 3 || content.trim().length < 10) {
      setNotice({
        kind: "error",
        text: "Fill policy code, title, and content (or click Test Override on an existing policy) before simulating.",
      });
      return;
    }
    setSimulating(true);
    try {
      const limitCents = Math.max(0, Math.round(Number(autoLimitDollars || "0") * 100));
      const days = Math.max(0, Math.round(Number(windowDays || "30")));
      const result = await simulatePolicyImpact({
        policy_code: code.trim().toUpperCase(),
        title: title.trim(),
        category,
        policy_window_days: days,
        auto_limit_cents: limitCents,
        content: content.trim(),
        limit: 25,
      });
      setImpact(result);
      setNotice({
        kind: "ok",
        text: `Simulated ${result.policy_code} across ${result.threads_evaluated} workspace thread(s) with zero writes.`,
      });
    } catch (err) {
      setNotice({
        kind: "error",
        text: err instanceof Error ? err.message : "Impact simulation failed.",
      });
    } finally {
      setSimulating(false);
    }
  }

  return (
    <div className="space-y-5">
      <div className="flex flex-wrap items-end justify-between gap-3">
        <div>
          <h1 className="font-display text-2xl font-semibold tracking-tight text-[#f8fafc] sm:text-3xl">
            Policy Knowledge Base &amp; Order Ledger
          </h1>
          <p className="mt-1 max-w-2xl text-sm text-[#94a3b8]">
            Manage hybrid pgvector and tsvector policy clauses, run Reciprocal Rank Fusion tests,
            and inspect the deterministic order ledger used by LangGraph tool calls.
          </p>
        </div>

        <button
          type="button"
          onClick={() => window.print()}
          className="no-print nowrap-control inline-flex items-center gap-1.5 rounded-md border border-[#334155] bg-[#111827] px-3 py-1.5 text-xs font-medium text-[#f8fafc] hover:border-[#06b6d4]"
        >
          <Printer className="h-3.5 w-3.5" aria-hidden="true" />
          <span>Print Compliance View</span>
        </button>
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

      {/* Hybrid search tester */}
      <section className="surface-panel rounded-lg p-4">
        <h2 className="mb-2.5 font-display text-base font-semibold text-[#f8fafc]">
          Hybrid RAG Tester (Vector Cosine + Full-Text RRF k=60)
        </h2>
        <form onSubmit={handleSearch} className="flex flex-wrap gap-2">
          <input
            type="text"
            value={query}
            onChange={(e) => setQuery(e.target.value)}
            maxLength={600}
            aria-label="Hybrid policy search query"
            placeholder="Search by policy code or natural phrasing..."
            className="min-w-[220px] flex-1 rounded-md border border-[#334155] bg-[#0b1120] px-3 py-2 text-sm text-[#f8fafc] placeholder-[#64748b] focus:border-[#06b6d4] focus:outline-none"
          />
          <button
            type="submit"
            disabled={searching}
            className="nowrap-control inline-flex items-center gap-1.5 rounded-md bg-[#06b6d4] px-4 py-2 text-sm font-semibold text-[#042f2e] hover:bg-[#22d3ee] disabled:opacity-60"
          >
            {searching ? (
              <Loader2 className="h-4 w-4 animate-spin" aria-hidden="true" />
            ) : (
              <Search className="h-4 w-4" aria-hidden="true" />
            )}
            <span>Search Clauses</span>
          </button>
        </form>

        {hits.length > 0 && (
          <div className="mt-3 space-y-2">
            {hits.map((h) => (
              <article
                key={h.policy_code}
                className="rounded-md border border-[#1e293b] bg-[#0b1120] p-3 text-xs"
              >
                <div className="mb-1 flex flex-wrap items-center justify-between gap-2">
                  <div className="flex items-center gap-2">
                    <span className="nowrap-control rounded border border-[#06b6d4]/40 bg-[#06b6d4]/10 px-1.5 py-0.5 font-mono-tech font-semibold text-[#67e8f9]">
                      {h.policy_code}
                    </span>
                    <span className="font-semibold text-[#f8fafc]">{h.title}</span>
                  </div>
                  <span className="nowrap-control font-mono-tech text-[11px] text-[#94a3b8]">
                    RRF {h.rrf_score.toFixed(4)} | cos {h.cosine_score.toFixed(3)} | fts{" "}
                    {h.fts_rank.toFixed(3)} | v#{h.vector_pos ?? "-"} f#{h.fts_pos ?? "-"}
                  </span>
                </div>
                <p className="text-[#cbd5e1]">{h.content}</p>
              </article>
            ))}
          </div>
        )}
      </section>

      <div className="grid min-w-0 gap-5 lg:grid-cols-12">
        {/* Policies table */}
        <section className="surface-panel min-w-0 rounded-lg p-4 lg:col-span-7">
          <h2 className="mb-3 font-display text-base font-semibold text-[#f8fafc]">
            Indexed Policy Clauses ({policies.length})
          </h2>
          {loading ? (
            <div className="flex items-center gap-2 py-6 text-xs text-[#94a3b8]">
              <Loader2 className="h-4 w-4 animate-spin" aria-hidden="true" />
              <span>Loading policies...</span>
            </div>
          ) : (
            <div className="space-y-2">
              {policies.map((p) => (
                <article
                  key={p.id}
                  className="rounded-md border border-[#1e293b] bg-[#0b1120] p-3 text-xs"
                >
                  <div className="mb-1 flex flex-wrap items-center justify-between gap-2">
                    <div className="flex min-w-0 items-center gap-2">
                      <span className="nowrap-control font-mono-tech font-semibold text-[#67e8f9]">
                        {p.policy_code}
                      </span>
                      <span className="truncate font-semibold text-[#f8fafc]">{p.title}</span>
                    </div>
                    <div className="flex flex-wrap items-center gap-2">
                      <span className="nowrap-control font-mono-tech text-[11px] text-[#94a3b8]">
                        {p.policy_window_days}d | {formatCents(p.auto_limit_cents)}
                      </span>
                      <button
                        type="button"
                        onClick={() => loadPolicyForOverride(p)}
                        className="nowrap-control rounded border border-[#334155] bg-[#111827] px-2 py-0.5 text-[11px] font-medium text-[#cbd5e1] hover:border-[#06b6d4] hover:text-[#f8fafc]"
                      >
                        Test Override<span className="sr-only"> {p.policy_code}</span>
                      </button>
                      {!p.is_seeded && (
                        <button
                          type="button"
                          aria-label={`Delete policy ${p.policy_code}`}
                          onClick={() => void handleDelete(p.policy_code)}
                          className="rounded p-1 text-[#64748b] hover:bg-[#2b121b] hover:text-[#fda4af]"
                        >
                          <Trash2 className="h-3.5 w-3.5" aria-hidden="true" />
                        </button>
                      )}
                    </div>
                  </div>
                  <p className="leading-relaxed text-[#cbd5e1]">{p.content}</p>
                </article>
              ))}
            </div>
          )}
        </section>

        {/* Add policy form */}
        <form onSubmit={handleCreatePolicy} className="no-print surface-panel h-fit min-w-0 rounded-lg p-4 lg:col-span-5">
          <h2 className="mb-3 font-display text-base font-semibold text-[#f8fafc]">
            Add Custom Policy Clause
          </h2>
          <div className="space-y-3">
            <div className="grid gap-3 sm:grid-cols-2">
              <label className="block text-xs text-[#cbd5e1]">
                <span className="mb-1 block font-medium">Policy code</span>
                <input
                  type="text"
                  required
                  value={code}
                  onChange={(e) => setCode(e.target.value)}
                  placeholder="POL-REC-22"
                  maxLength={40}
                  className="w-full rounded-md border border-[#334155] bg-[#0b1120] px-2.5 py-1.5 font-mono-tech text-sm uppercase text-[#f8fafc] placeholder-[#64748b] focus:border-[#06b6d4] focus:outline-none"
                />
              </label>
              <label className="block text-xs text-[#cbd5e1]">
                <span className="mb-1 block font-medium">Category</span>
                <select
                  value={category}
                  onChange={(e) => setCategory(e.target.value)}
                  className="w-full rounded-md border border-[#334155] bg-[#0b1120] px-2.5 py-1.5 text-sm text-[#f8fafc] focus:border-[#06b6d4] focus:outline-none"
                >
                  <option value="refund">Refund</option>
                  <option value="sla_credit">SLA Credit</option>
                  <option value="billing_dispute">Billing Dispute</option>
                  <option value="retention">Retention</option>
                  <option value="risk">Risk Guard</option>
                  <option value="recall">Recall</option>
                </select>
              </label>
            </div>

            <label className="block text-xs text-[#cbd5e1]">
              <span className="mb-1 block font-medium">Title</span>
              <input
                type="text"
                required
                value={title}
                onChange={(e) => setTitle(e.target.value)}
                maxLength={160}
                placeholder="Hardware Recall Exception"
                className="w-full rounded-md border border-[#334155] bg-[#0b1120] px-2.5 py-1.5 text-sm text-[#f8fafc] placeholder-[#64748b] focus:border-[#06b6d4] focus:outline-none"
              />
            </label>

            <div className="grid gap-3 sm:grid-cols-2">
              <label className="block text-xs text-[#cbd5e1]">
                <span className="mb-1 block font-medium">Window (days)</span>
                <input
                  type="number"
                  min="0"
                  max="365"
                  value={windowDays}
                  onChange={(e) => setWindowDays(e.target.value)}
                  className="w-full rounded-md border border-[#334155] bg-[#0b1120] px-2.5 py-1.5 font-mono-tech text-sm text-[#f8fafc] focus:border-[#06b6d4] focus:outline-none"
                />
              </label>
              <label className="block text-xs text-[#cbd5e1]">
                <span className="mb-1 block font-medium">Auto limit (USD)</span>
                <input
                  type="number"
                  min="0"
                  step="0.01"
                  value={autoLimitDollars}
                  onChange={(e) => setAutoLimitDollars(e.target.value)}
                  className="w-full rounded-md border border-[#334155] bg-[#0b1120] px-2.5 py-1.5 font-mono-tech text-sm text-[#f8fafc] focus:border-[#06b6d4] focus:outline-none"
                />
              </label>
            </div>

            <label className="block text-xs text-[#cbd5e1]">
              <span className="mb-1 block font-medium">Clause text (Markdown supported)</span>
              <textarea
                rows={4}
                required
                minLength={10}
                maxLength={20000}
                value={content}
                onChange={(e) => setContent(e.target.value)}
                placeholder="State eligibility windows, payout caps, and approval requirements..."
                className="w-full resize-y rounded-md border border-[#334155] bg-[#0b1120] px-2.5 py-2 text-sm text-[#f8fafc] placeholder-[#64748b] focus:border-[#06b6d4] focus:outline-none"
              />
            </label>

            <div className="flex flex-wrap gap-2">
              <button
                type="button"
                disabled={simulating}
                onClick={() => void handleSimulateImpact()}
                className="nowrap-control inline-flex flex-1 items-center justify-center gap-1.5 rounded-md border border-[#06b6d4]/55 bg-[#06b6d4]/15 px-3 py-2 text-sm font-semibold text-[#a5f3fc] hover:bg-[#06b6d4]/25 disabled:opacity-60"
              >
                {simulating ? (
                  <Loader2 className="h-4 w-4 animate-spin" aria-hidden="true" />
                ) : (
                  <Activity className="h-4 w-4" aria-hidden="true" />
                )}
                <span>Simulate Blast Radius</span>
              </button>
              <button
                type="submit"
                disabled={saving}
                className="nowrap-control inline-flex flex-1 items-center justify-center gap-1.5 rounded-md bg-[#06b6d4] px-3 py-2 text-sm font-semibold text-[#042f2e] hover:bg-[#22d3ee] disabled:opacity-60"
              >
                {saving ? (
                  <Loader2 className="h-4 w-4 animate-spin" aria-hidden="true" />
                ) : (
                  <Plus className="h-4 w-4" aria-hidden="true" />
                )}
                <span>Index Policy</span>
              </button>
            </div>
          </div>
        </form>
      </div>

      {impact && (
        <section className="surface-panel min-w-0 rounded-lg p-4">
          <div className="mb-3 flex flex-wrap items-center justify-between gap-2">
            <h2 className="font-display text-base font-semibold text-[#f8fafc]">
              Blast-Radius Simulation: {impact.policy_code}
            </h2>
            <span className="nowrap-control rounded border border-[#273549] bg-[#0b1120] px-2 py-0.5 font-mono-tech text-[11px] text-[#94a3b8]">
              Non-mutating replay
            </span>
          </div>

          <div className="mb-3 grid gap-2 sm:grid-cols-2 lg:grid-cols-4">
            <div className="rounded-md border border-[#1e293b] bg-[#0b1120] p-2.5">
              <p className="text-[11px] text-[#94a3b8]">Evaluated</p>
              <p className="mt-0.5 font-mono-tech text-lg font-semibold text-[#f8fafc]">
                {impact.threads_evaluated}
              </p>
            </div>
            <div className="rounded-md border border-[#1e293b] bg-[#0b1120] p-2.5">
              <p className="text-[11px] text-[#94a3b8]">Auto to HITL</p>
              <p className="mt-0.5 font-mono-tech text-lg font-semibold text-[#fcd34d]">
                {impact.auto_to_hitl_count}
              </p>
            </div>
            <div className="rounded-md border border-[#1e293b] bg-[#0b1120] p-2.5">
              <p className="text-[11px] text-[#94a3b8]">HITL to Auto</p>
              <p className="mt-0.5 font-mono-tech text-lg font-semibold text-[#6ee7b7]">
                {impact.hitl_to_auto_count}
              </p>
            </div>
            <div className="rounded-md border border-[#1e293b] bg-[#0b1120] p-2.5">
              <p className="text-[11px] text-[#94a3b8]">Net Exposure Delta</p>
              <p className="mt-0.5 font-mono-tech text-lg font-semibold text-[#f8fafc]">
                {impact.exposure_delta_cents > 0 ? "+" : ""}
                {formatCents(impact.exposure_delta_cents)}
              </p>
            </div>
          </div>

          {impact.rows.length > 0 && (
            <div className="w-full min-w-0 overflow-x-auto">
              <table className="w-full min-w-[600px] text-left text-xs">
                <thead>
                  <tr className="border-b border-[#273549] text-[#94a3b8]">
                    <th className="py-1.5 pr-3 font-medium">Thread</th>
                    <th className="py-1.5 pr-3 font-medium">Order</th>
                    <th className="py-1.5 pr-3 font-medium">Amount</th>
                    <th className="py-1.5 pr-3 font-medium">Baseline</th>
                    <th className="py-1.5 pr-3 font-medium">Candidate</th>
                    <th className="py-1.5 font-medium">Team Shift</th>
                  </tr>
                </thead>
                <tbody className="divide-y divide-[#1e293b]">
                  {impact.rows.map((row) => (
                    <tr
                      key={row.thread_id}
                      className={row.changed ? "bg-[#271d0b]/45 text-[#f8fafc]" : "text-[#cbd5e1]"}
                    >
                      <td className="py-1.5 pr-3 font-mono-tech">{shortId(row.thread_id, 7)}</td>
                      <td className="py-1.5 pr-3 font-mono-tech">{row.order_id ?? "N/A"}</td>
                      <td className="py-1.5 pr-3 font-mono-tech">
                        {formatCents(row.requested_amount_cents)}
                      </td>
                      <td className="py-1.5 pr-3">{humanizeLabel(row.baseline_outcome)}</td>
                      <td className="py-1.5 pr-3 font-medium">
                        {humanizeLabel(row.candidate_outcome)}
                      </td>
                      <td className="py-1.5 text-[#94a3b8]">
                        {row.baseline_team === row.candidate_team
                          ? humanizeLabel(row.candidate_team ?? "auto")
                          : `${humanizeLabel(row.baseline_team ?? "auto")} -> ${humanizeLabel(row.candidate_team ?? "auto")}`}
                      </td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          )}
        </section>
      )}

      {/* Order ledger */}
      <section className="surface-panel min-w-0 rounded-lg p-4">
        <h2 className="mb-3 font-display text-base font-semibold text-[#f8fafc]">
          Seeded Order Ledger ({orders.length})
        </h2>
        <div className="w-full min-w-0 overflow-x-auto">
          <table className="w-full min-w-[680px] text-left text-xs">
            <thead>
              <tr className="border-b border-[#273549] text-[#94a3b8]">
                <th className="py-2 pr-3 font-medium">Order ID</th>
                <th className="py-2 pr-3 font-medium">Customer</th>
                <th className="py-2 pr-3 font-medium">Tier</th>
                <th className="py-2 pr-3 font-medium">Total</th>
                <th className="py-2 pr-3 font-medium">Age</th>
                <th className="py-2 pr-3 font-medium">Prior 90d</th>
                <th className="py-2 pr-3 font-medium">Status</th>
                <th className="py-2 font-medium">Item</th>
              </tr>
            </thead>
            <tbody className="divide-y divide-[#1e293b]">
              {orders.map((o) => (
                <tr key={o.order_id} className="text-[#cbd5e1]">
                  <td className="py-2 pr-3 font-mono-tech font-semibold text-[#67e8f9]">
                    {o.order_id}
                  </td>
                  <td className="py-2 pr-3 text-[#f8fafc]">{o.customer_name}</td>
                  <td className="py-2 pr-3">{humanizeLabel(o.customer_tier)}</td>
                  <td className="py-2 pr-3 font-mono-tech">{formatCents(o.total_cents)}</td>
                  <td className="py-2 pr-3 font-mono-tech">{o.delivered_days_ago}d</td>
                  <td className="py-2 pr-3 font-mono-tech">{o.prior_refunds_90d}</td>
                  <td className="py-2 pr-3">
                    <span className="nowrap-control rounded border border-[#273549] bg-[#0b1120] px-1.5 py-0.5 text-[10px]">
                      {humanizeLabel(o.status)}
                    </span>
                  </td>
                  <td className="py-2 text-[#94a3b8]">{o.sku_summary}</td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      </section>
    </div>
  );
}
