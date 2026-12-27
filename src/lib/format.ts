export function formatCents(cents: number | null | undefined): string {
  const safe = Number.isFinite(Number(cents)) ? Math.round(Number(cents)) : 0;
  const sign = safe < 0 ? "-" : "";
  const abs = Math.abs(safe);
  const dollars = Math.floor(abs / 100);
  const rem = abs % 100;
  return `${sign}$${dollars.toLocaleString("en-US")}.${String(rem).padStart(2, "0")}`;
}

export function humanizeLabel(raw: string | null | undefined): string {
  if (!raw) return "Pending";
  const map: Record<string, string> = {
    __start__: "Start",
    initial_state: "Init",
    loop: "Init",
    supervisor: "Supervisor",
    triage: "Triage",
    policy_rag: "Policy RAG",
    tool_lookup: "Order Lookup",
    fraud_velocity_check: "Fraud Velocity",
    carrier_claim_check: "Carrier Risk",
    customer_tenure_check: "Tier Alignment",
    risk_aggregator: "Risk Fan-In",
    action_guard: "Action Guard",
    hitl_pause: "HITL Gate 1",
    second_hitl_pause: "HITL Gate 2",
    execute: "Execute",
    reject_case: "Reject",
    escalation_fallback: "Loop Guard",
    respond: "Respond",
    auto_approved: "Auto Approved",
    approved: "Approved",
    rejected: "Rejected",
    modified: "Modified Payout",
    policy_info: "Policy Summary",
    loop_guard_escalated: "Loop Guard Escalated",
    interrupted: "Awaiting Approval",
    completed: "Completed",
    running: "Running",
    failed: "Failed",
    refund: "Refund",
    billing_dispute: "Billing Dispute",
    sla_credit: "SLA Credit",
    general_policy: "General Policy",
    escalation: "Escalation",
    deterministic_fallback: "Deterministic Mode",
    llm_gemini: "Gemini LLM",
    llm_openai: "OpenAI LLM",
    supabase_postgres: "PostgreSQL (pgvector)",
    sqlite_wal: "SQLite WAL",
    in_transit: "In Transit",
    delivered: "Delivered",
    delayed: "Delayed",
    disputed: "Disputed",
    refunded: "Refunded",
    standard: "Standard",
    plus: "Plus",
    vip: "VIP",
    enterprise: "Enterprise",
    support_ops: "Support Ops",
    operations_leads: "Operations Leads",
    finance_approvals: "Finance Approvals",
    risk_and_legal_ops: "Risk & Legal Ops",
    external_agent: "External Agent",
    support_l2: "Support L2",
    ops_lead: "Ops Lead",
    finance_controller: "Finance Controller",
    human_user: "Human User",
    webhook_callback: "Webhook Callback",
    hmac_sha256: "HMAC-SHA256",
    scoped_token: "Scoped Token",
    oidc_jwt: "OIDC JWT",
    studio_role_selector: "Studio Role",
    legacy_unverified: "Legacy Unverified",
    awaiting_first: "Awaiting Gate 1",
    awaiting_second: "Awaiting Gate 2",
    awaiting_second_signoff: "4-Eyes Stage 2",
    quorum_met: "Quorum Met",
    compensated: "Compensated",
    compensate: "Saga Reversal",
    blocked_unverified_approval: "Blocked (Unverified)",
    studio_ui: "Studio UI",
    slack_bridge: "Slack Bridge",
    n8n_workflow: "n8n Workflow",
    peer_agent: "Peer Agent",
    on_time: "On Time",
    at_risk: "At Risk",
    breached: "Breached",
  };
  if (map[raw]) return map[raw];
  return raw
    .replaceAll("_", " ")
    .replace(/\b\w/g, (ch) => ch.toUpperCase());
}

export function shortId(id: string | null | undefined, keep = 8): string {
  if (!id) return "none";
  if (id.length <= keep + 4) return id;
  return `${id.slice(0, keep)}...${id.slice(-4)}`;
}

export function formatRelativeTime(iso: string | null | undefined): string {
  if (!iso) return "";
  const dt = new Date(iso);
  if (Number.isNaN(dt.getTime())) return "";
  return dt.toLocaleString("en-US", {
    month: "short",
    day: "numeric",
    hour: "2-digit",
    minute: "2-digit",
  });
}

export function formatSlaRemaining(seconds: number | null | undefined): string {
  if (seconds === null || seconds === undefined || !Number.isFinite(seconds)) {
    return "";
  }
  if (seconds <= 0) {
    const overdueMin = Math.max(1, Math.ceil(Math.abs(seconds) / 60));
    if (overdueMin < 60) return `${overdueMin}m overdue`;
    return `${Math.floor(overdueMin / 60)}h ${overdueMin % 60}m overdue`;
  }
  const totalMin = Math.ceil(seconds / 60);
  if (totalMin < 60) return `${totalMin}m left`;
  const h = Math.floor(totalMin / 60);
  const m = totalMin % 60;
  return m > 0 ? `${h}h ${m}m left` : `${h}h left`;
}
