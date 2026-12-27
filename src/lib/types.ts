export type IntentType =
  | "refund"
  | "billing_dispute"
  | "sla_credit"
  | "general_policy"
  | "escalation";

export type ThreadStatus = "running" | "interrupted" | "completed" | "failed";
export type HitlDecision = "approved" | "rejected" | "modified";
export type CustomerTier = "standard" | "plus" | "vip" | "enterprise";
export type ActorType = "human_user" | "external_agent" | "webhook_callback";
export type AuthorityRole =
  | "external_agent"
  | "support_l2"
  | "ops_lead"
  | "finance_controller";
export type AuthMethod =
  | "hmac_sha256"
  | "scoped_token"
  | "oidc_jwt"
  | "studio_role_selector"
  | "legacy_unverified";
export type ApprovalStage =
  | "none"
  | "awaiting_first"
  | "awaiting_second"
  | "quorum_met"
  | "rejected";
export type TeamQueue =
  | "support_ops"
  | "operations_leads"
  | "finance_approvals"
  | "risk_and_legal_ops";
export type SlaState = "on_time" | "at_risk" | "breached" | "resolved" | "none";

export interface SlaStatus {
  sla_state: SlaState;
  remaining_seconds: number | null;
}

export interface PolicyCitation {
  id: string;
  policy_code: string;
  title: string;
  content: string;
  category: string;
  policy_window_days: number;
  auto_limit_cents: number;
  cosine_score: number;
  fts_rank: number;
  vector_pos: number | null;
  fts_pos: number | null;
  rrf_score: number;
}

export interface ToolCallRecord {
  tool_name: string;
  input_summary: string;
  output_summary: string;
  data: Record<string, unknown>;
  idempotency_key?: string | null;
  status: "ok" | "warning" | "blocked" | "skipped";
}

export interface OrderRecord {
  order_id: string;
  customer_name: string;
  customer_tier: CustomerTier;
  total_cents: number;
  delivered_days_ago: number;
  status: string;
  prior_refunds_90d: number;
  sku_summary: string;
  region: string;
  is_seeded: boolean;
}

export interface PolicyRecord {
  id: string;
  policy_code: string;
  title: string;
  content: string;
  category: string;
  policy_window_days: number;
  auto_limit_cents: number;
  is_seeded: boolean;
  created_at?: string | null;
}

export interface ScenarioPreset {
  key: string;
  label: string;
  badge: string;
  order_id: string | null;
  requested_amount_cents: number;
  expected_path: string;
  message: string;
}

export interface StateDelta {
  field: string;
  kind: "added" | "removed" | "changed";
  before: unknown;
  after: unknown;
}

export interface InterruptPayload {
  thread_id?: string;
  order_id?: string | null;
  intent?: string;
  requested_amount_cents?: number;
  requested_amount_formatted?: string;
  auto_limit_cents?: number;
  risk_score?: number;
  reasons?: string[];
  summary?: string;
  cited_policies?: string[];
  order_snapshot?: OrderRecord | null;
  order_state_hash?: string | null;
  assigned_team?: TeamQueue | null;
  required_authority_role?: AuthorityRole | null;
  sla_due_at?: string | null;
  escalation_target_team?: string | null;
  dual_control_required?: boolean;
  approval_stage?: ApprovalStage | null;
  first_approver_actor_id?: string | null;
  first_approver_role?: AuthorityRole | null;
  first_approved_amount_cents?: number | null;
  first_approved_at?: string | null;
  first_approval_receipt_hash?: string | null;
}

export interface CheckpointView {
  checkpoint_id: string;
  parent_checkpoint_id: string | null;
  node_name: string;
  step_index: number;
  state: Record<string, unknown>;
  pending_interrupt: InterruptPayload | null;
  duration_ms: number;
  deltas: StateDelta[];
  created_at?: string | null;
}

export interface ThreadSummary {
  thread_id: string;
  title: string;
  scenario_key: string | null;
  status: ThreadStatus;
  outcome: string | null;
  current_node: string;
  step_count: number;
  parent_thread_id: string | null;
  parent_checkpoint_id: string | null;
  fork_from_node: string | null;
  initial_message: string;
  order_id: string | null;
  execution_mode: string;
  final_response: string | null;
  assigned_team?: TeamQueue | null;
  required_authority_role?: AuthorityRole | null;
  sla_due_at?: string | null;
  sla_status?: SlaStatus | null;
  created_at?: string | null;
  updated_at?: string | null;
}

export interface ParentSummary {
  thread_id: string;
  title: string;
  status: ThreadStatus;
  outcome: string | null;
  step_count: number;
  order_id: string | null;
  requested_amount_cents: number;
  approved_amount_cents: number;
  risk_score: number;
}

export interface ThreadDetailResponse {
  thread: ThreadSummary;
  checkpoints: CheckpointView[];
  pending_interrupt: InterruptPayload | null;
  latest_state?: Record<string, unknown>;
  sla_status?: SlaStatus | null;
  parent_summary?: ParentSummary | null;
}

export interface HealthResponse {
  status: string;
  service: string;
  storage_backend: string;
  embedding_model: string;
  llm_configured: boolean;
  auto_approval_limit_cents: number;
  max_graph_steps: number;
  rrf_k: number;
  schema_version?: number;
  graph_topology_version?: string;
  v1_graph_topology_version?: string;
  authority_policy_version?: string;
  dual_control_threshold_cents?: number;
  auth_mode?: "demo" | "oidc_hs256";
  oidc_configured?: boolean;
  require_resume_auth?: boolean;
  resume_callback_configured?: boolean;
  keyring_keys_count?: number;
  scoped_tokens_configured?: boolean;
}

export interface WebhookDelivery {
  delivery_id: string;
  thread_id: string;
  event_type: string;
  target_url_redacted: string;
  payload_json: Record<string, unknown>;
  status: "pending" | "delivered" | "failed";
  attempts: number;
  http_status: number | null;
  last_error: string | null;
  created_at?: string;
  updated_at?: string;
}

export interface CompactionResponse {
  thread_id: string;
  compacted_at: string;
  kept_checkpoints: number;
  removed_checkpoints: number;
  reclaimed_bytes: number;
  detail: ThreadDetailResponse;
}

export interface PolicyImpactRow {
  thread_id: string;
  title: string;
  order_id: string | null;
  requested_amount_cents: number;
  baseline_outcome: string;
  candidate_outcome: string;
  baseline_team: string | null;
  candidate_team: string | null;
  baseline_auto_limit_cents: number;
  candidate_auto_limit_cents: number;
  changed: boolean;
}

export interface PolicyImpactResponse {
  policy_code: string;
  threads_evaluated: number;
  auto_to_hitl_count: number;
  hitl_to_auto_count: number;
  exposure_delta_cents: number;
  team_shift_counts: Record<string, number>;
  rows: PolicyImpactRow[];
}

export interface ScopedTokenResponse {
  token: string;
  jti: string;
  expires_at: string;
  demo_mode: boolean;
  endpoint: string;
  claims: {
    jti: string;
    workspace_id: string;
    thread_id: string;
    checkpoint_id: string;
    authority_role: AuthorityRole;
    source_system: string;
    delegated_by?: string | null;
    iat: number;
    exp: number;
  };
}

export interface SseEvent {
  event: string;
  data: Record<string, unknown>;
}
