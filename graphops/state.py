"""Typed LangGraph AgentState and Pydantic contracts for graphops."""

from __future__ import annotations

from typing import Annotated, Any, Literal, TypedDict

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

IntentType = Literal[
    "refund",
    "billing_dispute",
    "sla_credit",
    "general_policy",
    "escalation",
]
HitlDecisionType = Literal["approved", "rejected", "modified"]
ThreadStatusType = Literal["running", "interrupted", "completed", "failed"]
CustomerTierType = Literal["standard", "plus", "vip", "enterprise"]
OrderStatusType = Literal["delivered", "in_transit", "delayed", "disputed", "refunded"]
ActorType = Literal["human_user", "external_agent", "webhook_callback"]
AuthorityRoleType = Literal["external_agent", "support_l2", "ops_lead", "finance_controller"]
AuthMethodType = Literal[
    "hmac_sha256",
    "scoped_token",
    "oidc_jwt",
    "studio_role_selector",
    "legacy_unverified",
]
ApprovalStageType = Literal[
    "none",
    "awaiting_first",
    "awaiting_second",
    "quorum_met",
    "rejected",
]


def _merge_parallel_findings(
    left: list[dict[str, Any]] | None,
    right: list[dict[str, Any]] | dict[str, Any] | None,
) -> list[dict[str, Any]]:
    """Reducer for concurrent Send() workers; supports explicit {'__replace__': [...]} reset on fork."""
    if isinstance(right, dict) and "__replace__" in right:
        raw = right.get("__replace__")
        return list(raw) if isinstance(raw, list) else []
    merged: dict[str, dict[str, Any]] = {}
    for item in left or []:
        if isinstance(item, dict):
            key = str(item.get("branch") or len(merged))
            merged[key] = dict(item)
    if isinstance(right, list):
        for item in right:
            if isinstance(item, dict):
                key = str(item.get("branch") or len(merged))
                merged[key] = dict(item)
    elif isinstance(right, dict):
        key = str(right.get("branch") or len(merged))
        merged[key] = dict(right)
    return [merged[k] for k in sorted(merged.keys())]
TeamQueueType = Literal["support_ops", "operations_leads", "finance_approvals", "risk_and_legal_ops"]


class PolicyCitation(BaseModel):
    model_config = ConfigDict(extra="ignore")

    id: str = ""
    policy_code: str
    title: str
    content: str
    category: str
    policy_window_days: int = 30
    auto_limit_cents: int = 5000
    cosine_score: float = 0.0
    fts_rank: float = 0.0
    vector_pos: int | None = None
    fts_pos: int | None = None
    rrf_score: float = 0.0


class ToolCallRecord(BaseModel):
    model_config = ConfigDict(extra="ignore")

    tool_name: str
    input_summary: str
    output_summary: str
    data: dict[str, Any] = Field(default_factory=dict)
    idempotency_key: str | None = None
    status: Literal["ok", "warning", "blocked", "skipped"] = "ok"


class OrderRecord(BaseModel):
    model_config = ConfigDict(extra="ignore")

    order_id: str
    customer_name: str
    customer_tier: CustomerTierType
    total_cents: int = Field(ge=0)
    delivered_days_ago: int = Field(ge=0)
    status: OrderStatusType
    prior_refunds_90d: int = Field(default=0, ge=0)
    sku_summary: str
    region: str = "US-EAST"
    is_seeded: bool = False


class PolicyRecord(BaseModel):
    model_config = ConfigDict(extra="ignore")

    id: str
    policy_code: str
    title: str
    content: str
    category: str
    policy_window_days: int = Field(default=30, ge=0)
    auto_limit_cents: int = Field(default=5000, ge=0)
    is_seeded: bool = False
    created_at: str | None = None


class ScenarioPreset(BaseModel):
    key: str
    label: str
    badge: str
    order_id: str | None = None
    requested_amount_cents: int = 0
    expected_path: str
    message: str


class AgentState(TypedDict, total=False):
    schema_version: int
    graph_version: str | None
    thread_id: str
    workspace_id: str
    user_message: str
    intent: IntentType
    order_id: str | None
    order_snapshot: dict[str, Any] | None
    order_state_hash: str | None
    customer_tier_override: CustomerTierType | None
    policy_override_note: str | None
    requested_amount_cents: int
    approved_amount_cents: int
    retrieved_clauses: list[dict[str, Any]]
    tool_observations: list[dict[str, Any]]
    parallel_findings: Annotated[list[dict[str, Any]], _merge_parallel_findings]
    risk_score: float
    risk_reasons: list[str]
    hitl_required: bool
    hitl_reason: str | None
    effective_auto_limit_cents: int | None
    dual_control_required: bool
    approval_stage: ApprovalStageType | None
    first_approver_actor_id: str | None
    first_approver_role: AuthorityRoleType | None
    first_approved_amount_cents: int | None
    first_approved_at: str | None
    first_approval_receipt_hash: str | None
    second_approver_actor_id: str | None
    second_approver_role: AuthorityRoleType | None
    second_approved_at: str | None
    assigned_team: TeamQueueType | None
    required_authority_role: AuthorityRoleType | None
    sla_due_at: str | None
    escalation_target_team: str | None
    hitl_decision: HitlDecisionType | None
    hitl_reviewer: str | None
    hitl_note: str | None
    hitl_actor_type: ActorType | None
    hitl_actor_id: str | None
    hitl_authority_role: AuthorityRoleType | None
    hitl_source_system: str | None
    hitl_auth_method: AuthMethodType | None
    hitl_delegated_by: str | None
    hitl_resumed_at: str | None
    hitl_approval_payload_hash: str | None
    authority_policy_version: str | None
    hitl_role_cap_cents: int | None
    hitl_policy_eval_snapshot: dict[str, Any] | None
    resumed_via_graph_version: str | None
    hitl_consumed_jti: str | None
    compensated_from_cents: int | None
    compensation_reason: str | None
    compensated_by: str | None
    compensated_at: str | None
    compacted_at: str | None
    compacted_removed_count: int | None
    compacted_reclaimed_bytes: int | None
    execution_mode: str
    rate_limited: bool
    next_node: str
    step_count: int
    visited_nodes: list[str]
    outcome: str | None
    final_response: str | None
    last_node: str


class StateDelta(BaseModel):
    field: str
    kind: Literal["added", "removed", "changed"]
    before: Any = None
    after: Any = None


class CheckpointView(BaseModel):
    checkpoint_id: str
    parent_checkpoint_id: str | None = None
    node_name: str
    step_index: int
    state: dict[str, Any]
    pending_interrupt: dict[str, Any] | None = None
    duration_ms: int = 0
    deltas: list[StateDelta] = Field(default_factory=list)
    created_at: str | None = None


class ThreadSummary(BaseModel):
    thread_id: str
    title: str
    scenario_key: str | None = None
    status: ThreadStatusType
    outcome: str | None = None
    current_node: str
    current_checkpoint_id: str | None = None
    step_count: int
    parent_thread_id: str | None = None
    parent_checkpoint_id: str | None = None
    fork_from_node: str | None = None
    initial_message: str
    order_id: str | None = None
    execution_mode: str = "deterministic_fallback"
    final_response: str | None = None
    created_at: str | None = None
    updated_at: str | None = None


class RunThreadRequest(BaseModel):
    message: str = Field(min_length=3, max_length=1200)
    title: str | None = Field(default=None, max_length=120)
    scenario_key: str | None = Field(default=None, max_length=60)
    order_id: str | None = Field(default=None, max_length=24)
    requested_amount_cents: int | None = Field(default=None, ge=0, le=500_000)

    @field_validator("message")
    @classmethod
    def strip_message(cls, v: str) -> str:
        s = v.strip()
        if len(s) < 3:
            raise ValueError("Message must contain at least 3 characters.")
        return s


class ResumeThreadRequest(BaseModel):
    decision: HitlDecisionType
    reviewer_name: str = Field(min_length=2, max_length=80)
    reviewer_note: str | None = Field(default="", max_length=500)
    modified_amount_cents: int | None = Field(default=None, ge=0, le=500_000)
    expected_checkpoint_id: str | None = Field(default=None, max_length=120)
    actor_type: ActorType | None = None
    actor_id: str | None = Field(default=None, max_length=80)
    authority_role: AuthorityRoleType | None = None
    source_system: str | None = Field(default="studio_ui", max_length=40)
    delegated_by: str | None = Field(default=None, max_length=80)
    on_behalf_of: str | None = Field(default=None, max_length=80)

    @field_validator("reviewer_name")
    @classmethod
    def strip_reviewer(cls, v: str) -> str:
        s = v.strip()
        if len(s) < 2:
            raise ValueError("Reviewer name must contain at least 2 characters.")
        return s

    @model_validator(mode="after")
    def normalize_delegation_alias(self) -> ResumeThreadRequest:
        if not self.delegated_by and self.on_behalf_of:
            cleaned = self.on_behalf_of.strip()
            self.delegated_by = cleaned or None
        return self


class SignedResumeCallbackRequest(BaseModel):
    decision: HitlDecisionType
    reviewer_name: str = Field(min_length=2, max_length=80)
    reviewer_note: str | None = Field(default="", max_length=500)
    modified_amount_cents: int | None = Field(default=None, ge=0, le=500_000)
    expected_checkpoint_id: str | None = Field(default=None, max_length=120)
    actor_type: ActorType
    actor_id: str = Field(min_length=2, max_length=80)
    authority_role: AuthorityRoleType
    source_system: str = Field(min_length=2, max_length=40)
    delegated_by: str | None = Field(default=None, max_length=80)
    on_behalf_of: str | None = Field(default=None, max_length=80)

    @field_validator("reviewer_name", "actor_id", "source_system")
    @classmethod
    def strip_required_str(cls, v: str) -> str:
        s = v.strip()
        if len(s) < 2:
            raise ValueError("Field must contain at least 2 characters.")
        return s

    @model_validator(mode="after")
    def normalize_delegation_alias(self) -> SignedResumeCallbackRequest:
        if not self.delegated_by and self.on_behalf_of:
            cleaned = self.on_behalf_of.strip()
            self.delegated_by = cleaned or None
        return self


class ForkThreadRequest(BaseModel):
    checkpoint_id: str = Field(min_length=1, max_length=120)
    title: str | None = Field(default=None, max_length=120)
    patch: dict[str, Any] = Field(default_factory=dict)


class CreatePolicyRequest(BaseModel):
    policy_code: str = Field(min_length=3, max_length=40)
    title: str = Field(min_length=3, max_length=160)
    content: str = Field(min_length=10, max_length=20_000)
    category: str = Field(default="general", min_length=2, max_length=40)
    policy_window_days: int = Field(default=30, ge=0, le=365)
    auto_limit_cents: int = Field(default=5000, ge=0, le=500_000)

    @field_validator("policy_code")
    @classmethod
    def normalize_code(cls, v: str) -> str:
        return v.strip().upper()


class PolicySearchRequest(BaseModel):
    query: str = Field(min_length=1, max_length=600)
    limit: int = Field(default=5, ge=1, le=20)


class SimulatePolicyImpactRequest(BaseModel):
    policy_code: str = Field(min_length=3, max_length=40)
    title: str = Field(min_length=3, max_length=160)
    content: str = Field(min_length=10, max_length=20_000)
    category: str = Field(default="refund", min_length=2, max_length=40)
    policy_window_days: int = Field(default=30, ge=0, le=365)
    auto_limit_cents: int = Field(default=5000, ge=0, le=500_000)
    limit: int = Field(default=25, ge=1, le=50)

    @field_validator("policy_code")
    @classmethod
    def normalize_sim_code(cls, v: str) -> str:
        return v.strip().upper()


class CompensateThreadRequest(BaseModel):
    reviewer_name: str = Field(min_length=2, max_length=80)
    reason: str = Field(min_length=5, max_length=500)
    authority_role: AuthorityRoleType | None = None
    actor_type: ActorType | None = None
    actor_id: str | None = Field(default=None, max_length=80)
    source_system: str | None = Field(default="studio_ui", max_length=40)
    delegated_by: str | None = Field(default=None, max_length=80)
    on_behalf_of: str | None = Field(default=None, max_length=80)

    @field_validator("reviewer_name", "reason")
    @classmethod
    def strip_comp_fields(cls, v: str) -> str:
        s = v.strip()
        if len(s) < 2:
            raise ValueError("Field must contain at least 2 characters.")
        return s

    @model_validator(mode="after")
    def normalize_comp_delegation(self) -> CompensateThreadRequest:
        if not self.delegated_by and self.on_behalf_of:
            cleaned = self.on_behalf_of.strip()
            self.delegated_by = cleaned or None
        return self


class CreateScopedTokenRequest(BaseModel):
    authority_role: AuthorityRoleType | None = None
    source_system: str = Field(default="slack_bridge", min_length=2, max_length=40)
    ttl_seconds: int = Field(default=900, ge=60, le=86_400)
    delegated_by: str | None = Field(default=None, max_length=80)
    on_behalf_of: str | None = Field(default=None, max_length=80)

    @model_validator(mode="after")
    def normalize_tok_delegation(self) -> CreateScopedTokenRequest:
        if not self.delegated_by and self.on_behalf_of:
            cleaned = self.on_behalf_of.strip()
            self.delegated_by = cleaned or None
        return self


class ScopedTokenResumeRequest(BaseModel):
    token: str = Field(min_length=20, max_length=2048)
    decision: HitlDecisionType
    reviewer_name: str = Field(min_length=2, max_length=80)
    reviewer_note: str | None = Field(default="", max_length=500)
    modified_amount_cents: int | None = Field(default=None, ge=0, le=500_000)
    actor_id: str | None = Field(default=None, max_length=80)

    @field_validator("reviewer_name")
    @classmethod
    def strip_tok_reviewer(cls, v: str) -> str:
        s = v.strip()
        if len(s) < 2:
            raise ValueError("Reviewer name must contain at least 2 characters.")
        return s


class LlmIntentResult(BaseModel):
    """Schema-validated LLM triage output."""

    intent: IntentType
    order_id: str | None = None
    requested_amount_cents: int = Field(default=0, ge=0, le=500_000)
    summary: str = Field(min_length=3, max_length=400)


class LlmResponseResult(BaseModel):
    """Schema-validated LLM response synthesis output."""

    final_response: str = Field(min_length=10, max_length=2000)
    cited_codes: list[str] = Field(default_factory=list, max_length=8)
