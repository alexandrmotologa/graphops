"""Multi-team routing, authority evaluation, HMAC callback verification, order drift hashing, and schema upcasting."""

from __future__ import annotations

import base64
import hashlib
import hmac
import json
import secrets
import time
from datetime import UTC, datetime, timedelta
from typing import Any

from graphops.config import MAX_PAYOUT_CEILING_CENTS, format_cents
from graphops.state import (
    ActorType,
    AuthorityRoleType,
    HitlDecisionType,
    IntentType,
    OrderRecord,
    TeamQueueType,
)

CURRENT_SCHEMA_VERSION = 5
AUTHORITY_POLICY_VERSION = "auth-policy-2026-12-v1"

AUTHORITY_RANK: dict[AuthorityRoleType, int] = {
    "external_agent": 1,
    "support_l2": 2,
    "ops_lead": 3,
    "finance_controller": 4,
}

ROLE_MAX_PAYOUT_CENTS: dict[AuthorityRoleType, int] = {
    "external_agent": 5_000,
    "support_l2": 10_000,
    "ops_lead": 50_000,
    "finance_controller": MAX_PAYOUT_CEILING_CENTS,
}

SLA_AT_RISK_THRESHOLD_SECONDS = 3_600

_LATEST_OPTIONAL_DEFAULTS: dict[str, Any] = {
    "graph_version": None,
    "order_state_hash": None,
    "assigned_team": None,
    "required_authority_role": None,
    "sla_due_at": None,
    "escalation_target_team": None,
    "hitl_actor_type": None,
    "hitl_actor_id": None,
    "hitl_authority_role": None,
    "hitl_source_system": None,
    "hitl_auth_method": None,
    "hitl_delegated_by": None,
    "hitl_resumed_at": None,
    "effective_auto_limit_cents": None,
    "hitl_approval_payload_hash": None,
    "authority_policy_version": None,
    "hitl_role_cap_cents": None,
    "hitl_policy_eval_snapshot": None,
    "resumed_via_graph_version": None,
    "hitl_consumed_jti": None,
    "compensated_from_cents": None,
    "compensation_reason": None,
    "compensated_by": None,
    "compensated_at": None,
}


def resolve_pause_routing(
    *,
    effective_tier: str | None,
    order_status: str | None,
    prior_refunds_90d: int,
    requested_amount_cents: int,
    intent: IntentType | str,
    delivered_days_ago: int | None = None,
    policy_window_days: int = 30,
    top_cosine_score: float = 1.0,
    negative_amount_detected: bool = False,
    now_utc: datetime | None = None,
) -> dict[str, Any]:
    """Assign team queue, required authority role, and SLA deadline for an interrupted thread."""
    assigned_team: TeamQueueType
    required_role: AuthorityRoleType
    sla_minutes: int
    escalation_target: str

    tier = (effective_tier or "standard").lower()
    status = (order_status or "").lower()
    amount = int(requested_amount_cents or 0)

    if tier == "enterprise" or status == "disputed" or amount > 50_000:
        assigned_team = "finance_approvals"
        required_role = "finance_controller"
        sla_minutes = 120
        escalation_target = "finance_exec"
    elif intent == "escalation" or negative_amount_detected:
        assigned_team = "risk_and_legal_ops"
        required_role = "finance_controller"
        sla_minutes = 60
        escalation_target = "finance_exec"
    elif tier == "vip" or prior_refunds_90d > 0 or amount > 10_000:
        assigned_team = "operations_leads"
        required_role = "ops_lead"
        sla_minutes = 240
        escalation_target = "finance_approvals"
    elif (
        (delivered_days_ago is not None and delivered_days_ago > policy_window_days)
        or top_cosine_score < 0.20
    ):
        assigned_team = "support_ops"
        required_role = "support_l2"
        sla_minutes = 480
        escalation_target = "operations_leads"
    else:
        assigned_team = "support_ops"
        required_role = "support_l2"
        sla_minutes = 480
        escalation_target = "operations_leads"

    base_time = now_utc if now_utc is not None else datetime.now(UTC)
    sla_due_at = (base_time + timedelta(minutes=sla_minutes)).isoformat()

    return {
        "assigned_team": assigned_team,
        "required_authority_role": required_role,
        "sla_minutes": sla_minutes,
        "sla_due_at": sla_due_at,
        "escalation_target_team": escalation_target,
    }


def evaluate_resume_authority(
    *,
    decision: HitlDecisionType | str,
    actor_type: ActorType | str,
    authority_role: AuthorityRoleType | str,
    requested_amount_cents: int,
    modified_amount_cents: int | None,
    effective_tier: str | None,
    order_status: str | None,
    prior_refunds_90d: int,
    intent: IntentType | str | None,
    required_authority_role: AuthorityRoleType | str | None,
    assigned_team: TeamQueueType | str | None = None,
) -> tuple[bool, str | None]:
    """Validate whether the caller holds authority to resume this HITL pause."""
    if authority_role not in AUTHORITY_RANK:
        return False, f"Authority denied: unrecognized authority role '{authority_role}'."

    role_key: AuthorityRoleType = authority_role  # type: ignore[assignment]
    caller_rank = AUTHORITY_RANK[role_key]

    req_role: AuthorityRoleType = (
        required_authority_role  # type: ignore[assignment]
        if required_authority_role in AUTHORITY_RANK
        else "support_l2"
    )
    req_rank = AUTHORITY_RANK[req_role]

    tier = (effective_tier or "standard").lower()
    status = (order_status or "").lower()
    target_amount = (
        int(modified_amount_cents)
        if decision == "modified" and modified_amount_cents is not None
        else int(requested_amount_cents or 0)
    )
    team_label = assigned_team or "hitl_pause"
    max_for_role = ROLE_MAX_PAYOUT_CENTS[role_key]

    if caller_rank < req_rank:
        return (
            False,
            f"Authority denied: role '{role_key}' (max {format_cents(max_for_role)}) cannot resume "
            f"'{team_label}' hold requiring '{req_role}' for {format_cents(target_amount)} {tier.upper()} claim.",
        )

    if decision in ("approved", "modified"):
        if target_amount > max_for_role:
            return (
                False,
                f"Authority denied: role '{role_key}' payout cap is {format_cents(max_for_role)}, "
                f"cannot authorize {format_cents(target_amount)}.",
            )
        if role_key == "external_agent":
            if tier in ("vip", "enterprise"):
                return False, f"Authority denied: external_agent cannot approve {tier.upper()} tier claims."
            if status in ("disputed", "refunded"):
                return False, f"Authority denied: external_agent cannot approve orders with status '{status}'."
            if prior_refunds_90d > 0:
                return False, "Authority denied: external_agent cannot approve accounts with prior 90-day refunds."
            if intent == "escalation":
                return False, "Authority denied: external_agent cannot approve escalation intents."
        elif role_key == "support_l2":
            if tier in ("vip", "enterprise"):
                return False, f"Authority denied: support_l2 cannot approve {tier.upper()} tier claims."
            if status in ("disputed", "refunded"):
                return False, f"Authority denied: support_l2 cannot approve orders with status '{status}'."
            if intent == "escalation":
                return False, "Authority denied: support_l2 cannot approve escalation intents."
        elif role_key == "ops_lead":
            if tier == "enterprise":
                return False, "Authority denied: ops_lead cannot approve enterprise tier claims."
            if status == "disputed":
                return False, "Authority denied: ops_lead cannot approve disputed orders."
            if intent == "escalation":
                return False, "Authority denied: ops_lead cannot approve escalation intents."
    elif decision == "rejected":
        if role_key == "external_agent" and (
            tier in ("vip", "enterprise") or status in ("disputed", "refunded")
        ):
            return False, f"Authority denied: external_agent ({actor_type}) cannot reject restricted claims."
        if role_key == "support_l2" and (tier in ("vip", "enterprise") or target_amount > max_for_role):
            return False, f"Authority denied: support_l2 cannot reject claims exceeding {format_cents(max_for_role)} or VIP/Enterprise tier."

    return True, None


def compute_sla_status(
    sla_due_at: str | None,
    status: str,
    now_utc: datetime | None = None,
) -> dict[str, Any]:
    """Dynamically compute SLA status from sla_due_at without background cron workers."""
    if not sla_due_at:
        return {"sla_state": "none", "remaining_seconds": None}
    if status != "interrupted":
        return {"sla_state": "resolved", "remaining_seconds": None}

    try:
        due = datetime.fromisoformat(str(sla_due_at).replace("Z", "+00:00"))
        if due.tzinfo is None:
            due = due.replace(tzinfo=UTC)
    except ValueError:
        return {"sla_state": "none", "remaining_seconds": None}

    now = now_utc if now_utc is not None else datetime.now(UTC)
    remaining = int((due - now).total_seconds())
    if remaining <= 0:
        sla_state = "breached"
    elif remaining <= SLA_AT_RISK_THRESHOLD_SECONDS:
        sla_state = "at_risk"
    else:
        sla_state = "on_time"
    return {"sla_state": sla_state, "remaining_seconds": remaining}


def sign_inbound_hmac(raw_body: bytes, timestamp: int | str, secret: str) -> str:
    """Create canonical HMAC-SHA256 signature header value for callback requests."""
    signed_payload = f"{timestamp}.".encode() + raw_body
    digest = hmac.new(secret.encode("utf-8"), signed_payload, hashlib.sha256).hexdigest()
    return f"sha256={digest}"


def verify_inbound_hmac(
    raw_body: bytes,
    timestamp_header: str | None,
    signature_header: str | None,
    secret: str,
    max_skew_sec: int = 300,
    now_ts: int | None = None,
) -> tuple[bool, str | None]:
    """Verify HMAC-SHA256 signature and timestamp anti-replay window."""
    if not secret:
        return False, "Inbound resume HMAC secret is not configured."
    if not timestamp_header or not signature_header:
        return False, "Missing X-GraphOps-Timestamp or X-GraphOps-Signature-256 header."
    try:
        ts = int(str(timestamp_header).strip())
    except ValueError:
        return False, "Invalid X-GraphOps-Timestamp header."

    now = int(time.time()) if now_ts is None else int(now_ts)
    if abs(now - ts) > max_skew_sec:
        return False, f"Callback timestamp outside allowed {max_skew_sec}s anti-replay window."

    expected = sign_inbound_hmac(raw_body, ts, secret)
    provided = str(signature_header).strip()
    if not hmac.compare_digest(expected, provided):
        return False, "Invalid HMAC-SHA256 callback signature."
    return True, None


def verify_keyring_hmac(
    *,
    key_id: str | None,
    source_system: str | None,
    raw_body: bytes,
    timestamp_header: str | None,
    signature_header: str | None,
    keyring: dict[str, dict[str, str]],
    fallback_secret: str,
    max_skew_sec: int = 300,
    now_ts: int | None = None,
) -> tuple[bool, int, str | None]:
    """Verify HMAC signature using per-key-id keyring with optional bound source_system check."""
    cleaned_key_id = (key_id or "").strip()
    if not cleaned_key_id:
        ok, err = verify_inbound_hmac(
            raw_body=raw_body,
            timestamp_header=timestamp_header,
            signature_header=signature_header,
            secret=fallback_secret,
            max_skew_sec=max_skew_sec,
            now_ts=now_ts,
        )
        return (True, 200, None) if ok else (False, 401, err)

    entry = keyring.get(cleaned_key_id)
    if not entry or not entry.get("secret"):
        return False, 401, f"Unknown or unconfigured X-GraphOps-Key-Id '{cleaned_key_id}'."

    ok, err = verify_inbound_hmac(
        raw_body=raw_body,
        timestamp_header=timestamp_header,
        signature_header=signature_header,
        secret=entry["secret"],
        max_skew_sec=max_skew_sec,
        now_ts=now_ts,
    )
    if not ok:
        return False, 401, err

    bound_source = str(entry.get("source_system") or "").strip()
    if bound_source and bound_source != str(source_system or "").strip():
        return (
            False,
            403,
            f"Key '{cleaned_key_id}' is bound to source_system '{bound_source}', "
            f"cannot authorize '{source_system}'.",
        )
    return True, 200, None


def _b64url_encode(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode("ascii")


def _b64url_decode(text: str) -> bytes:
    padding = "=" * ((4 - len(text) % 4) % 4)
    return base64.urlsafe_b64decode((text + padding).encode("ascii"))


def issue_scoped_resume_token(
    *,
    workspace_id: str,
    thread_id: str,
    checkpoint_id: str,
    authority_role: AuthorityRoleType,
    source_system: str,
    secret: str,
    ttl_seconds: int = 900,
    delegated_by: str | None = None,
    now_ts: int | None = None,
) -> dict[str, Any]:
    """Issue a compact stateless HMAC-SHA256 single-use approval token bound to one pause checkpoint."""
    now = int(time.time()) if now_ts is None else int(now_ts)
    ttl = max(60, min(int(ttl_seconds), 86_400))
    jti = f"jti_{secrets.token_hex(12)}"
    claims: dict[str, Any] = {
        "jti": jti,
        "workspace_id": workspace_id,
        "thread_id": thread_id,
        "checkpoint_id": checkpoint_id,
        "authority_role": authority_role,
        "source_system": source_system,
        "delegated_by": delegated_by,
        "iat": now,
        "exp": now + ttl,
    }
    payload_bytes = json.dumps(claims, sort_keys=True, separators=(",", ":")).encode("utf-8")
    encoded_payload = _b64url_encode(payload_bytes)
    sig_hex = hmac.new(
        secret.encode("utf-8"), encoded_payload.encode("ascii"), hashlib.sha256
    ).hexdigest()
    token = f"{encoded_payload}.{sig_hex}"
    return {
        "token": token,
        "jti": jti,
        "expires_at": datetime.fromtimestamp(claims["exp"], tz=UTC).isoformat(),
        "claims": claims,
    }


def verify_scoped_resume_token(
    token: str,
    *,
    workspace_id: str,
    thread_id: str,
    secret: str,
    now_ts: int | None = None,
) -> tuple[bool, dict[str, Any] | None, str | None]:
    """Verify signature, expiration, workspace scope, and thread scope of a scoped resume token."""
    if not secret:
        return False, None, "Scoped token signing secret is not configured."
    parts = token.strip().split(".")
    if len(parts) != 2:
        return False, None, "Malformed scoped resume token."
    encoded_payload, provided_sig = parts
    expected_sig = hmac.new(
        secret.encode("utf-8"), encoded_payload.encode("ascii"), hashlib.sha256
    ).hexdigest()
    if not hmac.compare_digest(expected_sig, provided_sig):
        return False, None, "Invalid scoped resume token signature."
    try:
        claims = json.loads(_b64url_decode(encoded_payload).decode("utf-8"))
    except Exception:
        return False, None, "Unreadable scoped resume token payload."
    if not isinstance(claims, dict):
        return False, None, "Invalid scoped resume token claims."

    now = int(time.time()) if now_ts is None else int(now_ts)
    if int(claims.get("exp") or 0) < now:
        return False, None, "Scoped resume token has expired."
    if claims.get("workspace_id") != workspace_id:
        return False, None, "Scoped resume token workspace mismatch."
    if claims.get("thread_id") != thread_id:
        return False, None, "Scoped resume token thread mismatch."
    if not claims.get("checkpoint_id") or not claims.get("jti"):
        return False, None, "Scoped resume token missing required bindings."
    return True, claims, None


def compute_order_state_hash(order: OrderRecord | dict[str, Any] | None) -> str:
    """Compute deterministic SHA-256 digest over critical order fields to detect pause drift."""
    if order is None:
        return "none"
    data = order.model_dump() if isinstance(order, OrderRecord) else order
    canonical = json.dumps(
        {
            "order_id": str(data.get("order_id") or "").upper(),
            "status": str(data.get("status") or ""),
            "total_cents": int(data.get("total_cents") or 0),
            "prior_refunds_90d": int(data.get("prior_refunds_90d") or 0),
            "customer_tier": str(data.get("customer_tier") or ""),
        },
        sort_keys=True,
        separators=(",", ":"),
    )
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()[:24]


def build_authority_eval_snapshot(
    *,
    decision: HitlDecisionType | str,
    authority_role: AuthorityRoleType,
    requested_amount_cents: int,
    modified_amount_cents: int | None,
    effective_tier: str | None,
    order_status: str | None,
    prior_refunds_90d: int,
    required_authority_role: AuthorityRoleType | str | None,
    assigned_team: TeamQueueType | str | None = None,
) -> dict[str, Any]:
    """Build an immutable decision-time snapshot of the authority rules evaluated."""
    req_role: AuthorityRoleType = (
        required_authority_role  # type: ignore[assignment]
        if required_authority_role in AUTHORITY_RANK
        else "support_l2"
    )
    target_amount = (
        int(modified_amount_cents)
        if decision == "modified" and modified_amount_cents is not None
        else int(requested_amount_cents or 0)
    )
    return {
        "authority_policy_version": AUTHORITY_POLICY_VERSION,
        "caller_role": authority_role,
        "caller_role_rank": AUTHORITY_RANK[authority_role],
        "caller_role_cap_cents": ROLE_MAX_PAYOUT_CENTS[authority_role],
        "required_role": req_role,
        "required_role_rank": AUTHORITY_RANK[req_role],
        "assigned_team": assigned_team or "hitl_pause",
        "evaluated_amount_cents": target_amount,
        "decision": decision,
        "effective_tier": (effective_tier or "standard").lower(),
        "order_status": (order_status or "").lower(),
        "prior_refunds_90d": int(prior_refunds_90d or 0),
    }


def upcast_checkpoint_state(state: dict[str, Any] | None) -> dict[str, Any]:
    """Pure, idempotent read-time upcaster normalizing legacy v1/v2 checkpoints to v3 shape."""
    if not isinstance(state, dict):
        return {"schema_version": 1, **_LATEST_OPTIONAL_DEFAULTS}
    normalized = dict(state)
    if normalized.get("schema_version") is None:
        normalized["schema_version"] = 1
    for key, default_val in _LATEST_OPTIONAL_DEFAULTS.items():
        if key not in normalized:
            normalized[key] = default_val
    return normalized
