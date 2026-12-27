"""Deterministic intent triage, entity parsing, order lookup, and financial guard tools."""

from __future__ import annotations

import hashlib
import json
import re

from graphops.config import AUTO_APPROVAL_LIMIT_CENTS, ORDER_ID_RE, format_cents
from graphops.state import IntentType, OrderRecord, ToolCallRecord

_NEGATIVE_AMOUNT_RE = re.compile(r"-\s*\$\s*\d|\$\s*-\s*\d|-\s*\d+(?:\.\d{1,2})?\s*(?:usd|dollars?)", re.IGNORECASE)
_AMOUNT_RE = re.compile(r"\$\s*(\d{1,3}(?:,\d{3})+|\d{1,6})(?:\.(\d{1,2}))?")
_USD_WORD_RE = re.compile(
    r"(\d{1,3}(?:,\d{3})+|\d{1,6})(?:\.(\d{1,2}))?\s*(?:usd|dollars?)",
    re.IGNORECASE,
)
_CENTS_RE = re.compile(r"(\d{1,6})\s*cents", re.IGNORECASE)


def extract_order_id(text: str) -> str | None:
    match = ORDER_ID_RE.search(text)
    return match.group(0).upper() if match else None


def has_negative_amount(text: str) -> bool:
    return bool(_NEGATIVE_AMOUNT_RE.search(text))


def extract_amount_cents(text: str) -> int:
    match = _AMOUNT_RE.search(text) or _USD_WORD_RE.search(text)
    if match:
        whole = match.group(1).replace(",", "")
        frac = match.group(2)
        if frac is not None:
            frac = (frac + "00")[:2]
            return int(whole) * 100 + int(frac)
        return int(whole) * 100
    cents_match = _CENTS_RE.search(text)
    if cents_match:
        return int(cents_match.group(1))
    return 0


def is_damage_claim(text: str) -> bool:
    lowered = text.lower()
    return any(
        kw in lowered
        for kw in ("damaged", "broken", "cracked", "crushed", "defective", "faulty", "shattered")
    )


def classify_intent_deterministic(text: str) -> IntentType:
    lowered = text.lower()
    if any(k in lowered for k in ("sla", "outage", "downtime", "p1", "sev1")):
        return "sla_credit"
    if any(k in lowered for k in ("chargeback", "duplicate charge", "double charge", "billing dispute")):
        return "billing_dispute"
    if any(k in lowered for k in ("lawyer", "legal", "escalate", "supervisor immediately", "fraud claim")):
        return "escalation"
    if any(k in lowered for k in ("refund", "damaged", "broken", "return", "reimburse", "faulty", "cracked")):
        return "refund"
    if any(k in lowered for k in ("policy", "window", "eligibility", "how long", "terms")):
        return "general_policy"
    return "refund"


def compute_idempotency_key(thread_id: str, order_id: str | None, amount_cents: int) -> str:
    seed = f"{thread_id}:{order_id or 'NONE'}:{int(amount_cents)}"
    return "idem_" + hashlib.sha256(seed.encode("utf-8")).hexdigest()[:20]


def resolve_effective_policy_bounds(
    intent: IntentType,
    user_message: str,
    clauses: list[dict],
    prior_refunds_90d: int = 0,
) -> tuple[int, int]:
    """Compute strictest applicable (policy_window_days, auto_limit_cents) from retrieved clauses."""
    default_window = 14 if is_damage_claim(user_message) else 30
    effective_limit = AUTO_APPROVAL_LIMIT_CENTS
    matching_windows: list[int] = []

    for clause in clauses:
        code = str(clause.get("policy_code") or "").upper()
        category = str(clause.get("category") or "").lower()
        clause_window = int(clause.get("policy_window_days", 0) or 0)
        clause_limit = int(clause.get("auto_limit_cents", AUTO_APPROVAL_LIMIT_CENTS))

        if prior_refunds_90d > 0 and (category == "risk" or code == "POL-FRD-09"):
            effective_limit = min(effective_limit, clause_limit)
            continue

        # Damage policy window is stricter than general 30d refund window
        if code == "POL-DMG-08":
            if is_damage_claim(user_message) and clause_window > 0:
                matching_windows.append(clause_window)
                effective_limit = min(effective_limit, clause_limit)
            continue

        if category == intent:
            if clause_window > 0:
                matching_windows.append(clause_window)
            effective_limit = min(effective_limit, clause_limit)

    effective_window = min(matching_windows) if matching_windows else default_window
    return effective_window, max(0, effective_limit)


def evaluate_policy_guard(
    intent: IntentType,
    requested_amount_cents: int,
    order: OrderRecord | None,
    effective_tier: str | None,
    policy_window_days: int,
    top_cosine_score: float,
    auto_limit_cents: int = AUTO_APPROVAL_LIMIT_CENTS,
    policy_override_note: str | None = None,
    negative_amount_detected: bool = False,
) -> tuple[bool, float, list[str]]:
    """Deterministically evaluate whether a request requires HITL interrupt()."""
    reasons: list[str] = []
    risk = 0.08

    if negative_amount_detected:
        reasons.append("Negative monetary value detected in request; manual verification required")
        risk += 0.40

    if intent == "escalation":
        reasons.append("Explicit escalation intent requires human review")
        risk += 0.45

    if intent == "general_policy" and requested_amount_cents == 0 and not negative_amount_detected:
        return False, 0.05, []

    if requested_amount_cents > auto_limit_cents:
        reasons.append(
            f"Requested amount {format_cents(requested_amount_cents)} exceeds automatic ceiling {format_cents(auto_limit_cents)}"
        )
        risk += min(0.45, 0.25 + (requested_amount_cents / 50_000.0))

    if order is None:
        if requested_amount_cents > 0:
            reasons.append("No matching order record found in ledger")
            risk += 0.30
    else:
        if requested_amount_cents > order.total_cents:
            reasons.append(
                f"Requested amount {format_cents(requested_amount_cents)} exceeds order total {format_cents(order.total_cents)}"
            )
            risk += 0.35
        if order.status == "refunded":
            reasons.append(f"Order {order.order_id} is already marked refunded in ledger")
            risk += 0.40
        if order.status == "disputed":
            reasons.append(f"Order {order.order_id} has an active billing dispute flag")
            risk += 0.30
        if order.delivered_days_ago > policy_window_days:
            reasons.append(
                f"Delivery age ({order.delivered_days_ago}d) exceeds policy window ({policy_window_days}d)"
            )
            risk += 0.30
        if order.prior_refunds_90d > 0:
            reasons.append(
                f"Account has {order.prior_refunds_90d} prior refund(s) within 90 days"
            )
            risk += 0.32
        if effective_tier == "enterprise" and requested_amount_cents > 0:
            reasons.append("Enterprise tier financial adjustments require Finance Ops sign-off")
            risk += 0.22
        if effective_tier == "vip" and requested_amount_cents > auto_limit_cents:
            reasons.append("VIP retention credit evaluation requested alongside high-value refund")
            risk += 0.15

    # policy_override_note documents simulation context and bypasses only the low-grounding cosine floor
    if top_cosine_score < 0.20 and not policy_override_note:
        reasons.append(f"Policy grounding score ({top_cosine_score:.2f}) fell below confidence floor (0.20)")
        risk += 0.20

    risk = round(max(0.0, min(1.0, risk)), 3)
    return bool(reasons), risk, reasons


def build_execution_record(
    thread_id: str,
    order_id: str | None,
    amount_cents: int,
    mode: str,
) -> ToolCallRecord:
    idem_key = compute_idempotency_key(thread_id, order_id, amount_cents)
    return ToolCallRecord(
        tool_name="issue_ledger_adjustment",
        input_summary=f"order={order_id or 'N/A'}, amount={format_cents(amount_cents)}, mode={mode}",
        output_summary=f"Ledger adjustment recorded ({format_cents(amount_cents)}) with key {idem_key}",
        data={
            "order_id": order_id,
            "amount_cents": amount_cents,
            "amount_formatted": format_cents(amount_cents),
            "mode": mode,
            "idempotency_key": idem_key,
        },
        idempotency_key=idem_key,
        status="ok",
    )


def compute_approval_payload_hash(
    *,
    thread_id: str,
    order_id: str | None,
    approved_amount_cents: int,
    order_state_hash: str | None,
    decision: str | None,
    actor_id: str | None,
    authority_policy_version: str | None,
    first_approval_receipt_hash: str | None = None,
) -> str:
    """Compute canonical SHA-256 digest binding a HITL approval receipt to its target payout payload."""
    payload: dict[str, object] = {
        "thread_id": str(thread_id),
        "order_id": str(order_id).upper() if order_id else None,
        "approved_amount_cents": int(approved_amount_cents),
        "order_state_hash": str(order_state_hash) if order_state_hash else None,
        "decision": str(decision) if decision else None,
        "actor_id": str(actor_id) if actor_id else None,
        "authority_policy_version": str(authority_policy_version)
        if authority_policy_version
        else None,
    }
    if first_approval_receipt_hash:
        payload["first_approval_receipt_hash"] = str(first_approval_receipt_hash)
    canonical = json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(canonical).hexdigest()


def build_approval_receipt_record(
    *,
    thread_id: str,
    order_id: str | None,
    approved_amount_cents: int,
    order_state_hash: str | None,
    decision: str,
    actor_id: str,
    authority_policy_version: str | None,
    first_approval_receipt_hash: str | None = None,
    stage: str = "stage_1",
) -> tuple[ToolCallRecord, str]:
    """Create a tool-written HITL approval receipt record bound to the payout payload digest."""
    digest = compute_approval_payload_hash(
        thread_id=thread_id,
        order_id=order_id,
        approved_amount_cents=approved_amount_cents,
        order_state_hash=order_state_hash,
        decision=decision,
        actor_id=actor_id,
        authority_policy_version=authority_policy_version,
        first_approval_receipt_hash=first_approval_receipt_hash,
    )
    receipt_key = f"rcpt_{digest[:20]}"
    data: dict[str, object] = {
        "thread_id": str(thread_id),
        "order_id": str(order_id).upper() if order_id else None,
        "approved_amount_cents": int(approved_amount_cents),
        "order_state_hash": str(order_state_hash) if order_state_hash else None,
        "decision": decision,
        "actor_id": actor_id,
        "authority_policy_version": authority_policy_version,
        "stage": stage,
        "payload_digest": digest,
    }
    if first_approval_receipt_hash:
        data["first_approval_receipt_hash"] = str(first_approval_receipt_hash)
    record = ToolCallRecord(
        tool_name="record_hitl_approval_receipt",
        input_summary=(
            f"stage={stage}, order={order_id or 'N/A'}, amount={format_cents(approved_amount_cents)}, "
            f"decision={decision}, actor={actor_id}"
        ),
        output_summary=(
            f"Approval receipt ({stage}) recorded for {format_cents(approved_amount_cents)} "
            f"(digest {digest[:12]})"
        ),
        data=data,
        idempotency_key=receipt_key,
        status="ok",
    )
    return record, digest


def build_compensation_record(
    *,
    thread_id: str,
    order_id: str | None,
    original_idempotency_key: str,
    original_amount_cents: int,
    reason: str,
    actor_id: str,
) -> ToolCallRecord:
    """Create an idempotent compensating ledger reversal record for a completed payout."""
    rev_key = f"rev_{original_idempotency_key}"
    return ToolCallRecord(
        tool_name="reverse_ledger_adjustment",
        input_summary=(
            f"order={order_id or 'N/A'}, reverse={format_cents(original_amount_cents)}, "
            f"orig_key={original_idempotency_key}, actor={actor_id}"
        ),
        output_summary=(
            f"Compensating reversal recorded for {format_cents(original_amount_cents)} "
            f"with key {rev_key}"
        ),
        data={
            "thread_id": str(thread_id),
            "order_id": order_id,
            "original_idempotency_key": original_idempotency_key,
            "reversed_amount_cents": int(original_amount_cents),
            "reversed_amount_formatted": format_cents(original_amount_cents),
            "reason": reason,
            "actor_id": actor_id,
            "idempotency_key": rev_key,
        },
        idempotency_key=rev_key,
        status="ok",
    )
