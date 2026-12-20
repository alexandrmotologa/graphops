"""Deterministic intent triage, entity parsing, order lookup, and financial guard tools."""

from __future__ import annotations

import hashlib
import re

from graphops.config import AUTO_APPROVAL_LIMIT_CENTS, ORDER_ID_RE, format_cents
from graphops.state import IntentType, OrderRecord, ToolCallRecord

_AMOUNT_RE = re.compile(r"\$\s*(\d{1,5}(?:\.\d{1,2})?)")
_USD_WORD_RE = re.compile(r"(\d{1,5}(?:\.\d{1,2})?)\s*(?:usd|dollars?)", re.IGNORECASE)
_CENTS_RE = re.compile(r"(\d{1,6})\s*cents", re.IGNORECASE)


def extract_order_id(text: str) -> str | None:
    match = ORDER_ID_RE.search(text)
    return match.group(0).upper() if match else None


def extract_amount_cents(text: str) -> int:
    match = _AMOUNT_RE.search(text) or _USD_WORD_RE.search(text)
    if match:
        raw = match.group(1)
        if "." in raw:
            dollars, frac = raw.split(".", 1)
            frac = (frac + "00")[:2]
            return int(dollars) * 100 + int(frac)
        return int(raw) * 100
    cents_match = _CENTS_RE.search(text)
    if cents_match:
        return int(cents_match.group(1))
    return 0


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


def evaluate_policy_guard(
    intent: IntentType,
    requested_amount_cents: int,
    order: OrderRecord | None,
    effective_tier: str | None,
    policy_window_days: int,
    top_cosine_score: float,
    policy_override_note: str | None = None,
) -> tuple[bool, float, list[str]]:
    """Deterministically evaluate whether a request requires HITL interrupt()."""
    reasons: list[str] = []
    risk = 0.08

    if intent == "escalation":
        reasons.append("Explicit escalation intent requires human review")
        risk += 0.45

    if intent == "general_policy" and requested_amount_cents == 0:
        return False, 0.05, []

    if requested_amount_cents > AUTO_APPROVAL_LIMIT_CENTS:
        reasons.append(
            f"Requested amount {format_cents(requested_amount_cents)} exceeds automatic ceiling {format_cents(AUTO_APPROVAL_LIMIT_CENTS)}"
        )
        risk += min(0.45, 0.25 + (requested_amount_cents / 50_000.0))

    if order is None:
        if requested_amount_cents > 0:
            reasons.append("No matching order record found in ledger")
            risk += 0.30
    else:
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
        if effective_tier == "vip" and requested_amount_cents > AUTO_APPROVAL_LIMIT_CENTS:
            reasons.append("VIP retention credit evaluation requested alongside high-value refund")
            risk += 0.15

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
