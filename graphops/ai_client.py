"""Optional schema-validated LLM synthesis with rate limits and deterministic fallback."""

from __future__ import annotations

import hashlib
import json

import httpx

from graphops.config import (
    RATE_LIMIT_BURST_MAX,
    RATE_LIMIT_BURST_WINDOW_SEC,
    RATE_LIMIT_DAILY_GLOBAL_MAX,
    RATE_LIMIT_DAILY_IP_MAX,
    RATE_LIMIT_DAILY_WINDOW_SEC,
    Settings,
    format_cents,
)
from graphops.state import LlmResponseResult
from graphops.store import GraphOpsStore


def _hash_ip(client_ip: str, salt: str) -> str:
    return hashlib.sha256(f"{salt}:{client_ip}".encode()).hexdigest()[:24]


def check_llm_rate_limits(
    store: GraphOpsStore,
    settings: Settings,
    client_ip: str,
) -> tuple[bool, str | None]:
    ip_hash = _hash_ip(client_ip or "local", settings.ip_salt)
    checks = [
        (f"burst:{ip_hash}", RATE_LIMIT_BURST_WINDOW_SEC, RATE_LIMIT_BURST_MAX, "burst"),
        (f"day:{ip_hash}", RATE_LIMIT_DAILY_WINDOW_SEC, RATE_LIMIT_DAILY_IP_MAX, "daily_ip"),
        ("day:global", RATE_LIMIT_DAILY_WINDOW_SEC, RATE_LIMIT_DAILY_GLOBAL_MAX, "daily_global"),
    ]
    for bucket, window_sec, max_req, label in checks:
        allowed, _, _ = store.consume_rate_limit(bucket, window_sec, max_req)
        if not allowed:
            return False, label
    return True, None


def _deterministic_response(state: dict) -> str:
    order_id = state.get("order_id") or "unspecified order"
    outcome = state.get("outcome") or "completed"
    clauses = state.get("retrieved_clauses") or []
    cited = ", ".join(c["policy_code"] for c in clauses[:3]) or "general policy guidance"
    requested = int(state.get("requested_amount_cents") or 0)
    approved = int(state.get("approved_amount_cents") or 0)
    reviewer = state.get("hitl_reviewer")
    note = state.get("hitl_note")

    if outcome == "auto_approved":
        return (
            f"Automated check passed for {order_id}. Refund of {format_cents(approved)} has been "
            f"recorded with idempotency protection under policy clauses {cited}. "
            "No manual intervention was required."
        )
    if outcome == "approved":
        suffix = f" Reviewer note: {note}" if note else ""
        return (
            f"Manual review completed by {reviewer or 'operations reviewer'} for {order_id}. "
            f"Approved payout of {format_cents(approved)} (requested {format_cents(requested)}) "
            f"under policy clauses {cited}.{suffix}"
        )
    if outcome == "modified":
        suffix = f" Reviewer note: {note}" if note else ""
        return (
            f"Manual review adjusted payout for {order_id}. Reviewer {reviewer or 'operations reviewer'} "
            f"modified the amount from {format_cents(requested)} to {format_cents(approved)} "
            f"under policy clauses {cited}.{suffix}"
        )
    if outcome == "rejected":
        suffix = f" Rationale: {note}" if note else ""
        return (
            f"Claim for {order_id} ({format_cents(requested)}) was rejected by "
            f"{reviewer or 'operations reviewer'} following policy review ({cited}). "
            f"No payout was issued.{suffix} Customers may appeal with supporting carrier documentation."
        )
    if outcome == "policy_info":
        top = clauses[0] if clauses else None
        summary = top["content"][:220] if top else "Consult the policy knowledge base for thresholds."
        return f"Policy summary ({cited}): {summary}"
    if outcome == "compensated":
        rev_cents = int(state.get("compensated_from_cents") or 0)
        comp_reason = state.get("compensation_reason") or "Post-execution adjustment reversal."
        comp_by = state.get("compensated_by") or "Finance Controller"
        return (
            f"Payout for {order_id} ({format_cents(rev_cents)}) was reversed by {comp_by}. "
            f"Net disbursed balance is now $0.00. Reason: {comp_reason}"
        )
    if outcome == "blocked_unverified_approval":
        return (
            f"Disbursement blocked at $0.00 for {order_id} because no matching tool-written "
            f"approval receipt verified against the target payout payload. Referenced clauses: {cited}."
        )
    if outcome == "loop_guard_escalated":
        return (
            f"Execution for {order_id} reached the graph step safety limit and transitioned to "
            "escalation_fallback. Manual operator review is required."
        )
    return (
        f"Workflow completed for {order_id} with outcome {outcome}. Referenced clauses: {cited}."
    )


def synthesize_final_response(
    state: dict,
    settings: Settings,
    store: GraphOpsStore,
    client_ip: str = "127.0.0.1",
) -> tuple[str, str, bool]:
    """Return (response_text, execution_mode, rate_limited)."""
    fallback = _deterministic_response(state)
    if not settings.has_llm_key:
        return fallback, "deterministic_fallback", False

    allowed, _ = check_llm_rate_limits(store, settings, client_ip)
    if not allowed:
        return fallback, "deterministic_fallback", True

    prompt = (
        "Write a concise factual customer-operations resolution summary (max 3 sentences, "
        "no em dashes, exact dollar amounts from input). Return JSON with keys "
        '{"final_response": string, "cited_codes": string[]}.\n\n'
        f"State snapshot:\n{json.dumps(
            {
                'order_id': state.get('order_id'),
                'outcome': state.get('outcome'),
                'requested_amount': format_cents(int(state.get('requested_amount_cents') or 0)),
                'approved_amount': format_cents(int(state.get('approved_amount_cents') or 0)),
                'reviewer': state.get('hitl_reviewer'),
                'note': state.get('hitl_note'),
                'clauses': [c.get('policy_code') for c in (state.get('retrieved_clauses') or [])[:3]],
            }
        )}"
    )

    try:
        if settings.gemini_api_key:
            url = (
                f"https://generativelanguage.googleapis.com/v1beta/models/"
                f"{settings.gemini_model}:generateContent"
            )
            resp = httpx.post(
                url,
                params={"key": settings.gemini_api_key},
                json={
                    "contents": [{"parts": [{"text": prompt}]}],
                    "generationConfig": {"responseMimeType": "application/json", "temperature": 0.1},
                },
                timeout=8.0,
            )
            resp.raise_for_status()
            raw_text = resp.json()["candidates"][0]["content"]["parts"][0]["text"]
            parsed = LlmResponseResult.model_validate_json(raw_text)
            return parsed.final_response.strip(), "llm_gemini", False

        if settings.openai_api_key:
            resp = httpx.post(
                "https://api.openai.com/v1/chat/completions",
                headers={"Authorization": f"Bearer {settings.openai_api_key}"},
                json={
                    "model": settings.openai_model,
                    "response_format": {"type": "json_object"},
                    "temperature": 0.1,
                    "messages": [{"role": "user", "content": prompt}],
                },
                timeout=8.0,
            )
            resp.raise_for_status()
            raw_text = resp.json()["choices"][0]["message"]["content"]
            parsed = LlmResponseResult.model_validate_json(raw_text)
            return parsed.final_response.strip(), "llm_openai", False
    except Exception:
        return fallback, "deterministic_fallback", False

    return fallback, "deterministic_fallback", False
