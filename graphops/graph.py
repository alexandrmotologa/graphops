"""LangGraph Supervisor StateGraph with interrupt() HITL gates, SSE streaming, and time-travel forks."""

from __future__ import annotations

import hashlib
import hmac
import json
import time
import uuid
from collections.abc import Iterator
from datetime import UTC, datetime
from typing import Any

from langchain_core.runnables import RunnableConfig
from langgraph.graph import END, START, StateGraph
from langgraph.types import Command, interrupt

from graphops.ai_client import synthesize_final_response
from graphops.authority import (
    AUTHORITY_POLICY_VERSION,
    CURRENT_SCHEMA_VERSION,
    ROLE_MAX_PAYOUT_CENTS,
    build_authority_eval_snapshot,
    compute_order_state_hash,
    compute_sla_status,
    evaluate_resume_authority,
    issue_scoped_resume_token,
    resolve_pause_routing,
    upcast_checkpoint_state,
    verify_scoped_resume_token,
)
from graphops.checkpointer import GraphOpsCheckpointSaver, compute_state_deltas
from graphops.config import (
    AUTO_APPROVAL_LIMIT_CENTS,
    FORK_PATCH_ALLOWED_FIELDS,
    MAX_GRAPH_STEPS,
    MAX_OVERRIDE_NOTE_CHARS,
    MAX_PAYOUT_CEILING_CENTS,
    MAX_USER_MESSAGE_CHARS,
    Settings,
    format_cents,
)
from graphops.rag import retrieve_policy_clauses
from graphops.state import (
    ActorType,
    AgentState,
    AuthMethodType,
    AuthorityRoleType,
    CheckpointView,
    CustomerTierType,
    HitlDecisionType,
    OrderRecord,
    SimulatePolicyImpactRequest,
    ThreadSummary,
    ToolCallRecord,
)
from graphops.store import GraphOpsStore
from graphops.tools import (
    build_approval_receipt_record,
    build_compensation_record,
    build_execution_record,
    classify_intent_deterministic,
    compute_approval_payload_hash,
    compute_idempotency_key,
    evaluate_policy_guard,
    extract_amount_cents,
    extract_order_id,
    has_negative_amount,
    resolve_effective_policy_bounds,
)
from graphops.webhook import send_escalation_webhook

GRAPH_NODES: list[dict[str, str]] = [
    {"id": "supervisor", "label": "Supervisor", "role": "Route intake and enforce step ceiling"},
    {"id": "triage", "label": "Triage", "role": "Extract intent, order ID, and cents"},
    {"id": "policy_rag", "label": "Policy RAG", "role": "Hybrid pgvector + tsvector RRF search"},
    {"id": "tool_lookup", "label": "Order Lookup", "role": "Read deterministic order ledger"},
    {"id": "action_guard", "label": "Action Guard", "role": "Evaluate financial and risk thresholds"},
    {"id": "hitl_pause", "label": "HITL Gate", "role": "LangGraph interrupt() approval pause"},
    {"id": "execute", "label": "Execute", "role": "Record idempotent ledger adjustment"},
    {"id": "reject_case", "label": "Reject", "role": "Record policy-cited denial"},
    {"id": "escalation_fallback", "label": "Loop Guard", "role": "Circuit breaker at MAX_GRAPH_STEPS"},
    {"id": "respond", "label": "Respond", "role": "Compile grounded resolution summary"},
]

GRAPH_EDGES: list[dict[str, str]] = [
    {"from": "START", "to": "supervisor", "label": "intake"},
    {"from": "supervisor", "to": "triage", "label": "plan"},
    {"from": "supervisor", "to": "escalation_fallback", "label": "steps >= 12"},
    {"from": "triage", "to": "policy_rag", "label": "clauses"},
    {"from": "policy_rag", "to": "tool_lookup", "label": "order"},
    {"from": "tool_lookup", "to": "action_guard", "label": "verify"},
    {"from": "action_guard", "to": "execute", "label": "auto ok"},
    {"from": "action_guard", "to": "hitl_pause", "label": "interrupt()"},
    {"from": "action_guard", "to": "respond", "label": "info only"},
    {"from": "hitl_pause", "to": "execute", "label": "approve/modify"},
    {"from": "hitl_pause", "to": "reject_case", "label": "reject"},
    {"from": "execute", "to": "respond", "label": "summary"},
    {"from": "reject_case", "to": "respond", "label": "denial"},
    {"from": "escalation_fallback", "to": "respond", "label": "fallback"},
    {"from": "respond", "to": "END", "label": "done"},
]


def compute_graph_topology_version(
    nodes: list[dict[str, str]],
    edges: list[dict[str, str]],
) -> str:
    """Compute a deterministic topology version hash over graph nodes and edges."""
    canonical = json.dumps(
        {"nodes": nodes, "edges": edges},
        sort_keys=True,
        separators=(",", ":"),
    ).encode("utf-8")
    digest = hashlib.sha256(canonical).hexdigest()[:12]
    return f"graph-v1-{digest}"


GRAPH_TOPOLOGY_VERSION = compute_graph_topology_version(GRAPH_NODES, GRAPH_EDGES)


def _append_node(state: AgentState, node_name: str) -> tuple[list[str], int]:
    visited = list(state.get("visited_nodes") or [])
    visited.append(node_name)
    return visited, int(state.get("step_count") or 0) + 1


def _new_thread_id() -> str:
    return f"thr_{uuid.uuid4().hex[:12]}"


def _extract_interrupt_dict(raw_interrupt: Any) -> dict[str, Any]:
    if hasattr(raw_interrupt, "value"):
        val = raw_interrupt.value
    elif isinstance(raw_interrupt, dict):
        val = raw_interrupt
    else:
        val = {"reason": str(raw_interrupt)}
    return val if isinstance(val, dict) else {"value": val}


class TokenAuthError(Exception):
    """Raised when a scoped single-use approval token fails signature, expiry, or scope validation."""


class GraphOpsEngine:
    """Orchestrates the compiled LangGraph StateGraph with persistence and SSE streaming."""

    def __init__(self, store: GraphOpsStore, settings: Settings) -> None:
        self.store = store
        self.settings = settings
        self.checkpointer = GraphOpsCheckpointSaver(store)
        self.graph = self._compile_graph()
        self._graph_builders: dict[str, Any] = {GRAPH_TOPOLOGY_VERSION: self.graph}

    def register_graph_version(self, version_id: str, compiled_graph: Any) -> None:
        """Register a compatible compiled graph builder for blue/green draining."""
        self._graph_builders[str(version_id)] = compiled_graph

    def _compile_graph(self):
        builder = StateGraph(AgentState)

        def supervisor_node(state: AgentState) -> dict[str, Any]:
            visited, step_count = _append_node(state, "supervisor")
            if step_count >= MAX_GRAPH_STEPS:
                return {
                    "step_count": step_count,
                    "visited_nodes": visited,
                    "last_node": "supervisor",
                    "next_node": "escalation_fallback",
                    "hitl_required": True,
                    "hitl_reason": f"Circuit breaker triggered at {MAX_GRAPH_STEPS} steps",
                }
            return {
                "step_count": step_count,
                "visited_nodes": visited,
                "last_node": "supervisor",
                "next_node": "triage",
            }

        def route_after_supervisor(state: AgentState) -> str:
            if state.get("next_node") == "escalation_fallback":
                return "escalation_fallback"
            return "triage"

        def triage_node(state: AgentState) -> dict[str, Any]:
            visited, step_count = _append_node(state, "triage")
            msg = str(state.get("user_message") or "")
            intent = classify_intent_deterministic(msg)
            extracted_order = state.get("order_id") or extract_order_id(msg)
            requested = state.get("requested_amount_cents")
            if requested is None or int(requested) == 0:
                requested = extract_amount_cents(msg)
            return {
                "step_count": step_count,
                "visited_nodes": visited,
                "last_node": "triage",
                "intent": intent,
                "order_id": extracted_order.upper() if extracted_order else None,
                "requested_amount_cents": max(0, int(requested or 0)),
                "next_node": "policy_rag",
            }

        def policy_rag_node(state: AgentState) -> dict[str, Any]:
            visited, step_count = _append_node(state, "policy_rag")
            workspace_id = str(state["workspace_id"])
            query_parts = [str(state.get("user_message") or "")]
            if state.get("intent"):
                query_parts.append(str(state["intent"]).replace("_", " "))
            if state.get("policy_override_note"):
                query_parts.append(str(state["policy_override_note"]))
            citations = retrieve_policy_clauses(
                self.store,
                workspace_id=workspace_id,
                query=" ".join(query_parts),
                limit=4,
            )
            return {
                "step_count": step_count,
                "visited_nodes": visited,
                "last_node": "policy_rag",
                "retrieved_clauses": [c.model_dump() for c in citations],
                "next_node": "tool_lookup",
            }

        def tool_lookup_node(state: AgentState) -> dict[str, Any]:
            visited, step_count = _append_node(state, "tool_lookup")
            workspace_id = str(state["workspace_id"])
            order_id = state.get("order_id")
            observations = list(state.get("tool_observations") or [])
            order_snapshot: dict[str, Any] | None = None
            requested = int(state.get("requested_amount_cents") or 0)

            if order_id:
                order = self.store.get_order(workspace_id, str(order_id))
                if order:
                    order_snapshot = order.model_dump()
                    if requested == 0 and state.get("intent") in {"refund", "billing_dispute"}:
                        requested = order.total_cents
                    rec = ToolCallRecord(
                        tool_name="lookup_order_ledger",
                        input_summary=f"order_id={order.order_id}",
                        output_summary=(
                            f"tier={order.customer_tier}, total={format_cents(order.total_cents)}, "
                            f"delivered={order.delivered_days_ago}d ago, prior_refunds_90d={order.prior_refunds_90d}"
                        ),
                        data=order_snapshot,
                        status="warning" if order.prior_refunds_90d > 0 or order.status != "delivered" else "ok",
                    )
                else:
                    rec = ToolCallRecord(
                        tool_name="lookup_order_ledger",
                        input_summary=f"order_id={order_id}",
                        output_summary=f"Order {order_id} was not found in ledger.",
                        data={"order_id": order_id, "found": False},
                        status="warning",
                    )
            else:
                rec = ToolCallRecord(
                    tool_name="lookup_order_ledger",
                    input_summary="order_id=NONE",
                    output_summary="No order identifier present in message; skipped ledger lookup.",
                    data={"found": False},
                    status="skipped",
                )
            observations.append(rec.model_dump())
            return {
                "step_count": step_count,
                "visited_nodes": visited,
                "last_node": "tool_lookup",
                "order_snapshot": order_snapshot,
                "order_state_hash": compute_order_state_hash(order_snapshot),
                "requested_amount_cents": max(0, requested),
                "tool_observations": observations,
                "next_node": "action_guard",
            }

        def action_guard_node(state: AgentState) -> dict[str, Any]:
            visited, step_count = _append_node(state, "action_guard")
            intent = state.get("intent") or "refund"
            requested = int(state.get("requested_amount_cents") or 0)
            snap = state.get("order_snapshot")
            order = OrderRecord(**snap) if isinstance(snap, dict) else None
            effective_tier = state.get("customer_tier_override") or (
                order.customer_tier if order else None
            )

            # Apply strictest relevant policy window and auto-approval limit across retrieved clauses
            clauses = state.get("retrieved_clauses") or []
            top_cosine = float(clauses[0].get("cosine_score", 0.0)) if clauses else 0.0
            override_note = state.get("policy_override_note")
            msg_text = str(state.get("user_message") or "")
            window_days, auto_limit_cents = resolve_effective_policy_bounds(
                intent=intent,
                user_message=msg_text,
                clauses=clauses,
                prior_refunds_90d=order.prior_refunds_90d if order else 0,
            )
            hitl_required, risk, reasons = evaluate_policy_guard(
                intent=intent,
                requested_amount_cents=requested,
                order=order,
                effective_tier=effective_tier,
                policy_window_days=window_days,
                top_cosine_score=top_cosine,
                auto_limit_cents=auto_limit_cents,
                policy_override_note=override_note,
                negative_amount_detected=has_negative_amount(msg_text),
            )

            if (
                intent == "general_policy"
                and requested == 0
                and not has_negative_amount(msg_text)
            ):
                next_node = "respond"
                outcome = "policy_info"
            elif hitl_required:
                next_node = "hitl_pause"
                outcome = None
            else:
                next_node = "execute"
                outcome = "auto_approved"

            routing_fields: dict[str, Any] = {
                "assigned_team": None,
                "required_authority_role": None,
                "sla_due_at": None,
                "escalation_target_team": None,
            }
            if hitl_required and next_node == "hitl_pause":
                routing = resolve_pause_routing(
                    effective_tier=effective_tier,
                    order_status=order.status if order else None,
                    prior_refunds_90d=order.prior_refunds_90d if order else 0,
                    requested_amount_cents=requested,
                    intent=intent,
                    delivered_days_ago=order.delivered_days_ago if order else None,
                    policy_window_days=window_days,
                    top_cosine_score=top_cosine,
                    negative_amount_detected=has_negative_amount(msg_text),
                )
                routing_fields = {
                    "assigned_team": routing["assigned_team"],
                    "required_authority_role": routing["required_authority_role"],
                    "sla_due_at": routing["sla_due_at"],
                    "escalation_target_team": routing["escalation_target_team"],
                }

            return {
                "step_count": step_count,
                "visited_nodes": visited,
                "last_node": "action_guard",
                "risk_score": risk,
                "risk_reasons": reasons,
                "hitl_required": hitl_required,
                "hitl_reason": "; ".join(reasons) if reasons else None,
                "effective_auto_limit_cents": auto_limit_cents,
                **routing_fields,
                "next_node": next_node,
                "outcome": outcome,
            }

        def route_after_guard(state: AgentState) -> str:
            nxt = state.get("next_node")
            if nxt == "hitl_pause":
                return "hitl_pause"
            if nxt == "respond":
                return "respond"
            return "execute"

        def hitl_pause_node(state: AgentState) -> dict[str, Any]:
            visited, step_count = _append_node(state, "hitl_pause")
            payload = {
                "thread_id": state.get("thread_id"),
                "order_id": state.get("order_id"),
                "intent": state.get("intent"),
                "requested_amount_cents": int(state.get("requested_amount_cents") or 0),
                "requested_amount_formatted": format_cents(
                    int(state.get("requested_amount_cents") or 0)
                ),
                "auto_limit_cents": AUTO_APPROVAL_LIMIT_CENTS,
                "risk_score": float(state.get("risk_score") or 0.0),
                "reasons": list(state.get("risk_reasons") or []),
                "summary": state.get("hitl_reason") or "Manual review required.",
                "cited_policies": [
                    c.get("policy_code") for c in (state.get("retrieved_clauses") or [])[:3]
                ],
                "order_snapshot": state.get("order_snapshot"),
                "order_state_hash": state.get("order_state_hash"),
                "graph_version": state.get("graph_version"),
                "assigned_team": state.get("assigned_team"),
                "required_authority_role": state.get("required_authority_role"),
                "sla_due_at": state.get("sla_due_at"),
                "escalation_target_team": state.get("escalation_target_team"),
            }

            # Real LangGraph interrupt() suspends graph execution and persists checkpoint
            # Note: outbound webhooks fire outside this node on __interrupt__ so resume never double-sends
            resume_val = interrupt(payload)
            decision_data = resume_val if isinstance(resume_val, dict) else {"decision": "rejected"}
            decision: HitlDecisionType = str(decision_data.get("decision") or "rejected")  # type: ignore[assignment]
            if decision not in ("approved", "rejected", "modified"):
                decision = "rejected"
            reviewer = str(decision_data.get("reviewer_name") or "Operations Reviewer")[:80]
            note = str(decision_data.get("reviewer_note") or "")[:500]
            actor_type = decision_data.get("actor_type") or "human_user"
            actor_id = decision_data.get("actor_id")
            authority_role = decision_data.get("authority_role")
            source_system = str(decision_data.get("source_system") or "studio_ui")[:40]
            auth_method = decision_data.get("auth_method") or "legacy_unverified"
            delegated_by = decision_data.get("delegated_by")
            resumed_at = str(decision_data.get("resumed_at") or datetime.now(UTC).isoformat())
            authority_policy_version = decision_data.get("authority_policy_version")
            role_cap_cents = decision_data.get("role_cap_cents")
            policy_eval_snapshot = decision_data.get("policy_eval_snapshot")
            resumed_via_graph_version = decision_data.get("resumed_via_graph_version")
            consumed_jti = decision_data.get("consumed_jti")
            requested = int(state.get("requested_amount_cents") or 0)
            approved = requested
            if decision == "modified":
                mod = decision_data.get("modified_amount_cents")
                approved = max(0, min(int(mod if mod is not None else requested), MAX_PAYOUT_CEILING_CENTS))
            elif decision == "rejected":
                approved = 0

            observations = list(state.get("tool_observations") or [])
            receipt_digest: str | None = None
            resolved_actor_id = str(actor_id)[:80] if actor_id else reviewer
            if decision in ("approved", "modified"):
                receipt_rec, receipt_digest = build_approval_receipt_record(
                    thread_id=str(state.get("thread_id") or ""),
                    order_id=state.get("order_id"),
                    approved_amount_cents=approved,
                    order_state_hash=state.get("order_state_hash"),
                    decision=decision,
                    actor_id=resolved_actor_id,
                    authority_policy_version=str(authority_policy_version)
                    if authority_policy_version
                    else None,
                )
                observations.append(receipt_rec.model_dump())

            return {
                "step_count": step_count,
                "visited_nodes": visited,
                "last_node": "hitl_pause",
                "hitl_decision": decision,
                "hitl_reviewer": reviewer,
                "hitl_note": note,
                "hitl_actor_type": actor_type,
                "hitl_actor_id": str(actor_id)[:80] if actor_id else None,
                "hitl_authority_role": authority_role,
                "hitl_source_system": source_system,
                "hitl_auth_method": auth_method,
                "hitl_delegated_by": str(delegated_by)[:80] if delegated_by else None,
                "hitl_resumed_at": resumed_at,
                "hitl_approval_payload_hash": receipt_digest,
                "authority_policy_version": str(authority_policy_version)
                if authority_policy_version
                else None,
                "hitl_role_cap_cents": int(role_cap_cents) if role_cap_cents is not None else None,
                "hitl_policy_eval_snapshot": dict(policy_eval_snapshot)
                if isinstance(policy_eval_snapshot, dict)
                else None,
                "resumed_via_graph_version": str(resumed_via_graph_version)
                if resumed_via_graph_version
                else None,
                "hitl_consumed_jti": str(consumed_jti)[:80] if consumed_jti else None,
                "tool_observations": observations,
                "approved_amount_cents": approved,
                "next_node": "reject_case" if decision == "rejected" else "execute",
                "outcome": decision,
            }

        def route_after_hitl(state: AgentState) -> str:
            return "reject_case" if state.get("hitl_decision") == "rejected" else "execute"

        def execute_node(state: AgentState) -> dict[str, Any]:
            visited, step_count = _append_node(state, "execute")
            observations = list(state.get("tool_observations") or [])
            hitl_decision = state.get("hitl_decision")
            amount = int(
                state.get("approved_amount_cents")
                if hitl_decision in ("approved", "modified")
                else state.get("requested_amount_cents") or 0
            )
            mode = hitl_decision or "auto_approved"

            # Fail-closed verification gate before any ledger disbursement
            verified = False
            fail_reason = "Unverified approval state."
            if mode in ("approved", "modified") or hitl_decision is not None:
                if hitl_decision not in ("approved", "modified"):
                    fail_reason = f"Invalid HITL decision '{hitl_decision}' reached execute_node."
                else:
                    expected_digest = compute_approval_payload_hash(
                        thread_id=str(state.get("thread_id") or ""),
                        order_id=state.get("order_id"),
                        approved_amount_cents=amount,
                        order_state_hash=state.get("order_state_hash"),
                        decision=hitl_decision,
                        actor_id=state.get("hitl_actor_id") or state.get("hitl_reviewer"),
                        authority_policy_version=state.get("authority_policy_version"),
                    )
                    state_digest = str(state.get("hitl_approval_payload_hash") or "")
                    state_digest_ok = bool(state_digest) and hmac.compare_digest(
                        state_digest, expected_digest
                    )
                    receipt_ok = any(
                        isinstance(obs, dict)
                        and obs.get("tool_name") == "record_hitl_approval_receipt"
                        and obs.get("status") == "ok"
                        and isinstance(obs.get("data"), dict)
                        and hmac.compare_digest(
                            str(obs["data"].get("payload_digest") or ""),
                            expected_digest,
                        )
                        for obs in observations
                    )
                    if state_digest_ok and receipt_ok:
                        verified = True
                    else:
                        fail_reason = (
                            "Missing or mismatched record_hitl_approval_receipt digest "
                            "for target payout payload."
                        )
            else:
                effective_limit = int(
                    state["effective_auto_limit_cents"]
                    if state.get("effective_auto_limit_cents") is not None
                    else AUTO_APPROVAL_LIMIT_CENTS
                )
                if state.get("hitl_required") is False and 0 <= amount <= effective_limit:
                    verified = True
                else:
                    fail_reason = (
                        f"Auto-approved payout ({format_cents(amount)}) violated policy guard "
                        f"(hitl_required={state.get('hitl_required')}, limit={format_cents(effective_limit)})."
                    )

            if not verified:
                observations.append(
                    ToolCallRecord(
                        tool_name="verify_approval_receipt",
                        input_summary=(
                            f"order={state.get('order_id') or 'N/A'}, "
                            f"attempted={format_cents(amount)}, mode={mode}"
                        ),
                        output_summary=f"Execution blocked (fail-closed): {fail_reason}",
                        data={
                            "order_id": state.get("order_id"),
                            "attempted_amount_cents": amount,
                            "mode": mode,
                            "reason": fail_reason,
                        },
                        status="blocked",
                    ).model_dump()
                )
                return {
                    "step_count": step_count,
                    "visited_nodes": visited,
                    "last_node": "execute",
                    "approved_amount_cents": 0,
                    "tool_observations": observations,
                    "outcome": "blocked_unverified_approval",
                    "next_node": "respond",
                }

            rec = build_execution_record(
                thread_id=str(state.get("thread_id") or ""),
                order_id=state.get("order_id"),
                amount_cents=amount,
                mode=mode,
            )
            # Idempotency check prevents duplicate ledger entries on replay
            existing_keys = {obs.get("idempotency_key") for obs in observations if obs.get("idempotency_key")}
            if rec.idempotency_key not in existing_keys:
                observations.append(rec.model_dump())

            return {
                "step_count": step_count,
                "visited_nodes": visited,
                "last_node": "execute",
                "approved_amount_cents": amount,
                "tool_observations": observations,
                "outcome": mode,
                "next_node": "respond",
            }

        def reject_case_node(state: AgentState) -> dict[str, Any]:
            visited, step_count = _append_node(state, "reject_case")
            observations = list(state.get("tool_observations") or [])
            observations.append(
                ToolCallRecord(
                    tool_name="record_claim_denial",
                    input_summary=f"order={state.get('order_id') or 'N/A'}, reviewer={state.get('hitl_reviewer') or 'N/A'}",
                    output_summary="Claim rejected; zero funds disbursed.",
                    data={"approved_amount_cents": 0, "reason": state.get("hitl_note") or ""},
                    status="blocked",
                ).model_dump()
            )
            return {
                "step_count": step_count,
                "visited_nodes": visited,
                "last_node": "reject_case",
                "approved_amount_cents": 0,
                "tool_observations": observations,
                "outcome": "rejected",
                "next_node": "respond",
            }

        def escalation_fallback_node(state: AgentState) -> dict[str, Any]:
            visited, step_count = _append_node(state, "escalation_fallback")
            return {
                "step_count": step_count,
                "visited_nodes": visited,
                "last_node": "escalation_fallback",
                "outcome": "loop_guard_escalated",
                "hitl_required": True,
                "next_node": "respond",
            }

        def respond_node(state: AgentState, config: RunnableConfig) -> dict[str, Any]:
            visited, step_count = _append_node(state, "respond")
            configurable = (config or {}).get("configurable") or {}
            client_ip = str(configurable.get("client_ip") or "127.0.0.1")
            response_text, exec_mode, rate_limited = synthesize_final_response(
                state=dict(state),
                settings=self.settings,
                store=self.store,
                client_ip=client_ip,
            )
            return {
                "step_count": step_count,
                "visited_nodes": visited,
                "last_node": "respond",
                "final_response": response_text,
                "execution_mode": exec_mode,
                "rate_limited": rate_limited,
                "next_node": "END",
            }

        builder.add_node("supervisor", supervisor_node)
        builder.add_node("triage", triage_node)
        builder.add_node("policy_rag", policy_rag_node)
        builder.add_node("tool_lookup", tool_lookup_node)
        builder.add_node("action_guard", action_guard_node)
        builder.add_node("hitl_pause", hitl_pause_node)
        builder.add_node("execute", execute_node)
        builder.add_node("reject_case", reject_case_node)
        builder.add_node("escalation_fallback", escalation_fallback_node)
        builder.add_node("respond", respond_node)

        builder.add_edge(START, "supervisor")
        builder.add_conditional_edges(
            "supervisor",
            route_after_supervisor,
            {"triage": "triage", "escalation_fallback": "escalation_fallback"},
        )
        builder.add_edge("triage", "policy_rag")
        builder.add_edge("policy_rag", "tool_lookup")
        builder.add_edge("tool_lookup", "action_guard")
        builder.add_conditional_edges(
            "action_guard",
            route_after_guard,
            {"execute": "execute", "hitl_pause": "hitl_pause", "respond": "respond"},
        )
        builder.add_conditional_edges(
            "hitl_pause",
            route_after_hitl,
            {"execute": "execute", "reject_case": "reject_case"},
        )
        builder.add_edge("execute", "respond")
        builder.add_edge("reject_case", "respond")
        builder.add_edge("escalation_fallback", "respond")
        builder.add_edge("respond", END)

        return builder.compile(checkpointer=self.checkpointer)

    def _config(
        self, workspace_id: str, thread_id: str, client_ip: str = "127.0.0.1"
    ) -> RunnableConfig:
        return {
            "configurable": {
                "workspace_id": workspace_id,
                "thread_id": thread_id,
                "checkpoint_ns": "",
                "client_ip": client_ip,
            }
        }

    def _sync_thread_metadata(
        self,
        workspace_id: str,
        thread_id: str,
        title: str,
        initial_message: str,
        scenario_key: str | None = None,
        parent_thread_id: str | None = None,
        parent_checkpoint_id: str | None = None,
        fork_from_node: str | None = None,
        pending_interrupt: dict[str, Any] | None = None,
        status_override: str | None = None,
    ) -> ThreadSummary:
        rows = self.store.list_checkpoints(workspace_id, thread_id, "", limit=200)
        latest_state = rows[-1]["state_json"] if rows else {}
        current_node = rows[-1]["node_name"] if rows else "__start__"
        step_count = int(latest_state.get("step_count") or len(rows))
        outcome = latest_state.get("outcome")
        final_response = latest_state.get("final_response")
        exec_mode = str(latest_state.get("execution_mode") or "deterministic_fallback")

        if status_override:
            status = status_override
        elif pending_interrupt is not None:
            status = "interrupted"
            current_node = "hitl_pause"
        elif final_response:
            status = "completed"
        else:
            status = "running"

        summary = ThreadSummary(
            thread_id=thread_id,
            title=title[:120],
            scenario_key=scenario_key,
            status=status,  # type: ignore[arg-type]
            outcome=outcome,
            current_node=current_node,
            step_count=step_count,
            parent_thread_id=parent_thread_id,
            parent_checkpoint_id=parent_checkpoint_id,
            fork_from_node=fork_from_node,
            initial_message=initial_message[:MAX_USER_MESSAGE_CHARS],
            order_id=latest_state.get("order_id"),
            execution_mode=exec_mode,
            final_response=final_response,
        )
        self.store.upsert_thread(workspace_id, summary)
        return self.store.get_thread(workspace_id, thread_id) or summary

    def _stamp_last_checkpoint(
        self,
        workspace_id: str,
        thread_id: str,
        duration_ms: int,
        pending_interrupt: dict[str, Any] | None = None,
        node_name_override: str | None = None,
    ) -> dict[str, Any] | None:
        rows = self.store.list_checkpoints(workspace_id, thread_id, "", limit=200)
        if not rows:
            return None
        last = rows[-1]
        self.store.put_checkpoint(
            workspace_id=workspace_id,
            thread_id=thread_id,
            checkpoint_ns=str(last.get("checkpoint_ns") or ""),
            checkpoint_id=str(last["checkpoint_id"]),
            parent_checkpoint_id=last.get("parent_checkpoint_id"),
            node_name=node_name_override or str(last["node_name"]),
            step_index=int(last["step_index"]),
            checkpoint_type=str(last["checkpoint_type"]),
            checkpoint_b64=str(last["checkpoint_b64"]),
            metadata_type=str(last["metadata_type"]),
            metadata_b64=str(last["metadata_b64"]),
            state_json=dict(last.get("state_json") or {}),
            pending_interrupt=pending_interrupt,
            duration_ms=max(0, int(duration_ms)),
        )
        return last

    def _stream_graph_execution(
        self,
        workspace_id: str,
        thread_id: str,
        graph_input: Any,
        title: str,
        initial_message: str,
        scenario_key: str | None = None,
        parent_thread_id: str | None = None,
        parent_checkpoint_id: str | None = None,
        fork_from_node: str | None = None,
        client_ip: str = "127.0.0.1",
        compiled_graph: Any = None,
    ) -> Iterator[dict[str, Any]]:
        cfg = self._config(workspace_id, thread_id, client_ip=client_ip)
        pending_interrupt: dict[str, Any] | None = None
        t_node = time.perf_counter()
        active_graph = compiled_graph if compiled_graph is not None else self.graph

        for update in active_graph.stream(graph_input, cfg, stream_mode="updates"):
            elapsed_ms = max(1, int((time.perf_counter() - t_node) * 1000))
            if "__interrupt__" in update:
                raw_list = update["__interrupt__"]
                if raw_list:
                    pending_interrupt = _extract_interrupt_dict(raw_list[0])
                    if self.settings.webhook_url:
                        send_escalation_webhook(
                            self.settings.webhook_url,
                            self.settings.webhook_hmac_secret,
                            {"event": "graphops.hitl_interrupt", "payload": pending_interrupt},
                        )
                last_cp = self._stamp_last_checkpoint(
                    workspace_id,
                    thread_id,
                    duration_ms=elapsed_ms,
                    pending_interrupt=pending_interrupt,
                    node_name_override=None,
                )
                yield {
                    "event": "interrupt",
                    "data": {
                        "thread_id": thread_id,
                        "node": "hitl_pause",
                        "checkpoint_id": last_cp["checkpoint_id"] if last_cp else None,
                        "duration_ms": elapsed_ms,
                        "interrupt": pending_interrupt,
                    },
                }
                t_node = time.perf_counter()
                continue

            for node_name, delta in update.items():
                if not isinstance(delta, dict):
                    delta = {}
                last_cp = self._stamp_last_checkpoint(
                    workspace_id,
                    thread_id,
                    duration_ms=elapsed_ms,
                    pending_interrupt=None,
                    node_name_override=None,
                )
                yield {
                    "event": "node_complete",
                    "data": {
                        "thread_id": thread_id,
                        "node": node_name,
                        "checkpoint_id": last_cp["checkpoint_id"] if last_cp else None,
                        "duration_ms": elapsed_ms,
                        "step_count": delta.get("step_count"),
                        "intent": delta.get("intent"),
                        "order_id": delta.get("order_id"),
                        "requested_amount_cents": delta.get("requested_amount_cents"),
                        "approved_amount_cents": delta.get("approved_amount_cents"),
                        "risk_score": delta.get("risk_score"),
                        "risk_reasons": delta.get("risk_reasons"),
                        "outcome": delta.get("outcome"),
                        "next_node": delta.get("next_node"),
                    },
                }
                if node_name == "policy_rag" and delta.get("retrieved_clauses"):
                    yield {
                        "event": "rag_hits",
                        "data": {
                            "thread_id": thread_id,
                            "clauses": delta["retrieved_clauses"],
                        },
                    }
                if node_name in ("tool_lookup", "execute", "reject_case") and delta.get("tool_observations"):
                    yield {
                        "event": "tool_result",
                        "data": {
                            "thread_id": thread_id,
                            "observations": delta["tool_observations"],
                        },
                    }
                t_node = time.perf_counter()

        summary = self._sync_thread_metadata(
            workspace_id=workspace_id,
            thread_id=thread_id,
            title=title,
            initial_message=initial_message,
            scenario_key=scenario_key,
            parent_thread_id=parent_thread_id,
            parent_checkpoint_id=parent_checkpoint_id,
            fork_from_node=fork_from_node,
            pending_interrupt=pending_interrupt,
        )
        checkpoints = self.get_checkpoint_views(workspace_id, thread_id)
        yield {
            "event": "final",
            "data": {
                "thread": summary.model_dump(),
                "pending_interrupt": pending_interrupt,
                "checkpoints": [cp.model_dump() for cp in checkpoints],
            },
        }

    def start_thread_stream(
        self,
        workspace_id: str,
        message: str,
        title: str | None = None,
        scenario_key: str | None = None,
        order_id: str | None = None,
        requested_amount_cents: int | None = None,
        client_ip: str = "127.0.0.1",
    ) -> Iterator[dict[str, Any]]:
        self.store.ensure_workspace(workspace_id)
        thread_id = _new_thread_id()
        resolved_title = (title or message[:64]).strip()
        initial_state: AgentState = {
            "schema_version": CURRENT_SCHEMA_VERSION,
            "graph_version": GRAPH_TOPOLOGY_VERSION,
            "thread_id": thread_id,
            "workspace_id": workspace_id,
            "user_message": message,
            "order_id": order_id.upper() if order_id else None,
            "requested_amount_cents": int(requested_amount_cents or 0),
            "approved_amount_cents": 0,
            "retrieved_clauses": [],
            "tool_observations": [],
            "risk_score": 0.0,
            "risk_reasons": [],
            "hitl_required": False,
            "step_count": 0,
            "visited_nodes": [],
            "execution_mode": "deterministic_fallback",
            "rate_limited": False,
        }
        placeholder = ThreadSummary(
            thread_id=thread_id,
            title=resolved_title,
            scenario_key=scenario_key,
            status="running",
            current_node="supervisor",
            step_count=0,
            initial_message=message,
            order_id=initial_state["order_id"],
        )
        self.store.upsert_thread(workspace_id, placeholder)
        yield {
            "event": "thread_created",
            "data": {"thread_id": thread_id, "title": resolved_title, "status": "running"},
        }
        yield from self._stream_graph_execution(
            workspace_id=workspace_id,
            thread_id=thread_id,
            graph_input=initial_state,
            title=resolved_title,
            initial_message=message,
            scenario_key=scenario_key,
            client_ip=client_ip,
        )

    def resume_thread_stream(
        self,
        workspace_id: str,
        thread_id: str,
        decision: HitlDecisionType,
        reviewer_name: str,
        reviewer_note: str = "",
        modified_amount_cents: int | None = None,
        expected_checkpoint_id: str | None = None,
        client_ip: str = "127.0.0.1",
        *,
        actor_type: ActorType = "human_user",
        actor_id: str | None = None,
        authority_role: AuthorityRoleType | None = None,
        source_system: str = "studio_ui",
        auth_method: AuthMethodType | None = None,
        delegated_by: str | None = None,
        consumed_jti: str | None = None,
    ) -> Iterator[dict[str, Any]]:
        self.store.ensure_workspace(workspace_id)
        thread = self.store.get_thread(workspace_id, thread_id)
        if not thread:
            raise LookupError("Thread not found.")
        if thread.status != "interrupted":
            raise RuntimeError(f"Thread is in status '{thread.status}' and cannot be resumed.")

        rows = self.store.list_checkpoints(workspace_id, thread_id, "", limit=200)
        if not rows:
            raise RuntimeError("Thread has no persisted checkpoints.")
        head_cp = rows[-1]
        if expected_checkpoint_id and head_cp["checkpoint_id"] != expected_checkpoint_id:
            raise RuntimeError("Checkpoint mismatch: thread head has already advanced.")

        state_json = upcast_checkpoint_state(head_cp.get("state_json") or {})
        paused_graph_version = state_json.get("graph_version")
        if not paused_graph_version or paused_graph_version == GRAPH_TOPOLOGY_VERSION:
            target_graph = self.graph
            resumed_via = paused_graph_version or GRAPH_TOPOLOGY_VERSION
        else:
            target_graph = self._graph_builders.get(str(paused_graph_version))
            if target_graph is None:
                raise RuntimeError(
                    f"Workflow topology changed ({paused_graph_version} -> {GRAPH_TOPOLOGY_VERSION}) "
                    "while thread was paused. Fork from an upstream checkpoint to replay on the active graph."
                )
            resumed_via = str(paused_graph_version)

        requested = int(state_json.get("requested_amount_cents") or 0)
        order_snap = state_json.get("order_snapshot") or {}
        order_total = int(order_snap.get("total_cents") or 0)
        max_allowed = min(max(int(requested * 1.5), order_total, AUTO_APPROVAL_LIMIT_CENTS), MAX_PAYOUT_CEILING_CENTS)

        if decision == "modified":
            if modified_amount_cents is None:
                raise ValueError("modified_amount_cents is required when decision is 'modified'.")
            if modified_amount_cents < 0 or modified_amount_cents > max_allowed:
                raise ValueError(
                    f"Modified amount must be between $0.00 and {format_cents(max_allowed)}."
                )

        # Order drift freshness guard: block stale payouts if underlying ledger mutated while paused
        stored_order_hash = state_json.get("order_state_hash")
        order_id = state_json.get("order_id")
        if decision in ("approved", "modified") and stored_order_hash and stored_order_hash != "none" and order_id:
            live_order = self.store.get_order(workspace_id, str(order_id))
            live_hash = compute_order_state_hash(live_order)
            if live_hash != stored_order_hash:
                raise RuntimeError(
                    f"Order {order_id} changed while paused (live state drift detected). "
                    "Fork from tool_lookup to re-triage or reject this claim."
                )

        # Pre-check authority before transitioning status or resuming the checkpoint
        effective_tier = state_json.get("customer_tier_override") or order_snap.get("customer_tier")
        if authority_role is None:
            if self.settings.require_resume_auth:
                raise PermissionError("Verified authority_role is required when resume auth is enforced.")
            effective_role: AuthorityRoleType = "finance_controller"
            effective_auth_method: AuthMethodType = auth_method or "legacy_unverified"
        else:
            effective_role = authority_role
            effective_auth_method = auth_method or "studio_role_selector"
            allowed, denial_reason = evaluate_resume_authority(
                decision=decision,
                actor_type=actor_type,
                authority_role=effective_role,
                requested_amount_cents=requested,
                modified_amount_cents=modified_amount_cents,
                effective_tier=effective_tier,
                order_status=order_snap.get("status"),
                prior_refunds_90d=int(order_snap.get("prior_refunds_90d") or 0),
                intent=state_json.get("intent"),
                required_authority_role=state_json.get("required_authority_role"),
                assigned_team=state_json.get("assigned_team"),
            )
            if not allowed:
                raise PermissionError(denial_reason or "Authority denied for this resume request.")

        eval_snapshot = build_authority_eval_snapshot(
            decision=decision,
            authority_role=effective_role,
            requested_amount_cents=requested,
            modified_amount_cents=modified_amount_cents,
            effective_tier=effective_tier,
            order_status=order_snap.get("status"),
            prior_refunds_90d=int(order_snap.get("prior_refunds_90d") or 0),
            required_authority_role=state_json.get("required_authority_role"),
            assigned_team=state_json.get("assigned_team"),
        )

        # Mark thread running before invoking Command(resume=...) to reduce double-resume race window
        running_thread = thread.model_copy(update={"status": "running"})
        self.store.upsert_thread(workspace_id, running_thread)

        yield {
            "event": "thread_resuming",
            "data": {
                "thread_id": thread_id,
                "decision": decision,
                "reviewer_name": reviewer_name,
                "authority_role": effective_role,
                "authority_policy_version": AUTHORITY_POLICY_VERSION,
                "role_cap_cents": ROLE_MAX_PAYOUT_CENTS[effective_role],
                "actor_type": actor_type,
                "source_system": source_system,
                "auth_method": effective_auth_method,
            },
        }
        resume_payload = {
            "decision": decision,
            "reviewer_name": reviewer_name,
            "reviewer_note": reviewer_note,
            "modified_amount_cents": modified_amount_cents,
            "actor_type": actor_type,
            "actor_id": actor_id or reviewer_name,
            "authority_role": effective_role,
            "source_system": source_system,
            "auth_method": effective_auth_method,
            "delegated_by": delegated_by,
            "resumed_at": datetime.now(UTC).isoformat(),
            "authority_policy_version": AUTHORITY_POLICY_VERSION,
            "role_cap_cents": ROLE_MAX_PAYOUT_CENTS[effective_role],
            "policy_eval_snapshot": eval_snapshot,
            "resumed_via_graph_version": resumed_via,
            "consumed_jti": consumed_jti,
        }
        try:
            yield from self._stream_graph_execution(
                workspace_id=workspace_id,
                thread_id=thread_id,
                graph_input=Command(resume=resume_payload),
                title=thread.title,
                initial_message=thread.initial_message,
                scenario_key=thread.scenario_key,
                parent_thread_id=thread.parent_thread_id,
                parent_checkpoint_id=thread.parent_checkpoint_id,
                fork_from_node=thread.fork_from_node,
                client_ip=client_ip,
                compiled_graph=target_graph,
            )
        except Exception:
            # Restore interrupted status so operators can retry after a transient failure
            reverted = thread.model_copy(update={"status": "interrupted"})
            self.store.upsert_thread(workspace_id, reverted)
            raise

    def fork_thread(
        self,
        workspace_id: str,
        source_thread_id: str,
        checkpoint_id: str,
        patch: dict[str, Any] | None = None,
        title: str | None = None,
        client_ip: str = "127.0.0.1",
    ) -> dict[str, Any]:
        self.store.ensure_workspace(workspace_id)
        source_thread = self.store.get_thread(workspace_id, source_thread_id)
        if not source_thread:
            raise LookupError("Source thread not found.")

        rows = self.store.list_checkpoints(workspace_id, source_thread_id, "", limit=200)
        target_idx = -1
        for idx, row in enumerate(rows):
            if row["checkpoint_id"] == checkpoint_id:
                target_idx = idx
                break
        if target_idx < 0:
            raise LookupError("Checkpoint not found on source thread.")

        clean_patch: dict[str, Any] = {}
        for key, value in (patch or {}).items():
            if key not in FORK_PATCH_ALLOWED_FIELDS:
                raise ValueError(f"Field '{key}' cannot be patched during time-travel forking.")
            if value is None or value == "":
                continue
            if key == "user_message":
                clean_patch[key] = str(value).strip()[:MAX_USER_MESSAGE_CHARS]
            elif key == "order_id":
                clean_patch[key] = str(value).strip().upper()[:24]
            elif key == "requested_amount_cents":
                amt = int(value)
                if amt < 0 or amt > MAX_PAYOUT_CEILING_CENTS:
                    raise ValueError("requested_amount_cents out of allowed bounds.")
                clean_patch[key] = amt
            elif key == "customer_tier_override":
                tier = str(value).strip().lower()
                if tier not in ("standard", "plus", "vip", "enterprise"):
                    raise ValueError("customer_tier_override must be standard, plus, vip, or enterprise.")
                tier_val: CustomerTierType = tier  # type: ignore[assignment]
                clean_patch[key] = tier_val
            elif key == "policy_override_note":
                clean_patch[key] = str(value).strip()[:MAX_OVERRIDE_NOTE_CHARS]

        target_row = rows[target_idx]
        fork_from_node = str(target_row["node_name"])
        new_thread_id = _new_thread_id()
        fork_title = (title or f"Fork: {source_thread.title[:48]}").strip()

        # Clone checkpoint lineage 0..target_idx into the new immutable thread
        cloned_prefix = rows[: target_idx + 1]
        for row in cloned_prefix:
            self.store.put_checkpoint(
                workspace_id=workspace_id,
                thread_id=new_thread_id,
                checkpoint_ns=str(row.get("checkpoint_ns") or ""),
                checkpoint_id=str(row["checkpoint_id"]),
                parent_checkpoint_id=row.get("parent_checkpoint_id"),
                node_name=str(row["node_name"]),
                step_index=int(row["step_index"]),
                checkpoint_type=str(row["checkpoint_type"]),
                checkpoint_b64=str(row["checkpoint_b64"]),
                metadata_type=str(row["metadata_type"]),
                metadata_b64=str(row["metadata_b64"]),
                state_json=upcast_checkpoint_state(row.get("state_json") or {}),
                pending_interrupt=None,
                duration_ms=int(row.get("duration_ms") or 0),
            )
            for w in self.store.list_writes(
                workspace_id, source_thread_id, str(row.get("checkpoint_ns") or ""), str(row["checkpoint_id"])
            ):
                self.store.put_write(
                    workspace_id=workspace_id,
                    thread_id=new_thread_id,
                    checkpoint_ns=str(row.get("checkpoint_ns") or ""),
                    checkpoint_id=str(row["checkpoint_id"]),
                    task_id=str(w["task_id"]),
                    idx=int(w["idx"]),
                    channel=str(w["channel"]),
                    value_type=str(w["value_type"]),
                    value_b64=str(w["value_b64"]),
                    task_path=str(w.get("task_path") or ""),
                )

        # Pick the safe upstream node so downstream policy/lookup/guard nodes re-evaluate patched fields
        target_state = upcast_checkpoint_state(target_row.get("state_json") or {})
        execution_tool_names = {
            "issue_ledger_adjustment",
            "reverse_ledger_adjustment",
            "record_claim_denial",
            "record_hitl_approval_receipt",
            "verify_approval_receipt",
        }
        update_values: dict[str, Any] = {
            "schema_version": CURRENT_SCHEMA_VERSION,
            "graph_version": GRAPH_TOPOLOGY_VERSION,
            "thread_id": new_thread_id,
            "workspace_id": workspace_id,
            "approved_amount_cents": 0,
            "effective_auto_limit_cents": None,
            "hitl_decision": None,
            "hitl_reviewer": None,
            "hitl_note": None,
            "hitl_actor_type": None,
            "hitl_actor_id": None,
            "hitl_authority_role": None,
            "hitl_source_system": None,
            "hitl_auth_method": None,
            "hitl_delegated_by": None,
            "hitl_resumed_at": None,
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
            "assigned_team": None,
            "required_authority_role": None,
            "sla_due_at": None,
            "escalation_target_team": None,
            "final_response": None,
            "outcome": None,
            **clean_patch,
        }
        if "user_message" in clean_patch or fork_from_node in ("__start__", "initial_state", "supervisor"):
            as_node = "supervisor"
            update_values["order_snapshot"] = None
            update_values["order_state_hash"] = None
            update_values["tool_observations"] = []
            if "user_message" in clean_patch:
                if "order_id" not in clean_patch:
                    update_values["order_id"] = None
                if "requested_amount_cents" not in clean_patch:
                    update_values["requested_amount_cents"] = 0
        elif "order_id" in clean_patch:
            # Always re-run tool_lookup when order_id changes so stale snapshots are never reused
            as_node = "policy_rag"
            update_values["order_snapshot"] = None
            update_values["order_state_hash"] = None
            update_values["tool_observations"] = []
        elif fork_from_node in ("triage", "policy_rag"):
            as_node = fork_from_node
            update_values["order_state_hash"] = None
            update_values["tool_observations"] = []
        else:
            as_node = "tool_lookup"
            update_values["tool_observations"] = [
                obs
                for obs in (target_state.get("tool_observations") or [])
                if isinstance(obs, dict) and obs.get("tool_name") not in execution_tool_names
            ]

        fork_cfg = self._config(workspace_id, new_thread_id)
        # Persist branch header before executing forward
        self.store.upsert_thread(
            workspace_id,
            ThreadSummary(
                thread_id=new_thread_id,
                title=fork_title,
                scenario_key=source_thread.scenario_key,
                status="running",
                current_node=fork_from_node,
                step_count=int(target_row["step_index"]),
                parent_thread_id=source_thread_id,
                parent_checkpoint_id=checkpoint_id,
                fork_from_node=fork_from_node,
                initial_message=str(clean_patch.get("user_message") or source_thread.initial_message),
                order_id=clean_patch.get("order_id") or source_thread.order_id,
            ),
        )

        self.graph.update_state(fork_cfg, update_values, as_node=as_node)

        events = list(
            self._stream_graph_execution(
                workspace_id=workspace_id,
                thread_id=new_thread_id,
                graph_input=None,
                title=fork_title,
                initial_message=str(clean_patch.get("user_message") or source_thread.initial_message),
                scenario_key=source_thread.scenario_key,
                parent_thread_id=source_thread_id,
                parent_checkpoint_id=checkpoint_id,
                fork_from_node=fork_from_node,
                client_ip=client_ip,
            )
        )
        return events[-1]["data"]

    def get_checkpoint_views(self, workspace_id: str, thread_id: str) -> list[CheckpointView]:
        rows = self.store.list_checkpoints(workspace_id, thread_id, "", limit=200)
        views: list[CheckpointView] = []
        prev_state: dict[str, Any] | None = None
        for r in rows:
            curr_state = upcast_checkpoint_state(r.get("state_json") or {})
            deltas = compute_state_deltas(prev_state, curr_state)
            views.append(
                CheckpointView(
                    checkpoint_id=str(r["checkpoint_id"]),
                    parent_checkpoint_id=r.get("parent_checkpoint_id"),
                    node_name=str(r["node_name"]),
                    step_index=int(r["step_index"]),
                    state=curr_state,
                    pending_interrupt=r.get("pending_interrupt"),
                    duration_ms=int(r.get("duration_ms") or 0),
                    deltas=deltas,
                    created_at=r.get("created_at"),
                )
            )
            prev_state = curr_state
        return views

    def get_thread_detail(self, workspace_id: str, thread_id: str) -> dict[str, Any]:
        self.store.ensure_workspace(workspace_id)
        thread = self.store.get_thread(workspace_id, thread_id)
        if not thread:
            raise LookupError("Thread not found.")
        checkpoints = self.get_checkpoint_views(workspace_id, thread_id)
        pending_interrupt = checkpoints[-1].pending_interrupt if checkpoints else None
        parent_summary: dict[str, Any] | None = None
        if thread.parent_thread_id:
            parent_thread = self.store.get_thread(workspace_id, thread.parent_thread_id)
            if parent_thread:
                p_cps = self.store.list_checkpoints(workspace_id, parent_thread.thread_id, "", limit=200)
                p_state = p_cps[-1]["state_json"] if p_cps else {}
                parent_summary = {
                    "thread_id": parent_thread.thread_id,
                    "title": parent_thread.title,
                    "status": parent_thread.status,
                    "outcome": parent_thread.outcome,
                    "step_count": parent_thread.step_count,
                    "order_id": p_state.get("order_id"),
                    "requested_amount_cents": int(p_state.get("requested_amount_cents") or 0),
                    "approved_amount_cents": int(p_state.get("approved_amount_cents") or 0),
                    "risk_score": float(p_state.get("risk_score") or 0.0),
                }
        latest_state = checkpoints[-1].state if checkpoints else {}
        sla_due_at = (
            pending_interrupt.get("sla_due_at")
            if isinstance(pending_interrupt, dict) and pending_interrupt.get("sla_due_at")
            else latest_state.get("sla_due_at")
        )
        sla_status = compute_sla_status(sla_due_at, thread.status)
        thread_dict = thread.model_dump()
        thread_dict["assigned_team"] = (
            pending_interrupt.get("assigned_team")
            if isinstance(pending_interrupt, dict) and pending_interrupt.get("assigned_team")
            else latest_state.get("assigned_team")
        )
        thread_dict["required_authority_role"] = (
            pending_interrupt.get("required_authority_role")
            if isinstance(pending_interrupt, dict) and pending_interrupt.get("required_authority_role")
            else latest_state.get("required_authority_role")
        )
        thread_dict["sla_due_at"] = sla_due_at
        thread_dict["sla_status"] = sla_status
        return {
            "thread": thread_dict,
            "checkpoints": [cp.model_dump() for cp in checkpoints],
            "pending_interrupt": pending_interrupt,
            "latest_state": latest_state,
            "sla_status": sla_status,
            "parent_summary": parent_summary,
        }

    def list_threads_enriched(self, workspace_id: str, limit: int = 50) -> list[dict[str, Any]]:
        threads = self.store.list_threads(workspace_id, limit=limit)
        out: list[dict[str, Any]] = []
        for t in threads:
            item = t.model_dump()
            rows = self.store.list_checkpoints(workspace_id, t.thread_id, "", limit=200)
            latest_state = upcast_checkpoint_state(rows[-1].get("state_json") or {}) if rows else {}
            pending_interrupt = rows[-1].get("pending_interrupt") if rows else None
            sla_due_at = (
                pending_interrupt.get("sla_due_at")
                if isinstance(pending_interrupt, dict) and pending_interrupt.get("sla_due_at")
                else latest_state.get("sla_due_at")
            )
            item["assigned_team"] = (
                pending_interrupt.get("assigned_team")
                if isinstance(pending_interrupt, dict) and pending_interrupt.get("assigned_team")
                else latest_state.get("assigned_team")
            )
            item["required_authority_role"] = (
                pending_interrupt.get("required_authority_role")
                if isinstance(pending_interrupt, dict) and pending_interrupt.get("required_authority_role")
                else latest_state.get("required_authority_role")
            )
            item["sla_due_at"] = sla_due_at
            item["sla_status"] = compute_sla_status(sla_due_at, t.status)
            out.append(item)
        return out

    def sweep_sla_escalations(self, workspace_id: str, limit: int = 200) -> dict[str, Any]:
        """Idempotently inspect interrupted threads and emit sla_breached webhook once per breach."""
        self.store.ensure_workspace(workspace_id)
        threads = self.store.list_threads(workspace_id, limit=limit)
        escalated: list[str] = []
        checked = 0
        for t in threads:
            if t.status != "interrupted":
                continue
            checked += 1
            rows = self.store.list_checkpoints(workspace_id, t.thread_id, "", limit=200)
            if not rows:
                continue
            last = rows[-1]
            state_json = upcast_checkpoint_state(last.get("state_json") or {})
            pending_interrupt = last.get("pending_interrupt")
            sla_due_at = (
                pending_interrupt.get("sla_due_at")
                if isinstance(pending_interrupt, dict) and pending_interrupt.get("sla_due_at")
                else state_json.get("sla_due_at")
            )
            sla_status = compute_sla_status(sla_due_at, t.status)
            if sla_status["sla_state"] != "breached":
                continue
            if state_json.get("sla_escalated_at"):
                continue

            now_iso = datetime.now(UTC).isoformat()
            if self.settings.webhook_url:
                send_escalation_webhook(
                    self.settings.webhook_url,
                    self.settings.webhook_hmac_secret,
                    {
                        "event": "sla_breached",
                        "thread_id": t.thread_id,
                        "assigned_team": state_json.get("assigned_team"),
                        "required_authority_role": state_json.get("required_authority_role"),
                        "escalation_target_team": state_json.get("escalation_target_team"),
                        "sla_due_at": sla_due_at,
                        "escalated_at": now_iso,
                    },
                )
            updated_state = dict(state_json)
            updated_state["sla_escalated_at"] = now_iso
            self.store.put_checkpoint(
                workspace_id=workspace_id,
                thread_id=t.thread_id,
                checkpoint_ns=str(last.get("checkpoint_ns") or ""),
                checkpoint_id=str(last["checkpoint_id"]),
                parent_checkpoint_id=last.get("parent_checkpoint_id"),
                node_name=str(last["node_name"]),
                step_index=int(last["step_index"]),
                checkpoint_type=str(last["checkpoint_type"]),
                checkpoint_b64=str(last["checkpoint_b64"]),
                metadata_type=str(last["metadata_type"]),
                metadata_b64=str(last["metadata_b64"]),
                state_json=updated_state,
                pending_interrupt=pending_interrupt,
                duration_ms=int(last.get("duration_ms") or 0),
            )
            escalated.append(t.thread_id)
        return {"checked": checked, "escalated_count": len(escalated), "escalated_thread_ids": escalated}

    def run_thread_sync(
        self,
        workspace_id: str,
        message: str,
        title: str | None = None,
        scenario_key: str | None = None,
        order_id: str | None = None,
        requested_amount_cents: int | None = None,
        client_ip: str = "127.0.0.1",
    ) -> dict[str, Any]:
        events = list(
            self.start_thread_stream(
                workspace_id=workspace_id,
                message=message,
                title=title,
                scenario_key=scenario_key,
                order_id=order_id,
                requested_amount_cents=requested_amount_cents,
                client_ip=client_ip,
            )
        )
        return events[-1]["data"]

    def resume_thread_sync(
        self,
        workspace_id: str,
        thread_id: str,
        decision: HitlDecisionType,
        reviewer_name: str,
        reviewer_note: str = "",
        modified_amount_cents: int | None = None,
        expected_checkpoint_id: str | None = None,
        client_ip: str = "127.0.0.1",
        *,
        actor_type: ActorType = "human_user",
        actor_id: str | None = None,
        authority_role: AuthorityRoleType | None = None,
        source_system: str = "studio_ui",
        auth_method: AuthMethodType | None = None,
        delegated_by: str | None = None,
        consumed_jti: str | None = None,
    ) -> dict[str, Any]:
        events = list(
            self.resume_thread_stream(
                workspace_id=workspace_id,
                thread_id=thread_id,
                decision=decision,
                reviewer_name=reviewer_name,
                reviewer_note=reviewer_note,
                modified_amount_cents=modified_amount_cents,
                expected_checkpoint_id=expected_checkpoint_id,
                client_ip=client_ip,
                actor_type=actor_type,
                actor_id=actor_id,
                authority_role=authority_role,
                source_system=source_system,
                auth_method=auth_method,
                delegated_by=delegated_by,
                consumed_jti=consumed_jti,
            )
        )
        return events[-1]["data"]

    def simulate_policy_impact(
        self,
        workspace_id: str,
        candidate: SimulatePolicyImpactRequest,
    ) -> dict[str, Any]:
        """Replay recent workspace threads in memory against a candidate policy edit (non-mutating)."""
        self.store.ensure_workspace(workspace_id)
        threads = self.store.list_threads(workspace_id, limit=candidate.limit)
        candidate_clause = {
            "policy_code": candidate.policy_code.upper(),
            "title": candidate.title,
            "content": candidate.content,
            "category": candidate.category.strip().lower(),
            "policy_window_days": candidate.policy_window_days,
            "auto_limit_cents": candidate.auto_limit_cents,
        }

        auto_to_hitl = 0
        hitl_to_auto = 0
        exposure_delta_cents = 0
        team_shift_counts: dict[str, int] = {}
        rows_out: list[dict[str, Any]] = []

        for t in threads:
            if t.status == "running":
                continue
            cps = self.store.list_checkpoints(workspace_id, t.thread_id, "", limit=200)
            if not cps:
                continue
            s = upcast_checkpoint_state(cps[-1].get("state_json") or {})
            intent = s.get("intent")
            if not intent:
                continue
            msg_text = str(s.get("user_message") or t.initial_message or "")
            requested = int(s.get("requested_amount_cents") or 0)
            snap = s.get("order_snapshot")
            order = OrderRecord(**snap) if isinstance(snap, dict) else None
            effective_tier = s.get("customer_tier_override") or (
                order.customer_tier if order else None
            )
            override_note = s.get("policy_override_note")
            base_clauses = list(s.get("retrieved_clauses") or [])
            top_cosine = float(base_clauses[0].get("cosine_score", 0.0)) if base_clauses else 0.0
            neg_detected = has_negative_amount(msg_text)

            base_win, base_lim = resolve_effective_policy_bounds(
                intent=intent,
                user_message=msg_text,
                clauses=base_clauses,
                prior_refunds_90d=order.prior_refunds_90d if order else 0,
            )
            base_hitl, _, _ = evaluate_policy_guard(
                intent=intent,
                requested_amount_cents=requested,
                order=order,
                effective_tier=effective_tier,
                policy_window_days=base_win,
                top_cosine_score=top_cosine,
                auto_limit_cents=base_lim,
                policy_override_note=override_note,
                negative_amount_detected=neg_detected,
            )
            base_outcome = (
                "policy_info"
                if (intent == "general_policy" and requested == 0 and not neg_detected)
                else ("hitl_pause" if base_hitl else "auto_approved")
            )
            base_team = (
                resolve_pause_routing(
                    effective_tier=effective_tier,
                    order_status=order.status if order else None,
                    prior_refunds_90d=order.prior_refunds_90d if order else 0,
                    requested_amount_cents=requested,
                    intent=intent,
                    delivered_days_ago=order.delivered_days_ago if order else None,
                    policy_window_days=base_win,
                    top_cosine_score=top_cosine,
                    negative_amount_detected=neg_detected,
                )["assigned_team"]
                if base_outcome == "hitl_pause"
                else None
            )

            cand_clauses: list[dict[str, Any]] = []
            replaced = False
            for c in base_clauses:
                if str(c.get("policy_code") or "").upper() == candidate_clause["policy_code"]:
                    cand_clauses.append({**c, **candidate_clause})
                    replaced = True
                else:
                    cand_clauses.append(c)
            if not replaced:
                cand_clauses.append(candidate_clause)

            cand_win, cand_lim = resolve_effective_policy_bounds(
                intent=intent,
                user_message=msg_text,
                clauses=cand_clauses,
                prior_refunds_90d=order.prior_refunds_90d if order else 0,
            )
            cand_hitl, _, _ = evaluate_policy_guard(
                intent=intent,
                requested_amount_cents=requested,
                order=order,
                effective_tier=effective_tier,
                policy_window_days=cand_win,
                top_cosine_score=top_cosine,
                auto_limit_cents=cand_lim,
                policy_override_note=override_note,
                negative_amount_detected=neg_detected,
            )
            cand_outcome = (
                "policy_info"
                if (intent == "general_policy" and requested == 0 and not neg_detected)
                else ("hitl_pause" if cand_hitl else "auto_approved")
            )
            cand_team = (
                resolve_pause_routing(
                    effective_tier=effective_tier,
                    order_status=order.status if order else None,
                    prior_refunds_90d=order.prior_refunds_90d if order else 0,
                    requested_amount_cents=requested,
                    intent=intent,
                    delivered_days_ago=order.delivered_days_ago if order else None,
                    policy_window_days=cand_win,
                    top_cosine_score=top_cosine,
                    negative_amount_detected=neg_detected,
                )["assigned_team"]
                if cand_outcome == "hitl_pause"
                else None
            )

            if base_outcome == "auto_approved" and cand_outcome == "hitl_pause":
                auto_to_hitl += 1
                exposure_delta_cents -= requested
            elif base_outcome == "hitl_pause" and cand_outcome == "auto_approved":
                hitl_to_auto += 1
                exposure_delta_cents += requested

            if base_team != cand_team:
                if base_team:
                    team_shift_counts[base_team] = team_shift_counts.get(base_team, 0) - 1
                if cand_team:
                    team_shift_counts[cand_team] = team_shift_counts.get(cand_team, 0) + 1

            rows_out.append(
                {
                    "thread_id": t.thread_id,
                    "title": t.title,
                    "order_id": s.get("order_id"),
                    "requested_amount_cents": requested,
                    "baseline_outcome": base_outcome,
                    "candidate_outcome": cand_outcome,
                    "baseline_team": base_team,
                    "candidate_team": cand_team,
                    "baseline_auto_limit_cents": base_lim,
                    "candidate_auto_limit_cents": cand_lim,
                    "changed": (base_outcome != cand_outcome or base_team != cand_team),
                }
            )

        clean_shifts = {k: v for k, v in team_shift_counts.items() if v != 0}
        return {
            "policy_code": candidate_clause["policy_code"],
            "threads_evaluated": len(rows_out),
            "auto_to_hitl_count": auto_to_hitl,
            "hitl_to_auto_count": hitl_to_auto,
            "exposure_delta_cents": exposure_delta_cents,
            "team_shift_counts": clean_shifts,
            "rows": rows_out,
        }

    def compensate_thread(
        self,
        workspace_id: str,
        thread_id: str,
        *,
        reviewer_name: str,
        reason: str,
        authority_role: AuthorityRoleType | None = None,
        actor_type: ActorType = "human_user",
        actor_id: str | None = None,
        source_system: str = "studio_ui",
        delegated_by: str | None = None,
    ) -> dict[str, Any]:
        """Execute an idempotent compensating Saga reversal on a completed payout thread."""
        self.store.ensure_workspace(workspace_id)
        thread = self.store.get_thread(workspace_id, thread_id)
        if not thread:
            raise LookupError("Thread not found.")
        if thread.status != "completed" or thread.outcome not in (
            "auto_approved",
            "approved",
            "modified",
        ):
            raise RuntimeError(
                f"Thread in status='{thread.status}', outcome='{thread.outcome}' cannot be compensated."
            )

        if authority_role is not None:
            if authority_role != "finance_controller":
                raise PermissionError(
                    f"Authority denied: role '{authority_role}' cannot reverse completed payouts; "
                    "'finance_controller' is required."
                )
        elif self.settings.require_resume_auth:
            raise PermissionError(
                "Verified 'finance_controller' authority_role is required for payout compensation."
            )

        rows = self.store.list_checkpoints(workspace_id, thread_id, "", limit=200)
        if not rows:
            raise RuntimeError("Thread has no persisted checkpoints.")
        last = rows[-1]
        state_json = upcast_checkpoint_state(last.get("state_json") or {})
        observations = list(state_json.get("tool_observations") or [])

        orig_rec = next(
            (
                obs
                for obs in reversed(observations)
                if isinstance(obs, dict) and obs.get("tool_name") == "issue_ledger_adjustment"
            ),
            None,
        )
        orig_amount = int(
            (orig_rec.get("data") or {}).get("amount_cents")
            if isinstance(orig_rec, dict)
            else state_json.get("approved_amount_cents") or 0
        )
        orig_key = str(
            (orig_rec.get("idempotency_key") if isinstance(orig_rec, dict) else None)
            or compute_idempotency_key(thread_id, state_json.get("order_id"), orig_amount)
        )
        resolved_actor_id = (actor_id or reviewer_name).strip()[:80]
        comp_rec = build_compensation_record(
            thread_id=thread_id,
            order_id=state_json.get("order_id"),
            original_idempotency_key=orig_key,
            original_amount_cents=orig_amount,
            reason=reason.strip(),
            actor_id=resolved_actor_id,
        )
        if any(obs.get("idempotency_key") == comp_rec.idempotency_key for obs in observations if isinstance(obs, dict)):
            raise RuntimeError("Payout has already been compensated.")
        observations.append(comp_rec.model_dump())

        now_iso = datetime.now(UTC).isoformat()
        order_id = state_json.get("order_id") or "unspecified order"
        summary_text = (
            f"Payout for {order_id} ({format_cents(orig_amount)}) was reversed by {reviewer_name.strip()}. "
            f"Net disbursed balance is now $0.00. Reason: {reason.strip()}"
        )
        updated_state = {
            **state_json,
            "schema_version": CURRENT_SCHEMA_VERSION,
            "approved_amount_cents": 0,
            "compensated_from_cents": orig_amount,
            "compensation_reason": reason.strip(),
            "compensated_by": reviewer_name.strip()[:80],
            "compensated_at": now_iso,
            "tool_observations": observations,
            "outcome": "compensated",
            "last_node": "compensate",
            "final_response": summary_text,
            "step_count": int(state_json.get("step_count") or len(rows)) + 1,
            "visited_nodes": list(state_json.get("visited_nodes") or []) + ["compensate"],
        }
        if delegated_by:
            updated_state["hitl_delegated_by"] = delegated_by.strip()[:80]

        comp_cp_id = f"cp_comp_{uuid.uuid4().hex[:16]}"
        self.store.put_checkpoint(
            workspace_id=workspace_id,
            thread_id=thread_id,
            checkpoint_ns=str(last.get("checkpoint_ns") or ""),
            checkpoint_id=comp_cp_id,
            parent_checkpoint_id=str(last["checkpoint_id"]),
            node_name="compensate",
            step_index=int(last["step_index"]) + 1,
            checkpoint_type=str(last["checkpoint_type"]),
            checkpoint_b64=str(last["checkpoint_b64"]),
            metadata_type=str(last["metadata_type"]),
            metadata_b64=str(last["metadata_b64"]),
            state_json=updated_state,
            pending_interrupt=None,
            duration_ms=1,
        )
        updated_thread = thread.model_copy(
            update={
                "status": "completed",
                "outcome": "compensated",
                "current_node": "compensate",
                "step_count": updated_state["step_count"],
                "final_response": summary_text,
            }
        )
        self.store.upsert_thread(workspace_id, updated_thread)
        return self.get_thread_detail(workspace_id, thread_id)

    def _resolve_scoped_token_secret(self) -> tuple[str, bool]:
        if self.settings.resume_hmac_secret:
            return self.settings.resume_hmac_secret, False
        if self.settings.enable_demo_scoped_tokens:
            demo_secret = hashlib.sha256(
                f"graphops-demo-scoped:{self.settings.ip_salt}".encode()
            ).hexdigest()
            return demo_secret, True
        return "", False

    def issue_thread_resume_token(
        self,
        workspace_id: str,
        thread_id: str,
        *,
        authority_role: AuthorityRoleType | None = None,
        source_system: str = "slack_bridge",
        ttl_seconds: int = 900,
        delegated_by: str | None = None,
    ) -> dict[str, Any]:
        secret, is_demo = self._resolve_scoped_token_secret()
        if not secret:
            raise RuntimeError(
                "Scoped token signing is not configured (set GRAPHOPS_RESUME_HMAC_SECRET "
                "or GRAPHOPS_ENABLE_DEMO_SCOPED_TOKENS=true)."
            )
        self.store.ensure_workspace(workspace_id)
        thread = self.store.get_thread(workspace_id, thread_id)
        if not thread:
            raise LookupError("Thread not found.")
        if thread.status != "interrupted":
            raise RuntimeError(f"Thread is in status '{thread.status}' and cannot receive a resume token.")

        rows = self.store.list_checkpoints(workspace_id, thread_id, "", limit=200)
        if not rows:
            raise RuntimeError("Thread has no persisted checkpoints.")
        head_cp = rows[-1]
        state_json = upcast_checkpoint_state(head_cp.get("state_json") or {})
        effective_role: AuthorityRoleType = (
            authority_role
            or state_json.get("required_authority_role")
            or "ops_lead"
        )
        issued = issue_scoped_resume_token(
            workspace_id=workspace_id,
            thread_id=thread_id,
            checkpoint_id=str(head_cp["checkpoint_id"]),
            authority_role=effective_role,
            source_system=source_system.strip()[:40],
            secret=secret,
            ttl_seconds=ttl_seconds,
            delegated_by=delegated_by,
        )
        return {
            **issued,
            "demo_mode": is_demo,
            "endpoint": f"/api/threads/{thread_id}/resume/token",
        }

    def resume_with_scoped_token(
        self,
        workspace_id: str,
        thread_id: str,
        *,
        token: str,
        decision: HitlDecisionType,
        reviewer_name: str,
        reviewer_note: str = "",
        modified_amount_cents: int | None = None,
        actor_id: str | None = None,
        client_ip: str = "127.0.0.1",
    ) -> dict[str, Any]:
        secret, _ = self._resolve_scoped_token_secret()
        if not secret:
            raise RuntimeError(
                "Scoped token signing is not configured (set GRAPHOPS_RESUME_HMAC_SECRET "
                "or GRAPHOPS_ENABLE_DEMO_SCOPED_TOKENS=true)."
            )
        ok, claims, err = verify_scoped_resume_token(
            token,
            workspace_id=workspace_id,
            thread_id=thread_id,
            secret=secret,
        )
        if not ok or not claims:
            raise TokenAuthError(err or "Invalid scoped resume token.")

        return self.resume_thread_sync(
            workspace_id=workspace_id,
            thread_id=thread_id,
            decision=decision,
            reviewer_name=reviewer_name,
            reviewer_note=reviewer_note,
            modified_amount_cents=modified_amount_cents,
            expected_checkpoint_id=str(claims["checkpoint_id"]),
            client_ip=client_ip,
            actor_type="webhook_callback",
            actor_id=(actor_id or f"token:{claims['jti'][:12]}"),
            authority_role=claims["authority_role"],
            source_system=str(claims.get("source_system") or "scoped_token"),
            auth_method="scoped_token",
            delegated_by=claims.get("delegated_by"),
            consumed_jti=str(claims["jti"]),
        )


def format_sse_event(event: str, data: dict[str, Any]) -> str:
    return f"event: {event}\ndata: {json.dumps(data, default=str)}\n\n"
