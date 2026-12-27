"""End-to-end pytest suite for graphops LangGraph runtime, RAG, HITL, forking, and API."""

from __future__ import annotations

import json
import time
from datetime import UTC, datetime
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from graphops import server as server_mod
from graphops.authority import (
    AUTHORITY_POLICY_VERSION,
    ROLE_MAX_PAYOUT_CENTS,
    sign_hs256_jwt,
    sign_inbound_hmac,
    upcast_checkpoint_state,
)
from graphops.config import Settings
from graphops.graph import (
    GRAPH_TOPOLOGY_VERSION,
    V1_GRAPH_TOPOLOGY_VERSION,
    GraphOpsEngine,
)
from graphops.rag import retrieve_policy_clauses
from graphops.server import app as fastapi_app
from graphops.state import OrderRecord
from graphops.store import SqliteWalStore
from graphops.tools import (
    build_approval_receipt_record,
    classify_intent_deterministic,
    evaluate_policy_guard,
    extract_amount_cents,
    extract_order_id,
    has_negative_amount,
    resolve_effective_policy_bounds,
)
from graphops.webhook import sign_payload, validate_webhook_url


def _make_engine(tmp_path: Path) -> GraphOpsEngine:
    settings = Settings(
        env="test",
        storage_mode="sqlite",
        sqlite_path=tmp_path / "test_graphops.db",
        supabase_url="",
        supabase_anon_key="",
        database_url="",
        gemini_api_key="",
        gemini_model="gemini-2.5-flash",
        openai_api_key="",
        openai_model="gpt-4o-mini",
        webhook_url="",
        webhook_hmac_secret="",
        ip_salt="test-salt",
        allowed_origins=("http://localhost:3000",),
    )
    store = SqliteWalStore(settings.sqlite_path)
    return GraphOpsEngine(store=store, settings=settings)


def test_deterministic_parsers() -> None:
    assert extract_order_id("Order #ORD-8841 arrived damaged") == "ORD-8841"
    assert extract_amount_cents("issue a $180 refund") == 18_000
    assert extract_amount_cents("please refund $38.50 today") == 3_850
    assert extract_amount_cents("dispute invoice of $1,200.50 USD") == 120_050
    assert extract_amount_cents("approved $1,200") == 120_000
    assert has_negative_amount("refund -$50.00") is True
    assert has_negative_amount("refund $50.00") is False
    assert classify_intent_deterministic("Under SLA-P1-CREDIT downtime outage") == "sla_credit"
    assert classify_intent_deterministic("Duplicate charge billing dispute") == "billing_dispute"
    assert classify_intent_deterministic("Damaged parcel refund please") == "refund"


def test_effective_policy_bounds_strictest_limit_and_window() -> None:
    clauses = [
        {"policy_code": "POL-FRD-09", "category": "risk", "policy_window_days": 90, "auto_limit_cents": 0},
        {"policy_code": "POL-DMG-08", "category": "refund", "policy_window_days": 14, "auto_limit_cents": 5000},
        {"policy_code": "POL-REF-02", "category": "refund", "policy_window_days": 30, "auto_limit_cents": 5000},
    ]
    win, limit = resolve_effective_policy_bounds("refund", "damaged parcel arrived", clauses, prior_refunds_90d=0)
    assert win == 14
    assert limit == 5000

    win_frd, limit_frd = resolve_effective_policy_bounds("refund", "simple refund", clauses, prior_refunds_90d=1)
    assert win_frd == 30
    assert limit_frd == 0


def test_fork_with_order_id_override_refetches_order(tmp_path: Path) -> None:
    engine = _make_engine(tmp_path)
    src = engine.run_thread_sync(
        workspace_id="ws_test_fork_ord",
        message="Order #ORD-8841 arrived damaged on day 9, issue a $180 refund.",
    )
    assert src["thread"]["status"] == "interrupted"
    lookup_cp = next(cp for cp in src["checkpoints"] if cp["node_name"] == "tool_lookup")

    forked = engine.fork_thread(
        workspace_id="ws_test_fork_ord",
        source_thread_id=src["thread"]["thread_id"],
        checkpoint_id=lookup_cp["checkpoint_id"],
        patch={"order_id": "ORD-9012", "requested_amount_cents": 3_850},
        title="Forked ORD-9012",
    )
    latest_state = forked["checkpoints"][-1]["state"]
    assert forked["thread"]["status"] == "completed"
    assert forked["thread"]["outcome"] == "auto_approved"
    assert latest_state["order_snapshot"]["order_id"] == "ORD-9012"
    assert latest_state["order_snapshot"]["customer_name"] == "Marcus Chen"

    detail = engine.get_thread_detail("ws_test_fork_ord", forked["thread"]["thread_id"])
    assert detail["parent_summary"] is not None
    assert detail["parent_summary"]["thread_id"] == src["thread"]["thread_id"]


def test_fork_with_user_message_override_retriages(tmp_path: Path) -> None:
    engine = _make_engine(tmp_path)
    src = engine.run_thread_sync(
        workspace_id="ws_test_fork_msg",
        message="Order #ORD-8841 arrived damaged on day 9, issue a $180 refund.",
    )
    triage_cp = next(cp for cp in src["checkpoints"] if cp["node_name"] == "triage")
    forked = engine.fork_thread(
        workspace_id="ws_test_fork_msg",
        source_thread_id=src["thread"]["thread_id"],
        checkpoint_id=triage_cp["checkpoint_id"],
        patch={"user_message": "Order #ORD-9012 faulty adapter refund $38.50"},
    )
    assert forked["thread"]["status"] == "completed"
    assert forked["thread"]["outcome"] == "auto_approved"
    assert forked["checkpoints"][-1]["state"]["order_id"] == "ORD-9012"
    assert forked["checkpoints"][-1]["state"]["approved_amount_cents"] == 3_850


def test_webhook_fires_once_not_on_resume(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    calls: list[dict] = []

    def _fake_send(url: str, secret: str, payload: dict, timeout: float = 4.0) -> tuple[bool, str]:
        calls.append({"url": url, "payload": payload})
        return True, "HTTP 200"

    monkeypatch.setattr("graphops.graph.send_escalation_webhook", _fake_send)
    settings = Settings(
        env="test",
        storage_mode="sqlite",
        sqlite_path=tmp_path / "hook_test.db",
        supabase_url="",
        supabase_anon_key="",
        database_url="",
        gemini_api_key="",
        gemini_model="gemini-2.5-flash",
        openai_api_key="",
        openai_model="gpt-4o-mini",
        webhook_url="https://hooks.example.com/test",
        webhook_hmac_secret="test-secret",
        ip_salt="test-salt",
        allowed_origins=("http://localhost:3000",),
    )
    engine = GraphOpsEngine(store=SqliteWalStore(settings.sqlite_path), settings=settings)
    paused = engine.run_thread_sync("ws_hook", "Order #ORD-8841 damaged refund $180.")
    assert paused["thread"]["status"] == "interrupted"
    assert len(calls) == 1

    resumed = engine.resume_thread_sync("ws_hook", paused["thread"]["thread_id"], "approved", "QA Ops")
    assert resumed["thread"]["status"] == "completed"
    assert len(calls) == 1


def test_csv_export_neutralizes_formula_injection() -> None:
    client = TestClient(fastapi_app)
    headers = {"X-Workspace-Id": "ws_csv_sec"}
    created = client.post(
        "/api/threads",
        headers=headers,
        json={"message": "Order #ORD-8841 damaged refund $180."},
    )
    tid = created.json()["thread"]["thread_id"]
    client.post(
        f"/api/threads/{tid}/resume",
        headers=headers,
        json={"decision": "approved", "reviewer_name": "=SUM(1+1)"},
    )
    csv_resp = client.get(f"/api/threads/{tid}/export?format=csv", headers=headers)
    assert csv_resp.status_code == 200
    assert "'=SUM(1+1)" in csv_resp.text
    client.delete(f"/api/threads/{tid}", headers=headers)


def test_custom_zero_auto_limit_forces_interrupt(tmp_path: Path) -> None:
    engine = _make_engine(tmp_path)
    engine.store.ensure_workspace("ws_zero_lim")
    engine.store.upsert_policy(
        workspace_id="ws_zero_lim",
        policy_code="POL-STRICT-00",
        title="Strict Zero Auto Limit",
        content="All refund requests require manual supervisor approval with zero automatic cap.",
        category="refund",
        policy_window_days=30,
        auto_limit_cents=0,
        is_seeded=False,
    )
    res = engine.run_thread_sync(
        workspace_id="ws_zero_lim",
        message="Under POL-STRICT-00 strict manual supervisor approval, refund $20.00 for ORD-9012.",
    )
    assert res["thread"]["status"] == "interrupted"


def test_auto_approved_refund_completes_without_interrupt(tmp_path: Path) -> None:
    engine = _make_engine(tmp_path)
    result = engine.run_thread_sync(
        workspace_id="ws_test_auto",
        message="Order #ORD-9012 arrived faulty on day 5. Refund $38.50.",
        order_id="ORD-9012",
        requested_amount_cents=3_850,
    )
    thread = result["thread"]
    assert thread["status"] == "completed"
    assert thread["outcome"] == "auto_approved"
    assert result["pending_interrupt"] is None
    assert len(result["checkpoints"]) >= 5
    final_state = result["checkpoints"][-1]["state"]
    assert final_state["approved_amount_cents"] == 3_850
    assert any(obs["tool_name"] == "issue_ledger_adjustment" for obs in final_state["tool_observations"])


def test_high_value_refund_interrupts_then_approves(tmp_path: Path) -> None:
    engine = _make_engine(tmp_path)
    paused = engine.run_thread_sync(
        workspace_id="ws_test_hitl",
        message="Order #ORD-8841 arrived damaged on day 9, issue a $180 refund.",
        order_id="ORD-8841",
        requested_amount_cents=18_000,
    )
    assert paused["thread"]["status"] == "interrupted"
    assert paused["pending_interrupt"] is not None
    head_cp_id = paused["checkpoints"][-1]["checkpoint_id"]
    thread_id = paused["thread"]["thread_id"]

    # Stale checkpoint mismatch must fail
    with pytest.raises(RuntimeError):
        engine.resume_thread_sync(
            workspace_id="ws_test_hitl",
            thread_id=thread_id,
            decision="approved",
            reviewer_name="Alex Reviewer",
            expected_checkpoint_id="stale_checkpoint_id",
        )

    resumed = engine.resume_thread_sync(
        workspace_id="ws_test_hitl",
        thread_id=thread_id,
        decision="approved",
        reviewer_name="Alex Reviewer",
        reviewer_note="Verified carrier damage photo.",
        expected_checkpoint_id=head_cp_id,
    )
    assert resumed["thread"]["status"] == "completed"
    assert resumed["thread"]["outcome"] == "approved"
    assert resumed["checkpoints"][-1]["state"]["approved_amount_cents"] == 18_000

    # Double-resume on completed thread must raise RuntimeError (409 in API)
    with pytest.raises(RuntimeError):
        engine.resume_thread_sync(
            workspace_id="ws_test_hitl",
            thread_id=thread_id,
            decision="approved",
            reviewer_name="Alex Reviewer",
        )


def test_modify_and_reject_hitl_outcomes(tmp_path: Path) -> None:
    engine = _make_engine(tmp_path)
    t_mod = engine.run_thread_sync(
        workspace_id="ws_test_mod",
        message="Order #ORD-8841 damaged refund $180.",
    )
    res_mod = engine.resume_thread_sync(
        workspace_id="ws_test_mod",
        thread_id=t_mod["thread"]["thread_id"],
        decision="modified",
        reviewer_name="Finance Lead",
        reviewer_note="Partial adjustment per inspection.",
        modified_amount_cents=9_500,
    )
    assert res_mod["thread"]["outcome"] == "modified"
    assert res_mod["checkpoints"][-1]["state"]["approved_amount_cents"] == 9_500

    t_rej = engine.run_thread_sync(
        workspace_id="ws_test_mod",
        message="Order #ORD-7734 late refund $74 delivered 41 days ago.",
    )
    res_rej = engine.resume_thread_sync(
        workspace_id="ws_test_mod",
        thread_id=t_rej["thread"]["thread_id"],
        decision="rejected",
        reviewer_name="Policy Ops",
        reviewer_note="Outside 30-day window.",
    )
    assert res_rej["thread"]["outcome"] == "rejected"
    assert res_rej["checkpoints"][-1]["state"]["approved_amount_cents"] == 0
    assert "rejected" in res_rej["thread"]["final_response"].lower()


def test_time_travel_fork_preserves_original_and_applies_patch(tmp_path: Path) -> None:
    engine = _make_engine(tmp_path)
    src = engine.run_thread_sync(
        workspace_id="ws_test_fork",
        message="Order #ORD-8841 arrived damaged on day 9, issue a $180 refund.",
    )
    src_id = src["thread"]["thread_id"]
    src_cp_count = len(src["checkpoints"])
    assert src["thread"]["status"] == "interrupted"

    # Choose the tool_lookup checkpoint so action_guard re-runs with the patched amount
    lookup_cp = next(cp for cp in src["checkpoints"] if cp["node_name"] == "tool_lookup")

    # Protected field must be rejected
    with pytest.raises(ValueError):
        engine.fork_thread(
            workspace_id="ws_test_fork",
            source_thread_id=src_id,
            checkpoint_id=lookup_cp["checkpoint_id"],
            patch={"workspace_id": "hijacked"},
        )

    forked = engine.fork_thread(
        workspace_id="ws_test_fork",
        source_thread_id=src_id,
        checkpoint_id=lookup_cp["checkpoint_id"],
        patch={"requested_amount_cents": 4_000, "customer_tier_override": "plus"},
        title="Forked $40 Auto-Check",
    )
    assert forked["thread"]["thread_id"] != src_id
    assert forked["thread"]["parent_thread_id"] == src_id
    assert forked["thread"]["parent_checkpoint_id"] == lookup_cp["checkpoint_id"]
    assert forked["thread"]["status"] == "completed"
    assert forked["thread"]["outcome"] == "auto_approved"
    assert forked["checkpoints"][-1]["state"]["approved_amount_cents"] == 4_000

    # Original thread remains untouched and still interrupted
    original_after = engine.get_thread_detail("ws_test_fork", src_id)
    assert original_after["thread"]["status"] == "interrupted"
    assert len(original_after["checkpoints"]) == src_cp_count


def test_hybrid_policy_rag_returns_ranked_clauses(tmp_path: Path) -> None:
    engine = _make_engine(tmp_path)
    engine.store.ensure_workspace("ws_test_rag")
    hits = retrieve_policy_clauses(
        engine.store,
        "ws_test_rag",
        "SLA-P1-CREDIT enterprise outage downtime credit",
        limit=3,
    )
    assert len(hits) == 3
    assert hits[0].policy_code == "POL-SLA-03"
    assert hits[0].rrf_score > 0
    assert hits[0].vector_pos == 1 or hits[0].fts_pos == 1


def test_webhook_anti_ssrf_and_hmac() -> None:
    ok_http, _ = validate_webhook_url("http://example.com/hook")
    assert not ok_http
    ok_cred, _ = validate_webhook_url("https://user:pass@example.com/hook")
    assert not ok_cred
    ok_local, _ = validate_webhook_url("https://localhost/hook")
    assert not ok_local
    ok_meta, _ = validate_webhook_url("https://169.254.169.254/latest/meta-data/")
    assert not ok_meta
    sig = sign_payload(b'{"a":1}', "secret")
    assert sig.startswith("sha256=") and len(sig) == 71


def test_fastapi_endpoints_and_sse() -> None:
    client = TestClient(fastapi_app)
    headers = {"X-Workspace-Id": "ws_api_test"}

    health = client.get("/api/health")
    assert health.status_code == 200
    assert health.json()["status"] == "ok"

    bad_ws = client.get("/api/threads", headers={"X-Workspace-Id": "!!bad"})
    assert bad_ws.status_code == 400

    # Streamed run produces SSE events and pauses for HITL
    with client.stream(
        "POST",
        "/api/threads/stream",
        headers=headers,
        json={"message": "Order #ORD-8841 arrived damaged on day 9, refund $180."},
    ) as resp:
        assert resp.status_code == 200
        body = "".join(resp.iter_text())
    assert "event: thread_created" in body
    assert "event: rag_hits" in body
    assert "event: interrupt" in body
    assert "event: final" in body

    threads = client.get("/api/threads", headers=headers).json()["threads"]
    assert len(threads) >= 1
    tid = threads[0]["thread_id"]

    # Export CSV & JSON
    csv_resp = client.get(f"/api/threads/{tid}/export?format=csv", headers=headers)
    assert csv_resp.status_code == 200
    assert "checkpoint_id" in csv_resp.text

    # Policy CRUD
    created = client.post(
        "/api/policies",
        headers=headers,
        json={
            "policy_code": "POL-CUSTOM-99",
            "title": "Test Battery Recall Credit",
            "content": "Lithium battery recall orders qualify for full replacement credit within 180 days.",
            "category": "recall",
            "policy_window_days": 180,
            "auto_limit_cents": 5000,
        },
    )
    assert created.status_code == 200
    search = client.post(
        "/api/policies/search",
        headers=headers,
        json={"query": "battery recall credit", "limit": 3},
    )
    assert search.status_code == 200
    assert search.json()["hits"][0]["policy_code"] == "POL-CUSTOM-99"

    deleted = client.delete("/api/policies/POL-CUSTOM-99", headers=headers)
    assert deleted.status_code == 200

    # Cleanup thread
    assert client.delete(f"/api/threads/{tid}", headers=headers).status_code == 200


def test_pause_routing_and_sla_assignment(tmp_path: Path) -> None:
    engine = _make_engine(tmp_path)
    now = datetime.now(UTC)

    vip = engine.run_thread_sync(
        workspace_id="ws_route",
        message="Order #ORD-8841 arrived damaged on day 9, issue a $180 refund.",
    )
    assert vip["pending_interrupt"]["assigned_team"] == "operations_leads"
    assert vip["pending_interrupt"]["required_authority_role"] == "ops_lead"
    vip_due = datetime.fromisoformat(vip["pending_interrupt"]["sla_due_at"])
    assert vip_due > now

    late = engine.run_thread_sync(
        workspace_id="ws_route",
        message="Requesting a $74.00 refund for order #ORD-7734 delivered 41 days ago.",
    )
    assert late["pending_interrupt"]["assigned_team"] == "support_ops"
    assert late["pending_interrupt"]["required_authority_role"] == "support_l2"
    late_due = datetime.fromisoformat(late["pending_interrupt"]["sla_due_at"])
    assert late_due > now

    ent = engine.run_thread_sync(
        workspace_id="ws_route",
        message="Under SLA-P1-CREDIT, Northstar requests a $125.00 billing dispute credit for order #ORD-6509.",
    )
    assert ent["pending_interrupt"]["assigned_team"] == "finance_approvals"
    assert ent["pending_interrupt"]["required_authority_role"] == "finance_controller"
    ent_due = datetime.fromisoformat(ent["pending_interrupt"]["sla_due_at"])
    assert ent_due > now


def test_authority_denial_preserves_interrupted_checkpoint(tmp_path: Path) -> None:
    engine = _make_engine(tmp_path)
    paused = engine.run_thread_sync(
        workspace_id="ws_auth_deny",
        message="Order #ORD-8841 arrived damaged on day 9, issue a $180 refund.",
    )
    tid = paused["thread"]["thread_id"]
    assert paused["thread"]["status"] == "interrupted"

    with pytest.raises(PermissionError, match="support_l2"):
        engine.resume_thread_sync(
            workspace_id="ws_auth_deny",
            thread_id=tid,
            decision="approved",
            reviewer_name="Tier 2 Agent",
            authority_role="support_l2",
            actor_type="human_user",
            source_system="studio_ui",
        )

    with pytest.raises(PermissionError, match="external_agent"):
        engine.resume_thread_sync(
            workspace_id="ws_auth_deny",
            thread_id=tid,
            decision="approved",
            reviewer_name="Peer Bot",
            authority_role="external_agent",
            actor_type="external_agent",
            source_system="peer_agent",
        )

    # Verify thread remained interrupted after denied attempts
    still_paused = engine.get_thread_detail("ws_auth_deny", tid)
    assert still_paused["thread"]["status"] == "interrupted"

    # Authorized ops_lead resumes the exact same checkpoint
    resumed = engine.resume_thread_sync(
        workspace_id="ws_auth_deny",
        thread_id=tid,
        decision="approved",
        reviewer_name="Ops Manager",
        authority_role="ops_lead",
        actor_type="human_user",
        source_system="studio_ui",
    )
    assert resumed["thread"]["status"] == "completed"
    assert resumed["thread"]["outcome"] == "approved"
    assert resumed["checkpoints"][-1]["state"]["hitl_authority_role"] == "ops_lead"
    assert resumed["checkpoints"][-1]["state"]["hitl_auth_method"] == "studio_role_selector"


def test_signed_callback_hmac_resume_and_replay_guard(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    secret = "test-hmac-callback-secret-v11"
    test_settings = Settings(
        env="test",
        storage_mode="sqlite",
        sqlite_path=tmp_path / "hmac_cb.db",
        supabase_url="",
        supabase_anon_key="",
        database_url="",
        gemini_api_key="",
        gemini_model="gemini-2.5-flash",
        openai_api_key="",
        openai_model="gpt-4o-mini",
        webhook_url="",
        webhook_hmac_secret="",
        ip_salt="test-salt",
        allowed_origins=("http://localhost:3000",),
        resume_hmac_secret=secret,
        require_resume_auth=False,
        resume_timestamp_skew_sec=300,
    )
    test_store = SqliteWalStore(test_settings.sqlite_path)
    test_engine = GraphOpsEngine(store=test_store, settings=test_settings)
    monkeypatch.setattr(server_mod, "settings", test_settings)
    monkeypatch.setattr(server_mod, "store", test_store)
    monkeypatch.setattr(server_mod, "engine", test_engine)

    client = TestClient(fastapi_app)
    headers = {"X-Workspace-Id": "ws_hmac_cb"}
    created = client.post(
        "/api/threads",
        headers=headers,
        json={"message": "Order #ORD-8841 arrived damaged on day 9, issue a $180 refund."},
    )
    tid = created.json()["thread"]["thread_id"]

    now_ts = int(time.time())
    payload = {
        "decision": "approved",
        "reviewer_name": "n8n Escalation Bot",
        "reviewer_note": "Approved via signed workflow.",
        "actor_type": "webhook_callback",
        "actor_id": "n8n:ops-approver-1",
        "authority_role": "ops_lead",
        "source_system": "n8n_workflow",
        "delegated_by": "elena.vance@example.com",
    }
    raw_body = json.dumps(payload).encode("utf-8")

    # 1. Invalid signature -> 401
    bad_sig = client.post(
        f"/api/threads/{tid}/resume/callback",
        headers={
            **headers,
            "Content-Type": "application/json",
            "X-GraphOps-Timestamp": str(now_ts),
            "X-GraphOps-Signature-256": "sha256=" + "0" * 64,
        },
        content=raw_body,
    )
    assert bad_sig.status_code == 401

    # 2. Expired timestamp (> 300s) -> 401
    stale_ts = now_ts - 600
    stale_resp = client.post(
        f"/api/threads/{tid}/resume/callback",
        headers={
            **headers,
            "Content-Type": "application/json",
            "X-GraphOps-Timestamp": str(stale_ts),
            "X-GraphOps-Signature-256": sign_inbound_hmac(raw_body, stale_ts, secret),
        },
        content=raw_body,
    )
    assert stale_resp.status_code == 401

    # 3. Valid HMAC with insufficient role -> 403
    low_payload = {**payload, "authority_role": "support_l2", "actor_type": "external_agent"}
    low_body = json.dumps(low_payload).encode("utf-8")
    low_resp = client.post(
        f"/api/threads/{tid}/resume/callback",
        headers={
            **headers,
            "Content-Type": "application/json",
            "X-GraphOps-Timestamp": str(now_ts),
            "X-GraphOps-Signature-256": sign_inbound_hmac(low_body, now_ts, secret),
        },
        content=low_body,
    )
    assert low_resp.status_code == 403

    # 4. Valid HMAC with ops_lead role -> 200
    ok_resp = client.post(
        f"/api/threads/{tid}/resume/callback",
        headers={
            **headers,
            "Content-Type": "application/json",
            "X-GraphOps-Timestamp": str(now_ts),
            "X-GraphOps-Signature-256": sign_inbound_hmac(raw_body, now_ts, secret),
        },
        content=raw_body,
    )
    assert ok_resp.status_code == 200
    final_state = ok_resp.json()["checkpoints"][-1]["state"]
    assert final_state["hitl_auth_method"] == "hmac_sha256"
    assert final_state["hitl_actor_type"] == "webhook_callback"
    assert final_state["hitl_source_system"] == "n8n_workflow"
    assert final_state["hitl_delegated_by"] == "elena.vance@example.com"


def test_fork_clears_authority_and_sla_metadata(tmp_path: Path) -> None:
    engine = _make_engine(tmp_path)
    src = engine.run_thread_sync(
        workspace_id="ws_fork_clear",
        message="Order #ORD-8841 arrived damaged on day 9, issue a $180 refund.",
    )
    tid = src["thread"]["thread_id"]
    completed = engine.resume_thread_sync(
        workspace_id="ws_fork_clear",
        thread_id=tid,
        decision="approved",
        reviewer_name="Ops Lead",
        authority_role="ops_lead",
        actor_type="human_user",
        actor_id="ops:1",
        source_system="studio_ui",
        delegated_by="vp.ops",
    )
    assert completed["checkpoints"][-1]["state"]["hitl_authority_role"] == "ops_lead"

    lookup_cp = next(cp for cp in completed["checkpoints"] if cp["node_name"] == "tool_lookup")
    forked = engine.fork_thread(
        workspace_id="ws_fork_clear",
        source_thread_id=tid,
        checkpoint_id=lookup_cp["checkpoint_id"],
        patch={"requested_amount_cents": 4_000, "customer_tier_override": "plus"},
        title="Cleared Authority Fork",
    )
    f_state = forked["checkpoints"][-1]["state"]
    assert forked["thread"]["outcome"] == "auto_approved"
    assert f_state.get("hitl_authority_role") is None
    assert f_state.get("hitl_actor_id") is None
    assert f_state.get("hitl_auth_method") is None
    assert f_state.get("hitl_delegated_by") is None
    assert f_state.get("assigned_team") is None
    assert f_state.get("sla_due_at") is None


def test_csv_export_neutralizes_new_authority_columns() -> None:
    client = TestClient(fastapi_app)
    headers = {"X-Workspace-Id": "ws_csv_v11"}
    created = client.post(
        "/api/threads",
        headers=headers,
        json={"message": "Order #ORD-8841 arrived damaged on day 9, issue a $180 refund."},
    )
    tid = created.json()["thread"]["thread_id"]
    resumed = client.post(
        f"/api/threads/{tid}/resume",
        headers=headers,
        json={
            "decision": "approved",
            "reviewer_name": "=CMD|calc",
            "actor_id": "+1+1",
            "delegated_by": "@evil()",
            "authority_role": "ops_lead",
            "source_system": "studio_ui",
        },
    )
    assert resumed.status_code == 200
    csv_resp = client.get(f"/api/threads/{tid}/export?format=csv", headers=headers)
    assert csv_resp.status_code == 200
    for col in (
        "assigned_team",
        "required_authority_role",
        "hitl_authority_role",
        "hitl_actor_type",
        "hitl_actor_id",
        "hitl_source_system",
        "hitl_auth_method",
        "hitl_delegated_by",
        "sla_due_at",
    ):
        assert col in csv_resp.text
    assert "'=CMD|calc" in csv_resp.text
    assert "'+1+1" in csv_resp.text
    assert "'@evil()" in csv_resp.text
    client.delete(f"/api/threads/{tid}", headers=headers)


def test_order_drift_blocks_stale_resume_with_409(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    test_settings = Settings(
        env="test",
        storage_mode="sqlite",
        sqlite_path=tmp_path / "drift.db",
        supabase_url="",
        supabase_anon_key="",
        database_url="",
        gemini_api_key="",
        gemini_model="gemini-2.5-flash",
        openai_api_key="",
        openai_model="gpt-4o-mini",
        webhook_url="",
        webhook_hmac_secret="",
        ip_salt="test-salt",
        allowed_origins=("http://localhost:3000",),
    )
    test_store = SqliteWalStore(test_settings.sqlite_path)
    test_engine = GraphOpsEngine(store=test_store, settings=test_settings)
    monkeypatch.setattr(server_mod, "settings", test_settings)
    monkeypatch.setattr(server_mod, "store", test_store)
    monkeypatch.setattr(server_mod, "engine", test_engine)

    ws = "ws_order_drift"
    paused = test_engine.run_thread_sync(
        workspace_id=ws,
        message="Order #ORD-8841 arrived damaged on day 9, issue a $180 refund.",
    )
    tid = paused["thread"]["thread_id"]
    orig_order = test_store.get_order(ws, "ORD-8841")
    assert orig_order is not None

    # Mutate underlying order to disputed while thread sits paused
    mutated = orig_order.model_copy(update={"status": "disputed"})
    test_store.upsert_order(ws, mutated)

    # Approved and modified resumes must be blocked with RuntimeError / HTTP 409
    with pytest.raises(RuntimeError, match="drift"):
        test_engine.resume_thread_sync(
            workspace_id=ws,
            thread_id=tid,
            decision="approved",
            reviewer_name="Ops Lead",
            authority_role="ops_lead",
        )

    client = TestClient(fastapi_app)
    resp_409 = client.post(
        f"/api/threads/{tid}/resume",
        headers={"X-Workspace-Id": ws},
        json={
            "decision": "modified",
            "reviewer_name": "Ops Lead",
            "authority_role": "ops_lead",
            "modified_amount_cents": 9_000,
        },
    )
    assert resp_409.status_code == 409
    assert "drift" in resp_409.json()["detail"].lower()
    assert test_engine.get_thread_detail(ws, tid)["thread"]["status"] == "interrupted"

    # Fork from tool_lookup re-evaluates against live disputed order -> finance_approvals
    lookup_cp = next(cp for cp in paused["checkpoints"] if cp["node_name"] == "tool_lookup")
    forked = test_engine.fork_thread(
        workspace_id=ws,
        source_thread_id=tid,
        checkpoint_id=lookup_cp["checkpoint_id"],
        patch={"order_id": "ORD-8841"},
    )
    assert forked["pending_interrupt"]["assigned_team"] == "finance_approvals"
    assert forked["pending_interrupt"]["required_authority_role"] == "finance_controller"

    # Rejecting the original stale thread is permitted ($0 disbursed)
    rejected = test_engine.resume_thread_sync(
        workspace_id=ws,
        thread_id=tid,
        decision="rejected",
        reviewer_name="Ops Lead",
        authority_role="ops_lead",
        reviewer_note="Order became disputed while paused.",
    )
    assert rejected["thread"]["status"] == "completed"
    assert rejected["thread"]["outcome"] == "rejected"


def test_legacy_v1_checkpoint_upcasts_cleanly(tmp_path: Path) -> None:
    # Pure upcaster leaves input intact and fills safe v1 defaults
    raw_v1 = {"thread_id": "thr_old", "user_message": "Refund $180", "order_id": "ORD-8841"}
    upcast = upcast_checkpoint_state(raw_v1)
    assert "schema_version" not in raw_v1
    assert upcast["schema_version"] == 1
    assert upcast["assigned_team"] is None
    assert upcast["hitl_authority_role"] is None
    assert upcast["order_state_hash"] is None

    engine = _make_engine(tmp_path)
    ws = "ws_v1_upcast"
    paused = engine.run_thread_sync(
        workspace_id=ws,
        message="Order #ORD-8841 arrived damaged on day 9, issue a $180 refund.",
    )
    tid = paused["thread"]["thread_id"]
    rows = engine.store.list_checkpoints(ws, tid, "", limit=200)
    head = rows[-1]

    # Strip v1.1 fields from persisted head state_json to simulate an old v1 row
    legacy_state = dict(head["state_json"])
    for key in (
        "schema_version",
        "order_state_hash",
        "assigned_team",
        "required_authority_role",
        "sla_due_at",
        "escalation_target_team",
        "hitl_authority_role",
        "hitl_actor_type",
        "hitl_actor_id",
        "hitl_source_system",
        "hitl_auth_method",
        "hitl_delegated_by",
        "hitl_resumed_at",
    ):
        legacy_state.pop(key, None)

    engine.store.put_checkpoint(
        workspace_id=ws,
        thread_id=tid,
        checkpoint_ns=str(head["checkpoint_ns"] or ""),
        checkpoint_id=str(head["checkpoint_id"]),
        parent_checkpoint_id=head["parent_checkpoint_id"],
        node_name=str(head["node_name"]),
        step_index=int(head["step_index"]),
        checkpoint_type=str(head["checkpoint_type"]),
        checkpoint_b64=str(head["checkpoint_b64"]),
        metadata_type=str(head["metadata_type"]),
        metadata_b64=str(head["metadata_b64"]),
        state_json=legacy_state,
        pending_interrupt=head["pending_interrupt"],
        duration_ms=int(head["duration_ms"] or 0),
    )

    detail = engine.get_thread_detail(ws, tid)
    assert detail["latest_state"]["schema_version"] == 1
    assert detail["latest_state"]["assigned_team"] is None
    assert detail["latest_state"]["order_state_hash"] is None

    tup = engine.checkpointer.get_tuple(
        {"configurable": {"workspace_id": ws, "thread_id": tid, "checkpoint_ns": ""}}
    )
    assert tup is not None
    assert "assigned_team" in tup.checkpoint["channel_values"]

    resumed = engine.resume_thread_sync(ws, tid, "approved", "Legacy Operator")
    assert resumed["thread"]["status"] == "completed"
    assert resumed["checkpoints"][-1]["state"]["hitl_auth_method"] == "legacy_unverified"


def test_authority_policy_snapshot_frozen_in_checkpoint(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    test_settings = Settings(
        env="test",
        storage_mode="sqlite",
        sqlite_path=tmp_path / "snap_v12.db",
        supabase_url="",
        supabase_anon_key="",
        database_url="",
        gemini_api_key="",
        gemini_model="gemini-2.5-flash",
        openai_api_key="",
        openai_model="gpt-4o-mini",
        webhook_url="",
        webhook_hmac_secret="",
        ip_salt="test-salt",
        allowed_origins=("http://localhost:3000",),
    )
    test_store = SqliteWalStore(test_settings.sqlite_path)
    test_engine = GraphOpsEngine(store=test_store, settings=test_settings)
    monkeypatch.setattr(server_mod, "settings", test_settings)
    monkeypatch.setattr(server_mod, "store", test_store)
    monkeypatch.setattr(server_mod, "engine", test_engine)

    ws = "ws_snap_v12"
    paused = test_engine.run_thread_sync(
        workspace_id=ws,
        message="Order #ORD-8841 arrived damaged on day 9, issue a $180 refund.",
    )
    tid = paused["thread"]["thread_id"]
    assert paused["checkpoints"][-1]["state"]["graph_version"] == GRAPH_TOPOLOGY_VERSION

    resumed = test_engine.resume_thread_sync(
        workspace_id=ws,
        thread_id=tid,
        decision="approved",
        reviewer_name="Ops Lead",
        authority_role="ops_lead",
        actor_type="human_user",
        source_system="studio_ui",
    )
    final_state = resumed["checkpoints"][-1]["state"]
    assert final_state["authority_policy_version"] == AUTHORITY_POLICY_VERSION
    assert final_state["hitl_role_cap_cents"] == ROLE_MAX_PAYOUT_CENTS["ops_lead"] == 50_000
    snap = final_state["hitl_policy_eval_snapshot"]
    assert snap["authority_policy_version"] == AUTHORITY_POLICY_VERSION
    assert snap["caller_role"] == "ops_lead"
    assert snap["caller_role_cap_cents"] == 50_000
    assert snap["required_role"] == "ops_lead"
    assert snap["evaluated_amount_cents"] == 18_000

    # Mutate live threshold table in memory; historical checkpoint snapshot must remain frozen
    monkeypatch.setitem(ROLE_MAX_PAYOUT_CENTS, "ops_lead", 25_000)
    reloaded = test_engine.get_thread_detail(ws, tid)["latest_state"]
    assert reloaded["hitl_role_cap_cents"] == 50_000
    assert reloaded["hitl_policy_eval_snapshot"]["caller_role_cap_cents"] == 50_000

    client = TestClient(fastapi_app)
    json_export = client.get(f"/api/threads/{tid}/export?format=json", headers={"X-Workspace-Id": ws})
    assert json_export.status_code == 200
    assert json_export.json()["latest_state"]["authority_policy_version"] == AUTHORITY_POLICY_VERSION
    assert json_export.json()["latest_state"]["hitl_role_cap_cents"] == 50_000

    csv_export = client.get(f"/api/threads/{tid}/export?format=csv", headers={"X-Workspace-Id": ws})
    assert csv_export.status_code == 200
    for col in ("graph_version", "authority_policy_version", "hitl_role_cap_cents"):
        assert col in csv_export.text
    assert AUTHORITY_POLICY_VERSION in csv_export.text
    assert "50000" in csv_export.text


def test_on_behalf_of_alias_normalizes_to_hitl_delegated_by(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    secret = "test-v12-on-behalf-secret"
    test_settings = Settings(
        env="test",
        storage_mode="sqlite",
        sqlite_path=tmp_path / "obo_cb.db",
        supabase_url="",
        supabase_anon_key="",
        database_url="",
        gemini_api_key="",
        gemini_model="gemini-2.5-flash",
        openai_api_key="",
        openai_model="gpt-4o-mini",
        webhook_url="",
        webhook_hmac_secret="",
        ip_salt="test-salt",
        allowed_origins=("http://localhost:3000",),
        resume_hmac_secret=secret,
        require_resume_auth=False,
        resume_timestamp_skew_sec=300,
    )
    test_store = SqliteWalStore(test_settings.sqlite_path)
    test_engine = GraphOpsEngine(store=test_store, settings=test_settings)
    monkeypatch.setattr(server_mod, "settings", test_settings)
    monkeypatch.setattr(server_mod, "store", test_store)
    monkeypatch.setattr(server_mod, "engine", test_engine)

    client = TestClient(fastapi_app)
    headers = {"X-Workspace-Id": "ws_obo_v12"}
    created = client.post(
        "/api/threads",
        headers=headers,
        json={"message": "Order #ORD-8841 arrived damaged on day 9, issue a $180 refund."},
    )
    tid = created.json()["thread"]["thread_id"]

    now_ts = int(time.time())
    payload = {
        "decision": "approved",
        "reviewer_name": "Delegate Bot",
        "actor_type": "webhook_callback",
        "actor_id": "slack:delegate-1",
        "authority_role": "ops_lead",
        "source_system": "slack_bridge",
        "on_behalf_of": "vp.finance@acme.test",
    }
    raw_body = json.dumps(payload).encode("utf-8")
    resp = client.post(
        f"/api/threads/{tid}/resume/callback",
        headers={
            **headers,
            "Content-Type": "application/json",
            "X-GraphOps-Timestamp": str(now_ts),
            "X-GraphOps-Signature-256": sign_inbound_hmac(raw_body, now_ts, secret),
        },
        content=raw_body,
    )
    assert resp.status_code == 200
    assert resp.json()["checkpoints"][-1]["state"]["hitl_delegated_by"] == "vp.finance@acme.test"


def test_graph_topology_mismatch_blocks_incompatible_resume_with_409(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    test_settings = Settings(
        env="test",
        storage_mode="sqlite",
        sqlite_path=tmp_path / "topo_v12.db",
        supabase_url="",
        supabase_anon_key="",
        database_url="",
        gemini_api_key="",
        gemini_model="gemini-2.5-flash",
        openai_api_key="",
        openai_model="gpt-4o-mini",
        webhook_url="",
        webhook_hmac_secret="",
        ip_salt="test-salt",
        allowed_origins=("http://localhost:3000",),
    )
    test_store = SqliteWalStore(test_settings.sqlite_path)
    test_engine = GraphOpsEngine(store=test_store, settings=test_settings)
    monkeypatch.setattr(server_mod, "settings", test_settings)
    monkeypatch.setattr(server_mod, "store", test_store)
    monkeypatch.setattr(server_mod, "engine", test_engine)

    ws = "ws_topo_v12"
    paused = test_engine.run_thread_sync(
        workspace_id=ws,
        message="Order #ORD-8841 arrived damaged on day 9, issue a $180 refund.",
    )
    tid = paused["thread"]["thread_id"]
    head = test_store.list_checkpoints(ws, tid, "", limit=200)[-1]
    outdated_state = {**head["state_json"], "graph_version": "graph-v1-outdated999"}
    test_store.put_checkpoint(
        workspace_id=ws,
        thread_id=tid,
        checkpoint_ns=str(head["checkpoint_ns"] or ""),
        checkpoint_id=str(head["checkpoint_id"]),
        parent_checkpoint_id=head["parent_checkpoint_id"],
        node_name=str(head["node_name"]),
        step_index=int(head["step_index"]),
        checkpoint_type=str(head["checkpoint_type"]),
        checkpoint_b64=str(head["checkpoint_b64"]),
        metadata_type=str(head["metadata_type"]),
        metadata_b64=str(head["metadata_b64"]),
        state_json=outdated_state,
        pending_interrupt=head["pending_interrupt"],
        duration_ms=int(head["duration_ms"] or 0),
    )

    client = TestClient(fastapi_app)
    blocked = client.post(
        f"/api/threads/{tid}/resume",
        headers={"X-Workspace-Id": ws},
        json={"decision": "approved", "reviewer_name": "Ops Lead", "authority_role": "ops_lead"},
    )
    assert blocked.status_code == 409
    assert "topology changed" in blocked.json()["detail"].lower()
    assert test_engine.get_thread_detail(ws, tid)["thread"]["status"] == "interrupted"

    lookup_cp = next(cp for cp in paused["checkpoints"] if cp["node_name"] == "tool_lookup")
    forked = test_engine.fork_thread(
        workspace_id=ws,
        source_thread_id=tid,
        checkpoint_id=lookup_cp["checkpoint_id"],
        patch={"requested_amount_cents": 4_000, "customer_tier_override": "plus"},
        title="Upgraded Topology Fork",
    )
    f_state = forked["checkpoints"][-1]["state"]
    assert forked["thread"]["status"] == "completed"
    assert forked["thread"]["outcome"] == "auto_approved"
    assert f_state["graph_version"] == GRAPH_TOPOLOGY_VERSION
    assert f_state["authority_policy_version"] is None
    assert f_state["hitl_role_cap_cents"] is None
    assert f_state["hitl_policy_eval_snapshot"] is None


def test_v2_checkpoint_without_v3_snapshot_fields_upcasts_cleanly(tmp_path: Path) -> None:
    engine = _make_engine(tmp_path)
    ws = "ws_v2_to_v3"
    paused = engine.run_thread_sync(
        workspace_id=ws,
        message="Order #ORD-8841 arrived damaged on day 9, issue a $180 refund.",
    )
    tid = paused["thread"]["thread_id"]
    head = engine.store.list_checkpoints(ws, tid, "", limit=200)[-1]

    v2_state = dict(head["state_json"])
    v2_state["schema_version"] = 2
    for key in (
        "graph_version",
        "authority_policy_version",
        "hitl_role_cap_cents",
        "hitl_policy_eval_snapshot",
    ):
        v2_state.pop(key, None)

    engine.store.put_checkpoint(
        workspace_id=ws,
        thread_id=tid,
        checkpoint_ns=str(head["checkpoint_ns"] or ""),
        checkpoint_id=str(head["checkpoint_id"]),
        parent_checkpoint_id=head["parent_checkpoint_id"],
        node_name=str(head["node_name"]),
        step_index=int(head["step_index"]),
        checkpoint_type=str(head["checkpoint_type"]),
        checkpoint_b64=str(head["checkpoint_b64"]),
        metadata_type=str(head["metadata_type"]),
        metadata_b64=str(head["metadata_b64"]),
        state_json=v2_state,
        pending_interrupt=head["pending_interrupt"],
        duration_ms=int(head["duration_ms"] or 0),
    )

    detail = engine.get_thread_detail(ws, tid)
    assert detail["latest_state"]["schema_version"] == 2
    assert detail["latest_state"]["graph_version"] is None
    assert detail["latest_state"]["authority_policy_version"] is None
    assert detail["latest_state"]["hitl_role_cap_cents"] is None
    assert detail["latest_state"]["hitl_policy_eval_snapshot"] is None

    resumed = engine.resume_thread_sync(ws, tid, "approved", "Ops Lead", authority_role="ops_lead")
    assert resumed["thread"]["status"] == "completed"
    final_state = resumed["checkpoints"][-1]["state"]
    assert final_state["authority_policy_version"] == AUTHORITY_POLICY_VERSION
    assert final_state["hitl_role_cap_cents"] == 50_000


def test_hitl_resume_emits_and_verifies_tool_approval_receipt(tmp_path: Path) -> None:
    engine = _make_engine(tmp_path)
    ws = "ws_rcpt_v13"
    paused = engine.run_thread_sync(
        workspace_id=ws,
        message="Order #ORD-8841 arrived damaged on day 9, issue a $180 refund.",
    )
    tid = paused["thread"]["thread_id"]
    resumed = engine.resume_thread_sync(
        workspace_id=ws,
        thread_id=tid,
        decision="approved",
        reviewer_name="Ops Lead",
        authority_role="ops_lead",
        actor_type="human_user",
        actor_id="ops:lead-1",
        source_system="studio_ui",
    )
    assert resumed["thread"]["status"] == "completed"
    assert resumed["thread"]["outcome"] == "approved"
    final_state = resumed["checkpoints"][-1]["state"]
    observations = final_state["tool_observations"]
    tool_names = [obs["tool_name"] for obs in observations]
    assert "record_hitl_approval_receipt" in tool_names
    assert "issue_ledger_adjustment" in tool_names
    assert tool_names.index("record_hitl_approval_receipt") < tool_names.index("issue_ledger_adjustment")
    rcpt = next(obs for obs in observations if obs["tool_name"] == "record_hitl_approval_receipt")
    assert rcpt["status"] == "ok"
    assert final_state["hitl_approval_payload_hash"] == rcpt["data"]["payload_digest"]
    assert final_state["approved_amount_cents"] == 18_000


def test_post_execute_fork_strips_parent_receipt_and_forces_fresh_interrupt(
    tmp_path: Path,
) -> None:
    engine = _make_engine(tmp_path)
    ws = "ws_fork_rcpt_v13"
    paused = engine.run_thread_sync(
        workspace_id=ws,
        message="Order #ORD-8841 arrived damaged on day 9, issue a $180 refund.",
    )
    parent_tid = paused["thread"]["thread_id"]
    completed = engine.resume_thread_sync(
        workspace_id=ws,
        thread_id=parent_tid,
        decision="approved",
        reviewer_name="Ops Lead",
        authority_role="ops_lead",
        actor_type="human_user",
        actor_id="ops:lead-1",
        source_system="studio_ui",
    )
    assert completed["thread"]["outcome"] == "approved"
    parent_rcpt = next(
        obs
        for obs in completed["checkpoints"][-1]["state"]["tool_observations"]
        if obs["tool_name"] == "record_hitl_approval_receipt"
    )
    exec_cp = next(cp for cp in completed["checkpoints"] if cp["node_name"] == "execute")

    forked = engine.fork_thread(
        workspace_id=ws,
        source_thread_id=parent_tid,
        checkpoint_id=exec_cp["checkpoint_id"],
        title="Post-Execute Fork Audit",
    )
    child_tid = forked["thread"]["thread_id"]
    assert child_tid != parent_tid
    assert forked["thread"]["status"] == "interrupted"
    assert forked["pending_interrupt"] is not None

    child_obs = forked["checkpoints"][-1]["state"]["tool_observations"]
    assert not any(
        obs["tool_name"] in ("issue_ledger_adjustment", "record_hitl_approval_receipt")
        for obs in child_obs
    )
    assert forked["checkpoints"][-1]["state"]["approved_amount_cents"] == 0
    assert forked["checkpoints"][-1]["state"]["hitl_approval_payload_hash"] is None

    # Resuming the child produces a fresh receipt bound to the child thread_id
    child_resumed = engine.resume_thread_sync(
        workspace_id=ws,
        thread_id=child_tid,
        decision="approved",
        reviewer_name="Ops Lead",
        authority_role="ops_lead",
        actor_type="human_user",
        actor_id="ops:lead-1",
        source_system="studio_ui",
    )
    assert child_resumed["thread"]["status"] == "completed"
    child_rcpt = next(
        obs
        for obs in child_resumed["checkpoints"][-1]["state"]["tool_observations"]
        if obs["tool_name"] == "record_hitl_approval_receipt"
    )
    assert child_rcpt["data"]["thread_id"] == child_tid
    assert child_rcpt["data"]["payload_digest"] != parent_rcpt["data"]["payload_digest"]


def test_execute_node_fails_closed_when_approval_receipt_missing_or_tampered(
    tmp_path: Path,
) -> None:
    engine = _make_engine(tmp_path)
    ws = "ws_tamper_v13"

    # Case A: Missing tool-written receipt with typed hitl_decision='approved'
    paused_a = engine.run_thread_sync(
        workspace_id=ws,
        message="Order #ORD-8841 arrived damaged on day 9, issue a $180 refund.",
    )
    tid_a = paused_a["thread"]["thread_id"]
    cfg_a = engine._config(ws, tid_a)
    engine.graph.update_state(
        cfg_a,
        {
            "hitl_decision": "approved",
            "hitl_reviewer": "Spoofed Operator",
            "hitl_actor_id": "spoof:1",
            "approved_amount_cents": 18_000,
            "hitl_approval_payload_hash": None,
            "next_node": "execute",
        },
        as_node="hitl_pause",
    )
    out_a = engine.graph.invoke(None, cfg_a)
    assert out_a["outcome"] == "blocked_unverified_approval"
    assert out_a["approved_amount_cents"] == 0
    assert not any(obs["tool_name"] == "issue_ledger_adjustment" for obs in out_a["tool_observations"])
    assert any(
        obs["tool_name"] == "verify_approval_receipt" and obs["status"] == "blocked"
        for obs in out_a["tool_observations"]
    )
    assert "blocked at $0.00" in out_a["final_response"].lower()

    # Case B: Tampered receipt digest mismatch (e.g. amount bumped after receipt creation)
    paused_b = engine.run_thread_sync(
        workspace_id=ws,
        message="Order #ORD-8841 arrived damaged on day 9, issue a $180 refund.",
    )
    tid_b = paused_b["thread"]["thread_id"]
    cfg_b = engine._config(ws, tid_b)
    engine.graph.update_state(
        cfg_b,
        {
            "hitl_decision": "approved",
            "hitl_reviewer": "Ops Lead",
            "hitl_actor_id": "ops:1",
            "approved_amount_cents": 18_000,
            "hitl_approval_payload_hash": "0" * 64,
            "tool_observations": [
                {
                    "tool_name": "record_hitl_approval_receipt",
                    "input_summary": "tampered",
                    "output_summary": "tampered",
                    "data": {"payload_digest": "f" * 64},
                    "status": "ok",
                }
            ],
            "next_node": "execute",
        },
        as_node="hitl_pause",
    )
    out_b = engine.graph.invoke(None, cfg_b)
    assert out_b["outcome"] == "blocked_unverified_approval"
    assert out_b["approved_amount_cents"] == 0
    assert not any(obs["tool_name"] == "issue_ledger_adjustment" for obs in out_b["tool_observations"])


def test_auto_approved_cannot_bypass_effective_auto_limit_in_execute_node(
    tmp_path: Path,
) -> None:
    engine = _make_engine(tmp_path)
    ws = "ws_autolimit_v13"
    paused = engine.run_thread_sync(
        workspace_id=ws,
        message="Order #ORD-8841 arrived damaged on day 9, issue a $180 refund.",
    )
    tid = paused["thread"]["thread_id"]
    cfg = engine._config(ws, tid)
    engine.graph.update_state(
        cfg,
        {
            "hitl_required": False,
            "hitl_decision": None,
            "effective_auto_limit_cents": 5_000,
            "requested_amount_cents": 12_000,
            "approved_amount_cents": 0,
            "next_node": "execute",
        },
        as_node="action_guard",
    )
    out = engine.graph.invoke(None, cfg)
    assert out["outcome"] == "blocked_unverified_approval"
    assert out["approved_amount_cents"] == 0
    assert not any(obs["tool_name"] == "issue_ledger_adjustment" for obs in out["tool_observations"])
    assert any(
        obs["tool_name"] == "verify_approval_receipt" and obs["status"] == "blocked"
        for obs in out["tool_observations"]
    )


def test_policy_blast_radius_simulation_is_non_mutating(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    test_settings = Settings(
        env="test",
        storage_mode="sqlite",
        sqlite_path=tmp_path / "sim_v14.db",
        supabase_url="",
        supabase_anon_key="",
        database_url="",
        gemini_api_key="",
        gemini_model="gemini-2.5-flash",
        openai_api_key="",
        openai_model="gpt-4o-mini",
        webhook_url="",
        webhook_hmac_secret="",
        ip_salt="test-salt",
        allowed_origins=("http://localhost:3000",),
    )
    test_store = SqliteWalStore(test_settings.sqlite_path)
    test_engine = GraphOpsEngine(store=test_store, settings=test_settings)
    monkeypatch.setattr(server_mod, "settings", test_settings)
    monkeypatch.setattr(server_mod, "store", test_store)
    monkeypatch.setattr(server_mod, "engine", test_engine)

    ws = "ws_sim_v14"
    auto = test_engine.run_thread_sync(
        workspace_id=ws,
        message="Order #ORD-9012 arrived faulty on day 5. Refund $38.50.",
        order_id="ORD-9012",
        requested_amount_cents=3_850,
    )
    tid = auto["thread"]["thread_id"]
    assert auto["thread"]["outcome"] == "auto_approved"

    client = TestClient(fastapi_app)
    resp = client.post(
        "/api/policies/simulate-impact",
        headers={"X-Workspace-Id": ws},
        json={
            "policy_code": "POL-REF-02",
            "title": "Tighter Automated Refund Cap",
            "content": "Lower standard auto-approval limit from $50.00 to $25.00.",
            "category": "refund",
            "policy_window_days": 30,
            "auto_limit_cents": 2_500,
            "limit": 25,
        },
    )
    assert resp.status_code == 200
    data = resp.json()
    assert data["threads_evaluated"] == 1
    assert data["auto_to_hitl_count"] == 1
    assert data["hitl_to_auto_count"] == 0
    assert data["exposure_delta_cents"] == -3_850
    assert data["rows"][0]["baseline_outcome"] == "auto_approved"
    assert data["rows"][0]["candidate_outcome"] == "hitl_pause"

    # Stored thread must remain completely untouched
    stored_after = test_engine.get_thread_detail(ws, tid)
    assert stored_after["thread"]["outcome"] == "auto_approved"
    assert stored_after["latest_state"]["approved_amount_cents"] == 3_850


def test_compensate_completed_thread_requires_finance_and_prevents_double_reversal(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    test_settings = Settings(
        env="test",
        storage_mode="sqlite",
        sqlite_path=tmp_path / "comp_v14.db",
        supabase_url="",
        supabase_anon_key="",
        database_url="",
        gemini_api_key="",
        gemini_model="gemini-2.5-flash",
        openai_api_key="",
        openai_model="gpt-4o-mini",
        webhook_url="",
        webhook_hmac_secret="",
        ip_salt="test-salt",
        allowed_origins=("http://localhost:3000",),
    )
    test_store = SqliteWalStore(test_settings.sqlite_path)
    test_engine = GraphOpsEngine(store=test_store, settings=test_settings)
    monkeypatch.setattr(server_mod, "settings", test_settings)
    monkeypatch.setattr(server_mod, "store", test_store)
    monkeypatch.setattr(server_mod, "engine", test_engine)

    ws = "ws_comp_v14"
    paused = test_engine.run_thread_sync(
        workspace_id=ws,
        message="Order #ORD-8841 arrived damaged on day 9, issue a $180 refund.",
    )
    tid = paused["thread"]["thread_id"]
    completed = test_engine.resume_thread_sync(
        workspace_id=ws,
        thread_id=tid,
        decision="approved",
        reviewer_name="Ops Lead",
        authority_role="ops_lead",
    )
    assert completed["thread"]["outcome"] == "approved"

    client = TestClient(fastapi_app)
    headers = {"X-Workspace-Id": ws}

    # ops_lead must receive 403
    denied = client.post(
        f"/api/threads/{tid}/compensate",
        headers=headers,
        json={
            "reviewer_name": "Ops Lead",
            "reason": "Duplicate bank settlement detected.",
            "authority_role": "ops_lead",
        },
    )
    assert denied.status_code == 403

    # finance_controller succeeds
    ok = client.post(
        f"/api/threads/{tid}/compensate",
        headers=headers,
        json={
            "reviewer_name": "Finance Controller",
            "reason": "Duplicate bank settlement detected.",
            "authority_role": "finance_controller",
        },
    )
    assert ok.status_code == 200
    detail = ok.json()
    assert detail["thread"]["outcome"] == "compensated"
    assert detail["latest_state"]["approved_amount_cents"] == 0
    assert detail["latest_state"]["compensated_from_cents"] == 18_000
    assert any(
        obs["tool_name"] == "reverse_ledger_adjustment"
        for obs in detail["latest_state"]["tool_observations"]
    )

    # Double reversal must fail with 409 Conflict
    second = client.post(
        f"/api/threads/{tid}/compensate",
        headers=headers,
        json={
            "reviewer_name": "Finance Controller",
            "reason": "Retry reversal attempt.",
            "authority_role": "finance_controller",
        },
    )
    assert second.status_code == 409


def test_blue_green_registered_graph_version_drains_cleanly(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    test_settings = Settings(
        env="test",
        storage_mode="sqlite",
        sqlite_path=tmp_path / "bg_v14.db",
        supabase_url="",
        supabase_anon_key="",
        database_url="",
        gemini_api_key="",
        gemini_model="gemini-2.5-flash",
        openai_api_key="",
        openai_model="gpt-4o-mini",
        webhook_url="",
        webhook_hmac_secret="",
        ip_salt="test-salt",
        allowed_origins=("http://localhost:3000",),
    )
    test_store = SqliteWalStore(test_settings.sqlite_path)
    test_engine = GraphOpsEngine(store=test_store, settings=test_settings)
    compat_graph = test_engine._compile_graph()
    test_engine.register_graph_version("graph-v1-compat-001", compat_graph)
    monkeypatch.setattr(server_mod, "settings", test_settings)
    monkeypatch.setattr(server_mod, "store", test_store)
    monkeypatch.setattr(server_mod, "engine", test_engine)

    ws = "ws_bg_v14"
    paused = test_engine.run_thread_sync(
        workspace_id=ws,
        message="Order #ORD-8841 arrived damaged on day 9, issue a $180 refund.",
    )
    tid = paused["thread"]["thread_id"]
    head = test_store.list_checkpoints(ws, tid, "", limit=200)[-1]
    test_store.put_checkpoint(
        workspace_id=ws,
        thread_id=tid,
        checkpoint_ns=str(head["checkpoint_ns"] or ""),
        checkpoint_id=str(head["checkpoint_id"]),
        parent_checkpoint_id=head["parent_checkpoint_id"],
        node_name=str(head["node_name"]),
        step_index=int(head["step_index"]),
        checkpoint_type=str(head["checkpoint_type"]),
        checkpoint_b64=str(head["checkpoint_b64"]),
        metadata_type=str(head["metadata_type"]),
        metadata_b64=str(head["metadata_b64"]),
        state_json={**head["state_json"], "graph_version": "graph-v1-compat-001"},
        pending_interrupt=head["pending_interrupt"],
        duration_ms=int(head["duration_ms"] or 0),
    )

    resumed = test_engine.resume_thread_sync(
        workspace_id=ws,
        thread_id=tid,
        decision="approved",
        reviewer_name="Ops Lead",
        authority_role="ops_lead",
    )
    assert resumed["thread"]["status"] == "completed"
    assert resumed["checkpoints"][-1]["state"]["resumed_via_graph_version"] == "graph-v1-compat-001"


def test_keyring_hmac_validates_key_id_and_bound_source_system(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    slack_secret = "slack-keyring-secret-v14"
    test_settings = Settings(
        env="test",
        storage_mode="sqlite",
        sqlite_path=tmp_path / "kr_v14.db",
        supabase_url="",
        supabase_anon_key="",
        database_url="",
        gemini_api_key="",
        gemini_model="gemini-2.5-flash",
        openai_api_key="",
        openai_model="gpt-4o-mini",
        webhook_url="",
        webhook_hmac_secret="",
        ip_salt="test-salt",
        allowed_origins=("http://localhost:3000",),
        resume_keyring={
            "key_slack_prod": {"secret": slack_secret, "source_system": "slack_bridge"},
        },
    )
    test_store = SqliteWalStore(test_settings.sqlite_path)
    test_engine = GraphOpsEngine(store=test_store, settings=test_settings)
    monkeypatch.setattr(server_mod, "settings", test_settings)
    monkeypatch.setattr(server_mod, "store", test_store)
    monkeypatch.setattr(server_mod, "engine", test_engine)

    client = TestClient(fastapi_app)
    headers = {"X-Workspace-Id": "ws_kr_v14"}
    paused = client.post(
        "/api/threads",
        headers=headers,
        json={"message": "Order #ORD-8841 arrived damaged on day 9, issue a $180 refund."},
    )
    tid = paused.json()["thread"]["thread_id"]
    now_ts = int(time.time())

    base_payload = {
        "decision": "approved",
        "reviewer_name": "Slack Approver",
        "actor_type": "webhook_callback",
        "actor_id": "slack:U12345",
        "authority_role": "ops_lead",
        "source_system": "slack_bridge",
    }
    raw_ok = json.dumps(base_payload).encode("utf-8")

    # 1. Unknown key_id -> 401
    unknown = client.post(
        f"/api/threads/{tid}/resume/callback",
        headers={
            **headers,
            "Content-Type": "application/json",
            "X-GraphOps-Key-Id": "key_unknown",
            "X-GraphOps-Timestamp": str(now_ts),
            "X-GraphOps-Signature-256": sign_inbound_hmac(raw_ok, now_ts, slack_secret),
        },
        content=raw_ok,
    )
    assert unknown.status_code == 401

    # 2. Valid key_id with mismatched source_system -> 403
    wrong_src = json.dumps({**base_payload, "source_system": "n8n_workflow"}).encode("utf-8")
    mismatch = client.post(
        f"/api/threads/{tid}/resume/callback",
        headers={
            **headers,
            "Content-Type": "application/json",
            "X-GraphOps-Key-Id": "key_slack_prod",
            "X-GraphOps-Timestamp": str(now_ts),
            "X-GraphOps-Signature-256": sign_inbound_hmac(wrong_src, now_ts, slack_secret),
        },
        content=wrong_src,
    )
    assert mismatch.status_code == 403

    # 3. Valid key_id + matching source_system -> 200
    ok = client.post(
        f"/api/threads/{tid}/resume/callback",
        headers={
            **headers,
            "Content-Type": "application/json",
            "X-GraphOps-Key-Id": "key_slack_prod",
            "X-GraphOps-Timestamp": str(now_ts),
            "X-GraphOps-Signature-256": sign_inbound_hmac(raw_ok, now_ts, slack_secret),
        },
        content=raw_ok,
    )
    assert ok.status_code == 200
    assert ok.json()["thread"]["outcome"] == "approved"


def test_scoped_single_use_resume_token_blocks_replay_and_cross_thread(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    test_settings = Settings(
        env="test",
        storage_mode="sqlite",
        sqlite_path=tmp_path / "tok_v14.db",
        supabase_url="",
        supabase_anon_key="",
        database_url="",
        gemini_api_key="",
        gemini_model="gemini-2.5-flash",
        openai_api_key="",
        openai_model="gpt-4o-mini",
        webhook_url="",
        webhook_hmac_secret="",
        ip_salt="test-salt",
        allowed_origins=("http://localhost:3000",),
        resume_hmac_secret="scoped-token-test-secret-v14",
    )
    test_store = SqliteWalStore(test_settings.sqlite_path)
    test_engine = GraphOpsEngine(store=test_store, settings=test_settings)
    monkeypatch.setattr(server_mod, "settings", test_settings)
    monkeypatch.setattr(server_mod, "store", test_store)
    monkeypatch.setattr(server_mod, "engine", test_engine)

    client = TestClient(fastapi_app)
    headers = {"X-Workspace-Id": "ws_tok_v14"}
    t1 = client.post(
        "/api/threads",
        headers=headers,
        json={"message": "Order #ORD-8841 arrived damaged on day 9, issue a $180 refund."},
    ).json()["thread"]["thread_id"]
    t2 = client.post(
        "/api/threads",
        headers=headers,
        json={"message": "Order #ORD-8841 arrived damaged on day 9, issue a $180 refund."},
    ).json()["thread"]["thread_id"]

    issued = client.post(
        f"/api/threads/{t1}/resume-token",
        headers=headers,
        json={"authority_role": "ops_lead", "source_system": "slack_bridge", "ttl_seconds": 600},
    )
    assert issued.status_code == 200
    tok = issued.json()["token"]
    jti = issued.json()["jti"]

    # Cross-thread reuse must fail with 401
    cross = client.post(
        f"/api/threads/{t2}/resume/token",
        headers=headers,
        json={"token": tok, "decision": "approved", "reviewer_name": "Slack Ops"},
    )
    assert cross.status_code == 401

    # First consumption succeeds
    ok = client.post(
        f"/api/threads/{t1}/resume/token",
        headers=headers,
        json={"token": tok, "decision": "approved", "reviewer_name": "Slack Ops"},
    )
    assert ok.status_code == 200
    final_state = ok.json()["checkpoints"][-1]["state"]
    assert final_state["hitl_auth_method"] == "scoped_token"
    assert final_state["hitl_consumed_jti"] == jti

    # Replay must fail with 409 Conflict
    replay = client.post(
        f"/api/threads/{t1}/resume/token",
        headers=headers,
        json={"token": tok, "decision": "approved", "reviewer_name": "Slack Ops"},
    )
    assert replay.status_code == 409


def test_list_threads_exposes_team_and_sla_status_for_queue_filtering(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    test_settings = Settings(
        env="test",
        storage_mode="sqlite",
        sqlite_path=tmp_path / "list_v14.db",
        supabase_url="",
        supabase_anon_key="",
        database_url="",
        gemini_api_key="",
        gemini_model="gemini-2.5-flash",
        openai_api_key="",
        openai_model="gpt-4o-mini",
        webhook_url="",
        webhook_hmac_secret="",
        ip_salt="test-salt",
        allowed_origins=("http://localhost:3000",),
    )
    test_store = SqliteWalStore(test_settings.sqlite_path)
    test_engine = GraphOpsEngine(store=test_store, settings=test_settings)
    monkeypatch.setattr(server_mod, "settings", test_settings)
    monkeypatch.setattr(server_mod, "store", test_store)
    monkeypatch.setattr(server_mod, "engine", test_engine)

    client = TestClient(fastapi_app)
    headers = {"X-Workspace-Id": "ws_list_v14"}
    client.post(
        "/api/threads",
        headers=headers,
        json={"message": "Order #ORD-8841 arrived damaged on day 9, issue a $180 refund."},
    )
    listing = client.get("/api/threads", headers=headers)
    assert listing.status_code == 200
    threads = listing.json()["threads"]
    assert len(threads) == 1
    assert threads[0]["assigned_team"] == "operations_leads"
    assert threads[0]["required_authority_role"] == "ops_lead"
    assert threads[0]["sla_due_at"] is not None
    assert threads[0]["sla_status"]["sla_state"] in ("on_time", "at_risk", "breached")


def test_fork_from_compensated_thread_clears_compensation_and_reversal_records(
    tmp_path: Path,
) -> None:
    engine = _make_engine(tmp_path)
    ws = "ws_fork_comp_v14"
    paused = engine.run_thread_sync(
        workspace_id=ws,
        message="Order #ORD-8841 arrived damaged on day 9, issue a $180 refund.",
    )
    parent_tid = paused["thread"]["thread_id"]
    engine.resume_thread_sync(
        workspace_id=ws,
        thread_id=parent_tid,
        decision="approved",
        reviewer_name="Ops Lead",
        authority_role="ops_lead",
    )
    comp = engine.compensate_thread(
        workspace_id=ws,
        thread_id=parent_tid,
        reviewer_name="Finance Controller",
        reason="Chargeback settled externally.",
        authority_role="finance_controller",
    )
    assert comp["thread"]["outcome"] == "compensated"
    comp_cp = comp["checkpoints"][-1]
    assert comp_cp["node_name"] == "compensate"

    forked = engine.fork_thread(
        workspace_id=ws,
        source_thread_id=parent_tid,
        checkpoint_id=comp_cp["checkpoint_id"],
        title="Fork From Compensated",
    )
    assert forked["thread"]["status"] == "interrupted"
    f_state = forked["checkpoints"][-1]["state"]
    assert f_state.get("compensated_from_cents") is None
    assert f_state.get("compensation_reason") is None
    assert f_state.get("compensated_by") is None
    assert f_state.get("compensated_at") is None
    assert not any(
        obs["tool_name"] in ("reverse_ledger_adjustment", "issue_ledger_adjustment")
        for obs in f_state["tool_observations"]
    )


def test_resume_token_requires_hmac_when_auth_enforced_and_no_prod_demo_fallback(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    secret = "token-issuer-hmac-secret-sec"
    test_settings = Settings(
        env="test",
        storage_mode="sqlite",
        sqlite_path=tmp_path / "tok_sec.db",
        supabase_url="",
        supabase_anon_key="",
        database_url="",
        gemini_api_key="",
        gemini_model="gemini-2.5-flash",
        openai_api_key="",
        openai_model="gpt-4o-mini",
        webhook_url="",
        webhook_hmac_secret="",
        ip_salt="test-salt",
        allowed_origins=("http://localhost:3000",),
        resume_hmac_secret=secret,
        require_resume_auth=True,
        enable_demo_scoped_tokens=True,
    )
    test_store = SqliteWalStore(test_settings.sqlite_path)
    test_engine = GraphOpsEngine(store=test_store, settings=test_settings)
    monkeypatch.setattr(server_mod, "settings", test_settings)
    monkeypatch.setattr(server_mod, "store", test_store)
    monkeypatch.setattr(server_mod, "engine", test_engine)

    client = TestClient(fastapi_app)
    headers = {"X-Workspace-Id": "ws_tok_sec"}
    tid = client.post(
        "/api/threads",
        headers=headers,
        json={"message": "Order #ORD-8841 arrived damaged on day 9, issue a $180 refund."},
    ).json()["thread"]["thread_id"]

    payload = {
        "authority_role": "finance_controller",
        "source_system": "slack_bridge",
        "ttl_seconds": 600,
    }
    raw_body = json.dumps(payload).encode("utf-8")

    # 1. Unauthenticated mint request must be rejected with 401
    unauth = client.post(
        f"/api/threads/{tid}/resume-token",
        headers={**headers, "Content-Type": "application/json"},
        content=raw_body,
    )
    assert unauth.status_code == 401

    # 2. Validly HMAC-signed mint request succeeds
    now_ts = int(time.time())
    signed = client.post(
        f"/api/threads/{tid}/resume-token",
        headers={
            **headers,
            "Content-Type": "application/json",
            "X-GraphOps-Timestamp": str(now_ts),
            "X-GraphOps-Signature-256": sign_inbound_hmac(raw_body, now_ts, secret),
        },
        content=raw_body,
    )
    assert signed.status_code == 200
    assert signed.json()["token"]
    assert signed.json()["demo_mode"] is False

    # 3. Production env must never fall back to ip_salt demo secret even if enable_demo_scoped_tokens=True
    prod_settings = Settings(
        env="production",
        storage_mode="sqlite",
        sqlite_path=tmp_path / "tok_prod.db",
        supabase_url="",
        supabase_anon_key="",
        database_url="",
        gemini_api_key="",
        gemini_model="gemini-2.5-flash",
        openai_api_key="",
        openai_model="gpt-4o-mini",
        webhook_url="",
        webhook_hmac_secret="",
        ip_salt="prod-salt",
        allowed_origins=("http://localhost:3000",),
        resume_hmac_secret="",
        enable_demo_scoped_tokens=True,
    )
    prod_engine = GraphOpsEngine(store=SqliteWalStore(prod_settings.sqlite_path), settings=prod_settings)
    assert prod_engine._resolve_scoped_token_secret() == ("", False)


def test_compensate_requires_finance_controller_even_when_auth_flag_false(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    test_settings = Settings(
        env="test",
        storage_mode="sqlite",
        sqlite_path=tmp_path / "comp_sec.db",
        supabase_url="",
        supabase_anon_key="",
        database_url="",
        gemini_api_key="",
        gemini_model="gemini-2.5-flash",
        openai_api_key="",
        openai_model="gpt-4o-mini",
        webhook_url="",
        webhook_hmac_secret="",
        ip_salt="test-salt",
        allowed_origins=("http://localhost:3000",),
        require_resume_auth=False,
    )
    test_store = SqliteWalStore(test_settings.sqlite_path)
    test_engine = GraphOpsEngine(store=test_store, settings=test_settings)
    monkeypatch.setattr(server_mod, "settings", test_settings)
    monkeypatch.setattr(server_mod, "store", test_store)
    monkeypatch.setattr(server_mod, "engine", test_engine)

    ws = "ws_comp_sec"
    auto = test_engine.run_thread_sync(
        workspace_id=ws,
        message="Order #ORD-9012 arrived faulty on day 5. Refund $38.50.",
        order_id="ORD-9012",
        requested_amount_cents=3_850,
    )
    tid = auto["thread"]["thread_id"]
    client = TestClient(fastapi_app)
    resp = client.post(
        f"/api/threads/{tid}/compensate",
        headers={"X-Workspace-Id": ws},
        json={
            "reviewer_name": "Unprivileged Caller",
            "reason": "Attempted reversal without finance role.",
        },
    )
    assert resp.status_code == 403
    assert test_engine.get_thread_detail(ws, tid)["thread"]["outcome"] == "auto_approved"


def test_callback_malformed_json_with_key_id_returns_401_before_400(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    test_settings = Settings(
        env="test",
        storage_mode="sqlite",
        sqlite_path=tmp_path / "cb_sec.db",
        supabase_url="",
        supabase_anon_key="",
        database_url="",
        gemini_api_key="",
        gemini_model="gemini-2.5-flash",
        openai_api_key="",
        openai_model="gpt-4o-mini",
        webhook_url="",
        webhook_hmac_secret="",
        ip_salt="test-salt",
        allowed_origins=("http://localhost:3000",),
        resume_keyring={
            "key_slack_prod": {"secret": "valid-secret", "source_system": "slack_bridge"},
        },
    )
    test_store = SqliteWalStore(test_settings.sqlite_path)
    test_engine = GraphOpsEngine(store=test_store, settings=test_settings)
    monkeypatch.setattr(server_mod, "settings", test_settings)
    monkeypatch.setattr(server_mod, "store", test_store)
    monkeypatch.setattr(server_mod, "engine", test_engine)

    client = TestClient(fastapi_app)
    resp = client.post(
        "/api/threads/thr_dummy1234/resume/callback",
        headers={
            "X-Workspace-Id": "ws_cb_sec",
            "Content-Type": "application/json",
            "X-GraphOps-Key-Id": "key_slack_prod",
            "X-GraphOps-Timestamp": str(int(time.time())),
            "X-GraphOps-Signature-256": "sha256=" + "0" * 64,
        },
        content=b"{malformed-json",
    )
    assert resp.status_code == 401


def test_v2_parallel_send_workers_merge_without_overwrite(tmp_path: Path) -> None:
    engine = _make_engine(tmp_path)
    ws = "ws_v2_parallel"
    paused = engine.run_thread_sync(
        workspace_id=ws,
        message="Order #ORD-8841 arrived damaged on day 9, issue a $180 refund.",
    )
    latest_state = paused["checkpoints"][-1]["state"]
    findings = latest_state["parallel_findings"]
    branches = {f["branch"] for f in findings}
    assert branches == {
        "fraud_velocity_check",
        "carrier_claim_check",
        "customer_tenure_check",
    }
    visited = latest_state["visited_nodes"]
    assert "risk_aggregator" in visited
    assert visited.index("risk_aggregator") < visited.index("action_guard")
    obs_branches = {
        obs["data"]["branch"]
        for obs in latest_state["tool_observations"]
        if obs["tool_name"] == "parallel_risk_check"
    }
    assert obs_branches == branches

    # Verify parallel risk_delta propagates into action_guard risk_score instead of being overwritten
    elevated = engine.run_thread_sync(
        workspace_id=ws,
        message="Order #ORD-8120 arrived damaged, issue a $42 refund.",
    )
    elev_state = elevated["checkpoints"][-1]["state"]
    elev_deltas = round(
        sum(float(f.get("risk_delta") or 0.0) for f in elev_state["parallel_findings"]),
        3,
    )
    assert elev_deltas > 0.0
    elev_order = OrderRecord(**elev_state["order_snapshot"])
    elev_clauses = elev_state["retrieved_clauses"]
    elev_window, elev_limit = resolve_effective_policy_bounds(
        intent=elev_state["intent"],
        user_message=elev_state["user_message"],
        clauses=elev_clauses,
        prior_refunds_90d=elev_order.prior_refunds_90d,
    )
    _, base_risk, _ = evaluate_policy_guard(
        intent=elev_state["intent"],
        requested_amount_cents=int(elev_state["requested_amount_cents"]),
        order=elev_order,
        effective_tier=elev_order.customer_tier,
        policy_window_days=elev_window,
        top_cosine_score=float(elev_clauses[0]["cosine_score"]) if elev_clauses else 0.0,
        auto_limit_cents=elev_limit,
        policy_override_note=elev_state.get("policy_override_note"),
        negative_amount_detected=has_negative_amount(elev_state["user_message"]),
    )
    expected_risk = round(min(1.0, base_risk + elev_deltas), 3)
    assert elev_state["risk_score"] == expected_risk
    assert elev_state["risk_score"] > base_risk


def test_fork_wipes_parallel_findings_and_dual_control_state(tmp_path: Path) -> None:
    engine = _make_engine(tmp_path)
    ws = "ws_v2_fork_dc"
    p1 = engine.run_thread_sync(
        workspace_id=ws,
        message="Order #ORD-9920 hardware failed on day 6, refund $1,250.00.",
    )
    assert p1["thread"]["status"] == "interrupted"
    assert p1["pending_interrupt"]["dual_control_required"] is True
    assert p1["pending_interrupt"]["approval_stage"] == "awaiting_first"
    tid = p1["thread"]["thread_id"]

    # Clear stage 1 -> pauses at Gate 2
    p2 = engine.resume_thread_sync(
        workspace_id=ws,
        thread_id=tid,
        decision="approved",
        reviewer_name="Elena Vance",
        authority_role="finance_controller",
        actor_id="fc:elena",
    )
    assert p2["thread"]["status"] == "interrupted"
    assert p2["thread"]["outcome"] == "awaiting_second_signoff"
    assert p2["pending_interrupt"]["approval_stage"] == "awaiting_second"

    # Fork from second_hitl_pause checkpoint: must wipe dual-control fields & parallel_findings & receipts
    stage2_cp = p2["checkpoints"][-1]
    forked = engine.fork_thread(
        workspace_id=ws,
        source_thread_id=tid,
        checkpoint_id=stage2_cp["checkpoint_id"],
        patch={"order_id": "ORD-9012", "requested_amount_cents": 3_850, "customer_tier_override": "plus"},
        title="Downgraded Fork",
    )
    f_state = forked["checkpoints"][-1]["state"]
    assert forked["thread"]["outcome"] == "auto_approved"
    assert f_state.get("dual_control_required") is False
    assert f_state.get("first_approver_actor_id") is None
    assert f_state.get("first_approval_receipt_hash") is None
    assert f_state.get("second_approver_actor_id") is None
    assert not any(
        obs["tool_name"] in ("record_hitl_approval_receipt", "parallel_risk_check")
        and obs.get("data", {}).get("stage") == "stage_1"
        for obs in f_state["tool_observations"]
    )


def test_dual_control_requires_two_distinct_approvers_and_cap_guard(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    test_settings = Settings(
        env="test",
        storage_mode="sqlite",
        sqlite_path=tmp_path / "dc_v2.db",
        supabase_url="",
        supabase_anon_key="",
        database_url="",
        gemini_api_key="",
        gemini_model="gemini-2.5-flash",
        openai_api_key="",
        openai_model="gpt-4o-mini",
        webhook_url="",
        webhook_hmac_secret="",
        ip_salt="test-salt",
        allowed_origins=("http://localhost:3000",),
    )
    test_store = SqliteWalStore(test_settings.sqlite_path)
    test_engine = GraphOpsEngine(store=test_store, settings=test_settings)
    monkeypatch.setattr(server_mod, "settings", test_settings)
    monkeypatch.setattr(server_mod, "store", test_store)
    monkeypatch.setattr(server_mod, "engine", test_engine)

    client = TestClient(fastapi_app)
    headers = {"X-Workspace-Id": "ws_dc_v2"}
    created = client.post(
        "/api/threads",
        headers=headers,
        json={"message": "Order #ORD-9920 enterprise hardware failed. Refund $1,250.00."},
    )
    assert created.status_code == 200
    tid = created.json()["thread"]["thread_id"]
    assert created.json()["pending_interrupt"]["dual_control_required"] is True

    # Stage 1: Finance Controller modifies cap down to $1,000.00
    s1 = client.post(
        f"/api/threads/{tid}/resume",
        headers=headers,
        json={
            "decision": "modified",
            "reviewer_name": "Elena Vance",
            "actor_id": "fc:elena",
            "authority_role": "finance_controller",
            "modified_amount_cents": 100_000,
        },
    )
    assert s1.status_code == 200
    assert s1.json()["thread"]["status"] == "interrupted"
    assert s1.json()["thread"]["outcome"] == "awaiting_second_signoff"

    # Stage 2a: Non-finance_controller -> 403
    bad_role = client.post(
        f"/api/threads/{tid}/resume",
        headers=headers,
        json={
            "decision": "approved",
            "reviewer_name": "Ops Lead",
            "actor_id": "ops:bob",
            "authority_role": "ops_lead",
        },
    )
    assert bad_role.status_code == 403

    # Stage 2b: Same actor ID as stage 1 -> 403 (4-Eyes!)
    same_actor = client.post(
        f"/api/threads/{tid}/resume",
        headers=headers,
        json={
            "decision": "approved",
            "reviewer_name": "Elena Vance",
            "actor_id": "fc:elena",
            "authority_role": "finance_controller",
        },
    )
    assert same_actor.status_code == 403
    assert "distinct" in same_actor.json()["detail"].lower()

    # Stage 2c: Raising payout above stage-1 cap -> 400
    bump_amt = client.post(
        f"/api/threads/{tid}/resume",
        headers=headers,
        json={
            "decision": "modified",
            "reviewer_name": "Marcus Holloway",
            "actor_id": "fc:marcus",
            "authority_role": "finance_controller",
            "modified_amount_cents": 120_000,
        },
    )
    assert bump_amt.status_code == 400

    # Stage 2d: Distinct finance_controller lowering/keeping cap succeeds with chained receipts
    ok = client.post(
        f"/api/threads/{tid}/resume",
        headers=headers,
        json={
            "decision": "modified",
            "reviewer_name": "Marcus Holloway",
            "actor_id": "fc:marcus",
            "authority_role": "finance_controller",
            "modified_amount_cents": 95_000,
        },
    )
    assert ok.status_code == 200
    final_state = ok.json()["checkpoints"][-1]["state"]
    assert ok.json()["thread"]["status"] == "completed"
    assert final_state["approval_stage"] == "quorum_met"
    assert final_state["approved_amount_cents"] == 95_000
    assert final_state["first_approver_actor_id"] == "fc:elena"
    assert final_state["second_approver_actor_id"] == "fc:marcus"
    rcpts = [
        o for o in final_state["tool_observations"] if o["tool_name"] == "record_hitl_approval_receipt"
    ]
    assert len(rcpts) == 2
    assert rcpts[1]["data"]["first_approval_receipt_hash"] == rcpts[0]["data"]["payload_digest"]


def test_dual_control_tampered_stage_receipt_fails_closed(tmp_path: Path) -> None:
    engine = _make_engine(tmp_path)
    ws = "ws_dc_tamper"
    p1 = engine.run_thread_sync(
        workspace_id=ws,
        message="Order #ORD-9920 hardware failed on day 6, refund $1,250.00.",
    )
    tid = p1["thread"]["thread_id"]
    p2 = engine.resume_thread_sync(
        workspace_id=ws,
        thread_id=tid,
        decision="approved",
        reviewer_name="Elena Vance",
        authority_role="finance_controller",
        actor_id="fc:elena",
    )
    assert p2["pending_interrupt"]["approval_stage"] == "awaiting_second"

    cfg = engine._config(ws, tid)
    engine.graph.update_state(
        cfg,
        {
            "hitl_decision": "approved",
            "hitl_reviewer": "Marcus Holloway",
            "hitl_actor_id": "fc:marcus",
            "second_approver_actor_id": "fc:marcus",
            "approval_stage": "quorum_met",
            "approved_amount_cents": 125_000,
            "hitl_approval_payload_hash": "a" * 64,
            "next_node": "execute",
        },
        as_node="second_hitl_pause",
    )
    out = engine.graph.invoke(None, cfg)
    assert out["outcome"] == "blocked_unverified_approval"
    assert out["approved_amount_cents"] == 0
    assert not any(o["tool_name"] == "issue_ledger_adjustment" for o in out["tool_observations"])

    # Even with a structurally valid chained stage-2 receipt, exceeding first_approved_amount_cents must fail closed
    p3 = engine.run_thread_sync(
        workspace_id=ws,
        message="Order #ORD-9920 hardware failed on day 6, refund $1,250.00.",
    )
    tid3 = p3["thread"]["thread_id"]
    p4 = engine.resume_thread_sync(
        workspace_id=ws,
        thread_id=tid3,
        decision="approved",
        reviewer_name="Elena Vance",
        authority_role="finance_controller",
        actor_id="fc:elena",
    )
    s4 = p4["checkpoints"][-1]["state"]
    escalated_amt = int(s4["first_approved_amount_cents"]) + 5_000
    forged_rec, forged_digest = build_approval_receipt_record(
        thread_id=tid3,
        order_id=s4["order_id"],
        approved_amount_cents=escalated_amt,
        order_state_hash=s4["order_state_hash"],
        decision="approved",
        actor_id="fc:marcus",
        authority_policy_version=s4.get("authority_policy_version"),
        first_approval_receipt_hash=s4.get("first_approval_receipt_hash"),
        stage="stage_2",
    )
    cfg3 = engine._config(ws, tid3)
    engine.graph.update_state(
        cfg3,
        {
            "hitl_decision": "approved",
            "hitl_reviewer": "Marcus Holloway",
            "hitl_actor_id": "fc:marcus",
            "second_approver_actor_id": "fc:marcus",
            "approval_stage": "quorum_met",
            "approved_amount_cents": escalated_amt,
            "hitl_approval_payload_hash": forged_digest,
            "tool_observations": [*list(s4["tool_observations"]), forged_rec.model_dump()],
            "next_node": "execute",
        },
        as_node="second_hitl_pause",
    )
    out3 = engine.graph.invoke(None, cfg3)
    assert out3["outcome"] == "blocked_unverified_approval"
    assert out3["approved_amount_cents"] == 0
    assert not any(o["tool_name"] == "issue_ledger_adjustment" for o in out3["tool_observations"])
    assert any(
        o["tool_name"] == "verify_approval_receipt"
        and o["status"] == "blocked"
        and "stage-1 cap" in o["output_summary"].lower()
        for o in out3["tool_observations"]
    )


def test_atomic_cas_claim_and_idempotency_key_replay_semantics(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    test_settings = Settings(
        env="test",
        storage_mode="sqlite",
        sqlite_path=tmp_path / "cas_v2.db",
        supabase_url="",
        supabase_anon_key="",
        database_url="",
        gemini_api_key="",
        gemini_model="gemini-2.5-flash",
        openai_api_key="",
        openai_model="gpt-4o-mini",
        webhook_url="",
        webhook_hmac_secret="",
        ip_salt="test-salt",
        allowed_origins=("http://localhost:3000",),
    )
    test_store = SqliteWalStore(test_settings.sqlite_path)
    test_engine = GraphOpsEngine(store=test_store, settings=test_settings)
    monkeypatch.setattr(server_mod, "settings", test_settings)
    monkeypatch.setattr(server_mod, "store", test_store)
    monkeypatch.setattr(server_mod, "engine", test_engine)

    ws = "ws_cas_v2"
    paused = test_engine.run_thread_sync(
        workspace_id=ws,
        message="Order #ORD-8841 arrived damaged on day 9, issue a $180 refund.",
    )
    tid = paused["thread"]["thread_id"]
    head_id = paused["checkpoints"][-1]["checkpoint_id"]

    # Direct CAS double-claim test
    ok1, err1 = test_store.claim_thread_for_resume(ws, tid, head_id)
    assert ok1 is True and err1 is None
    ok2, err2 = test_store.claim_thread_for_resume(ws, tid, head_id)
    assert ok2 is False and err2 is not None

    # Restore interrupted status to test HTTP Idempotency-Key semantics
    th = test_store.get_thread(ws, tid)
    assert th is not None
    test_store.upsert_thread(ws, th.model_copy(update={"status": "interrupted"}))

    client = TestClient(fastapi_app)
    payload = {
        "decision": "approved",
        "reviewer_name": "Ops Lead",
        "authority_role": "ops_lead",
    }
    r1 = client.post(
        f"/api/threads/{tid}/resume",
        headers={"X-Workspace-Id": ws, "Idempotency-Key": "idem-key-123"},
        json=payload,
    )
    assert r1.status_code == 200

    # Same key + same payload returns cached 200 without 409
    r2 = client.post(
        f"/api/threads/{tid}/resume",
        headers={"X-Workspace-Id": ws, "Idempotency-Key": "idem-key-123"},
        json=payload,
    )
    assert r2.status_code == 200
    assert r2.json()["thread"]["thread_id"] == tid

    # Same key + different payload returns 409
    r3 = client.post(
        f"/api/threads/{tid}/resume",
        headers={"X-Workspace-Id": ws, "Idempotency-Key": "idem-key-123"},
        json={**payload, "decision": "rejected"},
    )
    assert r3.status_code == 409


def test_webhook_delivery_log_records_failures_and_retry_validates_ssrf(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    attempts_seen: list[str] = []

    def _fake_send(url: str, secret: str, payload: dict, timeout: float = 4.0) -> tuple[bool, str]:
        attempts_seen.append(url)
        if len(attempts_seen) == 1:
            return False, "HTTP 502"
        return True, "HTTP 200"

    monkeypatch.setattr("graphops.graph.send_escalation_webhook", _fake_send)
    monkeypatch.setattr("graphops.graph.validate_webhook_url", lambda u: (u.startswith("https://"), "Blocked non-HTTPS"))

    test_settings = Settings(
        env="test",
        storage_mode="sqlite",
        sqlite_path=tmp_path / "whd_v2.db",
        supabase_url="",
        supabase_anon_key="",
        database_url="",
        gemini_api_key="",
        gemini_model="gemini-2.5-flash",
        openai_api_key="",
        openai_model="gpt-4o-mini",
        webhook_url="https://hooks.example.com/alert?token=supersecret#frag",
        webhook_hmac_secret="hook-sec",
        ip_salt="test-salt",
        allowed_origins=("http://localhost:3000",),
    )
    test_store = SqliteWalStore(test_settings.sqlite_path)
    test_engine = GraphOpsEngine(store=test_store, settings=test_settings)
    monkeypatch.setattr(server_mod, "settings", test_settings)
    monkeypatch.setattr(server_mod, "store", test_store)
    monkeypatch.setattr(server_mod, "engine", test_engine)

    ws = "ws_whd_v2"
    paused = test_engine.run_thread_sync(
        workspace_id=ws,
        message="Order #ORD-8841 arrived damaged on day 9, issue a $180 refund.",
    )
    tid = paused["thread"]["thread_id"]
    client = TestClient(fastapi_app)
    listed = client.get(f"/api/threads/{tid}/webhooks", headers={"X-Workspace-Id": ws})
    assert listed.status_code == 200
    deliveries = listed.json()["deliveries"]
    assert len(deliveries) == 1
    d = deliveries[0]
    assert d["status"] == "failed"
    assert d["http_status"] == 502
    assert "supersecret" not in d["target_url_redacted"]
    assert d["target_url_redacted"] == "https://hooks.example.com/alert"

    retried = client.post(
        f"/api/webhooks/{d['delivery_id']}/retry",
        headers={"X-Workspace-Id": ws},
    )
    assert retried.status_code == 200
    rd = retried.json()["delivery"]
    assert rd["status"] == "delivered"
    assert rd["attempts"] == 2
    assert rd["http_status"] == 200

    # SSRF validation blocks retry when webhook URL switches to http://
    bad_settings = Settings(
        env="test",
        storage_mode="sqlite",
        sqlite_path=test_settings.sqlite_path,
        supabase_url="",
        supabase_anon_key="",
        database_url="",
        gemini_api_key="",
        gemini_model="gemini-2.5-flash",
        openai_api_key="",
        openai_model="gpt-4o-mini",
        webhook_url="http://127.0.0.1/evil",
        webhook_hmac_secret="hook-sec",
        ip_salt="test-salt",
        allowed_origins=("http://localhost:3000",),
    )
    bad_engine = GraphOpsEngine(store=test_store, settings=bad_settings)
    monkeypatch.setattr(server_mod, "settings", bad_settings)
    monkeypatch.setattr(server_mod, "engine", bad_engine)
    blocked = client.post(
        f"/api/webhooks/{d['delivery_id']}/retry",
        headers={"X-Workspace-Id": ws},
    )
    assert blocked.status_code == 400


def test_checkpoint_compaction_prunes_dedups_and_hydrates_reads_and_forks(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    test_settings = Settings(
        env="test",
        storage_mode="sqlite",
        sqlite_path=tmp_path / "cmp_v2.db",
        supabase_url="",
        supabase_anon_key="",
        database_url="",
        gemini_api_key="",
        gemini_model="gemini-2.5-flash",
        openai_api_key="",
        openai_model="gpt-4o-mini",
        webhook_url="",
        webhook_hmac_secret="",
        ip_salt="test-salt",
        allowed_origins=("http://localhost:3000",),
    )
    test_store = SqliteWalStore(test_settings.sqlite_path)
    test_engine = GraphOpsEngine(store=test_store, settings=test_settings)
    monkeypatch.setattr(server_mod, "settings", test_settings)
    monkeypatch.setattr(server_mod, "store", test_store)
    monkeypatch.setattr(server_mod, "engine", test_engine)

    client = TestClient(fastapi_app)
    ws = "ws_cmp_v2"
    headers = {"X-Workspace-Id": ws}

    # Interrupted threads must return 409 Conflict
    paused = test_engine.run_thread_sync(
        workspace_id=ws,
        message="Order #ORD-8841 arrived damaged on day 9, issue a $180 refund.",
    )
    tid = paused["thread"]["thread_id"]
    deny = client.post(f"/api/threads/{tid}/compact", headers=headers)
    assert deny.status_code == 409

    # Complete thread, then compact
    test_engine.resume_thread_sync(ws, tid, "approved", "Ops Lead", authority_role="ops_lead")
    before_cps = test_store.list_checkpoints(ws, tid, "", limit=200)
    res = client.post(f"/api/threads/{tid}/compact", headers=headers)
    assert res.status_code == 200
    body = res.json()
    assert body["kept_checkpoints"] <= len(before_cps)
    assert body["reclaimed_bytes"] > 0

    # Raw stored non-head checkpoints contain $blob_ref pointers, while read API hydrates transparently
    after_raw = test_store.list_checkpoints(ws, tid, "", limit=200)
    has_blob_ref = any(
        isinstance(r["state_json"].get("retrieved_clauses"), dict)
        and "$blob_ref" in r["state_json"]["retrieved_clauses"]
        for r in after_raw[:-1]
    )
    assert has_blob_ref is True

    detail = test_engine.get_thread_detail(ws, tid)
    assert all(
        not (
            isinstance(cp["state"].get("retrieved_clauses"), dict)
            and "$blob_ref" in cp["state"]["retrieved_clauses"]
        )
        for cp in detail["checkpoints"]
    )

    # Signed compliance bundle export works
    bundle_resp = client.get(f"/api/threads/{tid}/export?format=signed_bundle", headers=headers)
    assert bundle_resp.status_code == 200
    bundle = bundle_resp.json()
    assert bundle["bundle_sha256"]
    assert bundle["signature_alg"] == "SHA256-UNKEYED-DEMO"


def test_v1_paused_checkpoint_drains_cleanly_on_v2_runtime(tmp_path: Path) -> None:
    engine = _make_engine(tmp_path)
    ws = "ws_v1_drain"
    # Simulate a thread created and paused on the legacy v1 linear topology
    assert V1_GRAPH_TOPOLOGY_VERSION != GRAPH_TOPOLOGY_VERSION
    assert V1_GRAPH_TOPOLOGY_VERSION in engine._graph_builders

    tid = "thr_v1legacy01"
    cfg = engine._config(ws, tid)
    initial_v1 = {
        "schema_version": 5,
        "graph_version": V1_GRAPH_TOPOLOGY_VERSION,
        "thread_id": tid,
        "workspace_id": ws,
        "user_message": "Order #ORD-8841 arrived damaged on day 9, issue a $180 refund.",
        "order_id": "ORD-8841",
        "requested_amount_cents": 18_000,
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
    engine.store.ensure_workspace(ws)
    for _ in engine._stream_graph_execution(
        workspace_id=ws,
        thread_id=tid,
        graph_input=initial_v1,
        title="Legacy v1 Paused",
        initial_message=initial_v1["user_message"],
        compiled_graph=engine.v1_graph,
    ):
        pass

    paused = engine.get_thread_detail(ws, tid)
    assert paused["thread"]["status"] == "interrupted"
    assert paused["latest_state"]["graph_version"] == V1_GRAPH_TOPOLOGY_VERSION

    # Resume through v2 engine; must drain cleanly via v1 registered builder
    resumed = engine.resume_thread_sync(
        workspace_id=ws,
        thread_id=tid,
        decision="approved",
        reviewer_name="Ops Lead",
        authority_role="ops_lead",
    )
    assert resumed["thread"]["status"] == "completed"
    assert resumed["checkpoints"][-1]["state"]["resumed_via_graph_version"] == V1_GRAPH_TOPOLOGY_VERSION
    assert "risk_aggregator" not in resumed["checkpoints"][-1]["state"]["visited_nodes"]
    assert cfg["configurable"]["thread_id"] == tid


def test_oidc_hs256_mode_enforces_jwt_claims_and_fails_closed_in_prod(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    jwt_secret = "super-secret-oidc-hs256-key-v20"
    test_settings = Settings(
        env="test",
        storage_mode="sqlite",
        sqlite_path=tmp_path / "oidc_v2.db",
        supabase_url="",
        supabase_anon_key="",
        database_url="",
        gemini_api_key="",
        gemini_model="gemini-2.5-flash",
        openai_api_key="",
        openai_model="gpt-4o-mini",
        webhook_url="",
        webhook_hmac_secret="",
        ip_salt="test-salt",
        allowed_origins=("http://localhost:3000",),
        auth_mode="oidc_hs256",
        jwt_secret=jwt_secret,
        jwt_issuer="https://idp.example.test",
        jwt_audience="graphops-api",
    )
    test_store = SqliteWalStore(test_settings.sqlite_path)
    test_engine = GraphOpsEngine(store=test_store, settings=test_settings)
    monkeypatch.setattr(server_mod, "settings", test_settings)
    monkeypatch.setattr(server_mod, "store", test_store)
    monkeypatch.setattr(server_mod, "engine", test_engine)

    client = TestClient(fastapi_app)
    ws = "ws_oidc_v2"
    tid = client.post(
        "/api/threads",
        headers={"X-Workspace-Id": ws},
        json={"message": "Order #ORD-8841 arrived damaged on day 9, issue a $180 refund."},
    ).json()["thread"]["thread_id"]

    # Missing Bearer JWT -> 401
    no_jwt = client.post(
        f"/api/threads/{tid}/resume",
        headers={"X-Workspace-Id": ws},
        json={"decision": "approved", "reviewer_name": "Self Asserted", "authority_role": "finance_controller"},
    )
    assert no_jwt.status_code == 401

    # Valid JWT for support_l2 attempting to spoof finance_controller in body -> 403!
    now = int(time.time())
    # Non-numeric exp claim must return 401 (never unhandled 500)
    bad_exp_jwt = sign_hs256_jwt(
        {
            "sub": "oidc:bad-exp",
            "role": "ops_lead",
            "iss": "https://idp.example.test",
            "aud": "graphops-api",
            "exp": "not-a-number",
        },
        jwt_secret,
    )
    bad_exp_resp = client.post(
        f"/api/threads/{tid}/resume",
        headers={"X-Workspace-Id": ws, "Authorization": f"Bearer {bad_exp_jwt}"},
        json={"decision": "approved", "reviewer_name": "Bad Exp"},
    )
    assert bad_exp_resp.status_code == 401
    assert "malformed jwt numeric claim" in bad_exp_resp.json()["detail"].lower()

    low_jwt = sign_hs256_jwt(
        {
            "sub": "oidc:alice",
            "role": "support_l2",
            "iss": "https://idp.example.test",
            "aud": "graphops-api",
            "exp": now + 300,
        },
        jwt_secret,
    )
    spoof = client.post(
        f"/api/threads/{tid}/resume",
        headers={"X-Workspace-Id": ws, "Authorization": f"Bearer {low_jwt}"},
        json={"decision": "approved", "reviewer_name": "Alice", "authority_role": "finance_controller"},
    )
    assert spoof.status_code == 403

    # Valid JWT for ops_lead succeeds and records verified sub & oidc_jwt auth method
    ops_jwt = sign_hs256_jwt(
        {
            "sub": "oidc:ops-lead-9",
            "role": "ops_lead",
            "iss": "https://idp.example.test",
            "aud": "graphops-api",
            "exp": now + 300,
        },
        jwt_secret,
    )
    ok = client.post(
        f"/api/threads/{tid}/resume",
        headers={"X-Workspace-Id": ws, "Authorization": f"Bearer {ops_jwt}"},
        json={"decision": "approved", "reviewer_name": "Ops Lead"},
    )
    assert ok.status_code == 200
    final_state = ok.json()["checkpoints"][-1]["state"]
    assert final_state["hitl_actor_id"] == "oidc:ops-lead-9"
    assert final_state["hitl_authority_role"] == "ops_lead"
    assert final_state["hitl_auth_method"] == "oidc_jwt"

    # Production without jwt_secret fails closed with 503
    prod_settings = Settings(
        env="production",
        storage_mode="sqlite",
        sqlite_path=tmp_path / "oidc_prod.db",
        supabase_url="",
        supabase_anon_key="",
        database_url="",
        gemini_api_key="",
        gemini_model="gemini-2.5-flash",
        openai_api_key="",
        openai_model="gpt-4o-mini",
        webhook_url="",
        webhook_hmac_secret="",
        ip_salt="prod-salt",
        allowed_origins=("http://localhost:3000",),
        auth_mode="oidc_hs256",
        jwt_secret="",
    )
    monkeypatch.setattr(server_mod, "settings", prod_settings)
    fail503 = client.post(
        f"/api/threads/{tid}/resume",
        headers={"X-Workspace-Id": ws},
        json={"decision": "approved", "reviewer_name": "Ops Lead"},
    )
    assert fail503.status_code == 503
