"""End-to-end pytest suite for graphops LangGraph runtime, RAG, HITL, forking, and API."""

from __future__ import annotations

from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from graphops.config import Settings
from graphops.graph import GraphOpsEngine
from graphops.rag import retrieve_policy_clauses
from graphops.server import app as fastapi_app
from graphops.store import SqliteWalStore
from graphops.tools import classify_intent_deterministic, extract_amount_cents, extract_order_id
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
    assert classify_intent_deterministic("Under SLA-P1-CREDIT downtime outage") == "sla_credit"
    assert classify_intent_deterministic("Duplicate charge billing dispute") == "billing_dispute"
    assert classify_intent_deterministic("Damaged parcel refund please") == "refund"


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
