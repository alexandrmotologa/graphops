"""FastAPI REST and Server-Sent Events server for graphops."""

from __future__ import annotations

import csv
import io
import json
from collections.abc import Iterator
from typing import Any

from fastapi import FastAPI, Header, HTTPException, Query, Request, Response
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import StreamingResponse

from graphops.config import (
    AUTO_APPROVAL_LIMIT_CENTS,
    EMBEDDING_MODEL_ID,
    MAX_GRAPH_STEPS,
    POLICY_CODE_RE,
    RRF_K,
    THREAD_ID_RE,
    load_settings,
    validate_workspace_id,
)
from graphops.graph import GRAPH_EDGES, GRAPH_NODES, GraphOpsEngine, format_sse_event
from graphops.rag import retrieve_policy_clauses
from graphops.seed import SCENARIO_PRESETS
from graphops.state import (
    CreatePolicyRequest,
    ForkThreadRequest,
    PolicySearchRequest,
    ResumeThreadRequest,
    RunThreadRequest,
)
from graphops.store import build_store

settings = load_settings()
store = build_store(settings)
engine = GraphOpsEngine(store=store, settings=settings)

app = FastAPI(
    title="graphops API",
    version="0.1.0",
    description="Stateful LangGraph multi-agent runtime with checkpointing, hybrid RAG, interrupt() HITL gates, and time-travel forking.",
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=list(settings.allowed_origins),
    allow_credentials=False,
    allow_methods=["GET", "POST", "PUT", "DELETE", "OPTIONS"],
    allow_headers=["Content-Type", "X-Workspace-Id"],
)


@app.middleware("http")
async def security_headers_middleware(request: Request, call_next):
    response = await call_next(request)
    response.headers.setdefault("X-Content-Type-Options", "nosniff")
    response.headers.setdefault("Referrer-Policy", "strict-origin-when-cross-origin")
    response.headers.setdefault("X-Frame-Options", "DENY")
    return response


def _resolve_workspace(x_workspace_id: str | None) -> str:
    try:
        return validate_workspace_id(x_workspace_id)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc


def _validate_thread_id(thread_id: str) -> str:
    if not THREAD_ID_RE.match(thread_id):
        raise HTTPException(status_code=400, detail="Invalid thread_id format.")
    return thread_id


def _csv_safe(value: Any) -> Any:
    if isinstance(value, str) and value and value[0] in ("=", "+", "-", "@", "\t", "\r"):
        return "'" + value
    return value


def _client_ip(request: Request) -> str:
    if settings.env == "production":
        forwarded = request.headers.get("x-forwarded-for", "")
        if forwarded:
            return forwarded.split(",")[0].strip()
    return request.client.host if request.client else "127.0.0.1"


@app.get("/api/health")
def health() -> dict[str, Any]:
    return {
        "status": "ok",
        "service": "graphops",
        "storage_backend": store.backend_name,
        "embedding_model": EMBEDDING_MODEL_ID,
        "llm_configured": settings.has_llm_key,
        "auto_approval_limit_cents": AUTO_APPROVAL_LIMIT_CENTS,
        "max_graph_steps": MAX_GRAPH_STEPS,
        "rrf_k": RRF_K,
    }


@app.get("/api/topology")
def get_topology() -> dict[str, Any]:
    return {
        "nodes": GRAPH_NODES,
        "edges": GRAPH_EDGES,
        "auto_approval_limit_cents": AUTO_APPROVAL_LIMIT_CENTS,
        "max_graph_steps": MAX_GRAPH_STEPS,
        "rrf_k": RRF_K,
    }


@app.get("/api/scenarios")
def list_scenarios() -> dict[str, Any]:
    return {"scenarios": [s.model_dump() for s in SCENARIO_PRESETS]}


@app.get("/api/threads")
def list_threads(
    limit: int = Query(default=50, ge=1, le=200),
    x_workspace_id: str | None = Header(default=None),
) -> dict[str, Any]:
    ws = _resolve_workspace(x_workspace_id)
    store.ensure_workspace(ws)
    threads = store.list_threads(ws, limit=limit)
    return {"workspace_id": ws, "threads": [t.model_dump() for t in threads]}


@app.get("/api/threads/{thread_id}")
def get_thread(
    thread_id: str,
    x_workspace_id: str | None = Header(default=None),
) -> dict[str, Any]:
    ws = _resolve_workspace(x_workspace_id)
    tid = _validate_thread_id(thread_id)
    try:
        return engine.get_thread_detail(ws, tid)
    except LookupError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc


@app.delete("/api/threads/{thread_id}")
def delete_thread(
    thread_id: str,
    x_workspace_id: str | None = Header(default=None),
) -> dict[str, Any]:
    ws = _resolve_workspace(x_workspace_id)
    tid = _validate_thread_id(thread_id)
    deleted = store.delete_thread(ws, tid)
    if not deleted:
        raise HTTPException(status_code=404, detail="Thread not found.")
    return {"deleted": True, "thread_id": tid}


@app.post("/api/threads")
def create_thread(
    body: RunThreadRequest,
    request: Request,
    x_workspace_id: str | None = Header(default=None),
) -> dict[str, Any]:
    ws = _resolve_workspace(x_workspace_id)
    return engine.run_thread_sync(
        workspace_id=ws,
        message=body.message,
        title=body.title,
        scenario_key=body.scenario_key,
        order_id=body.order_id,
        requested_amount_cents=body.requested_amount_cents,
        client_ip=_client_ip(request),
    )


@app.post("/api/threads/stream")
def create_thread_stream(
    body: RunThreadRequest,
    request: Request,
    x_workspace_id: str | None = Header(default=None),
) -> StreamingResponse:
    ws = _resolve_workspace(x_workspace_id)
    ip = _client_ip(request)

    def event_iter() -> Iterator[str]:
        try:
            for item in engine.start_thread_stream(
                workspace_id=ws,
                message=body.message,
                title=body.title,
                scenario_key=body.scenario_key,
                order_id=body.order_id,
                requested_amount_cents=body.requested_amount_cents,
                client_ip=ip,
            ):
                yield format_sse_event(item["event"], item["data"])
        except Exception as exc:
            yield format_sse_event("error", {"detail": str(exc)})

    return StreamingResponse(
        event_iter(),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache, no-transform",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no",
        },
    )


@app.post("/api/threads/{thread_id}/resume")
def resume_thread(
    thread_id: str,
    body: ResumeThreadRequest,
    request: Request,
    x_workspace_id: str | None = Header(default=None),
) -> dict[str, Any]:
    ws = _resolve_workspace(x_workspace_id)
    tid = _validate_thread_id(thread_id)
    try:
        return engine.resume_thread_sync(
            workspace_id=ws,
            thread_id=tid,
            decision=body.decision,
            reviewer_name=body.reviewer_name,
            reviewer_note=body.reviewer_note or "",
            modified_amount_cents=body.modified_amount_cents,
            expected_checkpoint_id=body.expected_checkpoint_id,
            client_ip=_client_ip(request),
        )
    except LookupError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except RuntimeError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc


@app.post("/api/threads/{thread_id}/resume/stream")
def resume_thread_stream(
    thread_id: str,
    body: ResumeThreadRequest,
    request: Request,
    x_workspace_id: str | None = Header(default=None),
) -> StreamingResponse:
    ws = _resolve_workspace(x_workspace_id)
    tid = _validate_thread_id(thread_id)
    ip = _client_ip(request)

    def event_iter() -> Iterator[str]:
        try:
            for item in engine.resume_thread_stream(
                workspace_id=ws,
                thread_id=tid,
                decision=body.decision,
                reviewer_name=body.reviewer_name,
                reviewer_note=body.reviewer_note or "",
                modified_amount_cents=body.modified_amount_cents,
                expected_checkpoint_id=body.expected_checkpoint_id,
                client_ip=ip,
            ):
                yield format_sse_event(item["event"], item["data"])
        except LookupError as exc:
            yield format_sse_event("error", {"status": 404, "detail": str(exc)})
        except RuntimeError as exc:
            yield format_sse_event("error", {"status": 409, "detail": str(exc)})
        except ValueError as exc:
            yield format_sse_event("error", {"status": 400, "detail": str(exc)})
        except Exception as exc:
            yield format_sse_event("error", {"status": 500, "detail": str(exc)})

    return StreamingResponse(
        event_iter(),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache, no-transform",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no",
        },
    )


@app.post("/api/threads/{thread_id}/fork")
def fork_thread(
    thread_id: str,
    body: ForkThreadRequest,
    request: Request,
    x_workspace_id: str | None = Header(default=None),
) -> dict[str, Any]:
    ws = _resolve_workspace(x_workspace_id)
    tid = _validate_thread_id(thread_id)
    try:
        return engine.fork_thread(
            workspace_id=ws,
            source_thread_id=tid,
            checkpoint_id=body.checkpoint_id,
            patch=body.patch,
            title=body.title,
            client_ip=_client_ip(request),
        )
    except LookupError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc


@app.get("/api/threads/{thread_id}/export")
def export_thread(
    thread_id: str,
    format: str = Query(default="json", pattern="^(json|csv)$"),
    x_workspace_id: str | None = Header(default=None),
) -> Response:
    ws = _resolve_workspace(x_workspace_id)
    tid = _validate_thread_id(thread_id)
    try:
        detail = engine.get_thread_detail(ws, tid)
    except LookupError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc

    if format == "json":
        payload = json.dumps(detail, indent=2, default=str)
        return Response(
            content=payload,
            media_type="application/json",
            headers={"Content-Disposition": f'attachment; filename="{tid}_audit.json"'},
        )

    buf = io.StringIO()
    writer = csv.writer(buf)
    writer.writerow(
        [
            "step_index",
            "checkpoint_id",
            "parent_checkpoint_id",
            "node_name",
            "duration_ms",
            "intent",
            "order_id",
            "requested_amount_cents",
            "approved_amount_cents",
            "risk_score",
            "outcome",
            "hitl_decision",
            "hitl_reviewer",
        ]
    )
    for cp in detail["checkpoints"]:
        s = cp.get("state") or {}
        writer.writerow(
            [
                cp.get("step_index"),
                _csv_safe(cp.get("checkpoint_id")),
                _csv_safe(cp.get("parent_checkpoint_id") or ""),
                _csv_safe(cp.get("node_name")),
                cp.get("duration_ms"),
                _csv_safe(s.get("intent") or ""),
                _csv_safe(s.get("order_id") or ""),
                s.get("requested_amount_cents") or 0,
                s.get("approved_amount_cents") or 0,
                s.get("risk_score") or 0,
                _csv_safe(s.get("outcome") or ""),
                _csv_safe(s.get("hitl_decision") or ""),
                _csv_safe(s.get("hitl_reviewer") or ""),
            ]
        )
    return Response(
        content=buf.getvalue(),
        media_type="text/csv; charset=utf-8",
        headers={"Content-Disposition": f'attachment; filename="{tid}_checkpoints.csv"'},
    )


@app.get("/api/policies")
def list_policies(x_workspace_id: str | None = Header(default=None)) -> dict[str, Any]:
    ws = _resolve_workspace(x_workspace_id)
    store.ensure_workspace(ws)
    policies = store.list_policies(ws)
    return {"workspace_id": ws, "policies": [p.model_dump() for p in policies]}


@app.post("/api/policies")
def create_policy(
    body: CreatePolicyRequest,
    x_workspace_id: str | None = Header(default=None),
) -> dict[str, Any]:
    ws = _resolve_workspace(x_workspace_id)
    if not POLICY_CODE_RE.match(body.policy_code):
        raise HTTPException(
            status_code=400,
            detail="Policy code must be 3-40 uppercase alphanumeric, underscore, or hyphen characters.",
        )
    store.ensure_workspace(ws)
    record = store.upsert_policy(
        workspace_id=ws,
        policy_code=body.policy_code,
        title=body.title.strip(),
        content=body.content.strip(),
        category=body.category.strip().lower(),
        policy_window_days=body.policy_window_days,
        auto_limit_cents=body.auto_limit_cents,
        is_seeded=False,
    )
    return {"policy": record.model_dump()}


@app.delete("/api/policies/{policy_code}")
def delete_policy(
    policy_code: str,
    x_workspace_id: str | None = Header(default=None),
) -> dict[str, Any]:
    ws = _resolve_workspace(x_workspace_id)
    code = policy_code.strip().upper()
    if not POLICY_CODE_RE.match(code):
        raise HTTPException(status_code=400, detail="Invalid policy code.")
    deleted = store.delete_policy(ws, code)
    if not deleted:
        raise HTTPException(
            status_code=404,
            detail="Custom policy not found (baseline seeded policies are read-only).",
        )
    return {"deleted": True, "policy_code": code}


@app.post("/api/policies/search")
def search_policies(
    body: PolicySearchRequest,
    x_workspace_id: str | None = Header(default=None),
) -> dict[str, Any]:
    ws = _resolve_workspace(x_workspace_id)
    store.ensure_workspace(ws)
    try:
        hits = retrieve_policy_clauses(store, ws, body.query, limit=body.limit)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    return {"query": body.query, "rrf_k": RRF_K, "hits": [h.model_dump() for h in hits]}


@app.get("/api/orders")
def list_orders(x_workspace_id: str | None = Header(default=None)) -> dict[str, Any]:
    ws = _resolve_workspace(x_workspace_id)
    store.ensure_workspace(ws)
    orders = store.list_orders(ws)
    return {"workspace_id": ws, "orders": [o.model_dump() for o in orders]}
