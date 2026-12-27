"""FastAPI REST and Server-Sent Events server for graphops."""

from __future__ import annotations

import csv
import hashlib
import io
import json
from collections.abc import Iterator
from typing import Any

from fastapi import FastAPI, Header, HTTPException, Query, Request, Response
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import StreamingResponse
from pydantic import ValidationError

from graphops.authority import (
    AUTHORITY_POLICY_VERSION,
    CURRENT_SCHEMA_VERSION,
    build_signed_audit_bundle,
    verify_keyring_hmac,
    verify_oidc_hs256_jwt,
)
from graphops.config import (
    AUTO_APPROVAL_LIMIT_CENTS,
    DUAL_CONTROL_THRESHOLD_CENTS,
    EMBEDDING_MODEL_ID,
    MAX_GRAPH_STEPS,
    POLICY_CODE_RE,
    RRF_K,
    THREAD_ID_RE,
    load_settings,
    validate_workspace_id,
)
from graphops.graph import (
    GRAPH_EDGES,
    GRAPH_NODES,
    GRAPH_TOPOLOGY_VERSION,
    V1_GRAPH_TOPOLOGY_VERSION,
    GraphOpsEngine,
    TokenAuthError,
    format_sse_event,
)
from graphops.rag import retrieve_policy_clauses
from graphops.seed import SCENARIO_PRESETS
from graphops.state import (
    CompensateThreadRequest,
    CreatePolicyRequest,
    CreateScopedTokenRequest,
    ForkThreadRequest,
    PolicySearchRequest,
    ResumeThreadRequest,
    RunThreadRequest,
    ScopedTokenResumeRequest,
    SignedResumeCallbackRequest,
    SimulatePolicyImpactRequest,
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
    allow_headers=[
        "Content-Type",
        "Authorization",
        "Idempotency-Key",
        "X-Workspace-Id",
        "X-GraphOps-Key-Id",
        "X-GraphOps-Timestamp",
        "X-GraphOps-Signature-256",
    ],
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


def _resolve_oidc_claims(authorization: str | None) -> dict[str, Any] | None:
    if settings.auth_mode != "oidc_hs256":
        return None
    bearer_token: str | None = None
    if authorization and authorization.lower().startswith("bearer "):
        bearer_token = authorization[7:].strip()
    ok, status_code, claims, err = verify_oidc_hs256_jwt(
        bearer_token,
        secret=settings.jwt_secret,
        issuer=settings.jwt_issuer,
        audience=settings.jwt_audience,
    )
    if not ok or not claims:
        raise HTTPException(
            status_code=status_code,
            detail=err or "Invalid or missing Bearer JWT.",
        )
    return claims


def _hash_idempotency_payload(thread_id: str, payload: Any) -> str:
    canonical = json.dumps(
        {"thread_id": thread_id, "payload": payload},
        sort_keys=True,
        separators=(",", ":"),
        default=str,
    ).encode("utf-8")
    return hashlib.sha256(canonical).hexdigest()


def _check_idempotency(
    ws: str,
    scope: str,
    idem_key: str | None,
    req_hash: str,
) -> dict[str, Any] | None:
    key = (idem_key or "").strip()
    if not key:
        return None
    existing = store.get_idempotency(ws, scope, key[:128])
    if not existing:
        return None
    if existing["request_hash"] != req_hash:
        raise HTTPException(
            status_code=409,
            detail="Idempotency-Key was already used with a different request payload.",
        )
    return dict(existing["response_json"])


def _save_idempotency(
    ws: str,
    scope: str,
    idem_key: str | None,
    req_hash: str,
    response_json: dict[str, Any],
) -> None:
    key = (idem_key or "").strip()
    if not key:
        return
    store.save_idempotency(ws, scope, key[:128], req_hash, 200, response_json)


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
        "schema_version": CURRENT_SCHEMA_VERSION,
        "graph_topology_version": GRAPH_TOPOLOGY_VERSION,
        "v1_graph_topology_version": V1_GRAPH_TOPOLOGY_VERSION,
        "authority_policy_version": AUTHORITY_POLICY_VERSION,
        "dual_control_threshold_cents": DUAL_CONTROL_THRESHOLD_CENTS,
        "auth_mode": settings.auth_mode,
        "oidc_configured": bool(settings.auth_mode == "oidc_hs256" and settings.jwt_secret),
        "require_resume_auth": settings.require_resume_auth,
        "resume_callback_configured": bool(settings.resume_hmac_secret or settings.resume_keyring),
        "keyring_keys_count": len(settings.resume_keyring),
        "scoped_tokens_configured": bool(
            settings.resume_hmac_secret
            or (settings.env != "production" and settings.enable_demo_scoped_tokens)
        ),
    }


@app.get("/api/topology")
def get_topology() -> dict[str, Any]:
    return {
        "nodes": GRAPH_NODES,
        "edges": GRAPH_EDGES,
        "auto_approval_limit_cents": AUTO_APPROVAL_LIMIT_CENTS,
        "max_graph_steps": MAX_GRAPH_STEPS,
        "rrf_k": RRF_K,
        "schema_version": CURRENT_SCHEMA_VERSION,
        "graph_topology_version": GRAPH_TOPOLOGY_VERSION,
        "v1_graph_topology_version": V1_GRAPH_TOPOLOGY_VERSION,
        "authority_policy_version": AUTHORITY_POLICY_VERSION,
        "dual_control_threshold_cents": DUAL_CONTROL_THRESHOLD_CENTS,
        "auth_mode": settings.auth_mode,
        "oidc_configured": bool(settings.auth_mode == "oidc_hs256" and settings.jwt_secret),
        "require_resume_auth": settings.require_resume_auth,
        "resume_callback_configured": bool(settings.resume_hmac_secret or settings.resume_keyring),
        "keyring_keys_count": len(settings.resume_keyring),
        "scoped_tokens_configured": bool(
            settings.resume_hmac_secret
            or (settings.env != "production" and settings.enable_demo_scoped_tokens)
        ),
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
    threads = engine.list_threads_enriched(ws, limit=limit)
    return {"workspace_id": ws, "threads": threads}


@app.post("/api/threads/sweep-sla")
def sweep_sla(
    x_workspace_id: str | None = Header(default=None),
) -> dict[str, Any]:
    ws = _resolve_workspace(x_workspace_id)
    return engine.sweep_sla_escalations(ws)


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
    authorization: str | None = Header(default=None),
    idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
) -> dict[str, Any]:
    ws = _resolve_workspace(x_workspace_id)
    tid = _validate_thread_id(thread_id)
    oidc_claims = _resolve_oidc_claims(authorization)
    if settings.require_resume_auth and not oidc_claims:
        raise HTTPException(
            status_code=403,
            detail="Direct studio resume is disabled when GRAPHOPS_REQUIRE_RESUME_AUTH=true. Use /api/threads/{thread_id}/resume/callback with HMAC-SHA256 signing.",
        )

    req_hash = _hash_idempotency_payload(tid, body.model_dump())
    cached = _check_idempotency(ws, "resume", idempotency_key, req_hash)
    if cached is not None:
        return cached

    eff_actor_id = oidc_claims["sub"] if oidc_claims else body.actor_id
    eff_role = oidc_claims["role"] if oidc_claims else body.authority_role
    eff_auth_method = (
        "oidc_jwt"
        if oidc_claims
        else ("studio_role_selector" if body.authority_role else "legacy_unverified")
    )
    try:
        result = engine.resume_thread_sync(
            workspace_id=ws,
            thread_id=tid,
            decision=body.decision,
            reviewer_name=body.reviewer_name,
            reviewer_note=body.reviewer_note or "",
            modified_amount_cents=body.modified_amount_cents,
            expected_checkpoint_id=body.expected_checkpoint_id,
            client_ip=_client_ip(request),
            actor_type=body.actor_type or "human_user",
            actor_id=eff_actor_id,
            authority_role=eff_role,
            source_system=(body.source_system or "studio_ui").strip()[:40],
            auth_method=eff_auth_method,
            delegated_by=body.delegated_by or body.on_behalf_of,
        )
    except LookupError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except PermissionError as exc:
        raise HTTPException(status_code=403, detail=str(exc)) from exc
    except RuntimeError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    _save_idempotency(ws, "resume", idempotency_key, req_hash, result)
    return result


@app.post("/api/threads/{thread_id}/resume/stream")
def resume_thread_stream(
    thread_id: str,
    body: ResumeThreadRequest,
    request: Request,
    x_workspace_id: str | None = Header(default=None),
    authorization: str | None = Header(default=None),
) -> StreamingResponse:
    ws = _resolve_workspace(x_workspace_id)
    tid = _validate_thread_id(thread_id)
    oidc_claims = _resolve_oidc_claims(authorization)
    ip = _client_ip(request)

    eff_actor_id = oidc_claims["sub"] if oidc_claims else body.actor_id
    eff_role = oidc_claims["role"] if oidc_claims else body.authority_role
    eff_auth_method = (
        "oidc_jwt"
        if oidc_claims
        else ("studio_role_selector" if body.authority_role else "legacy_unverified")
    )

    def event_iter() -> Iterator[str]:
        if settings.require_resume_auth and not oidc_claims:
            yield format_sse_event(
                "error",
                {
                    "status": 403,
                    "detail": "Direct studio resume is disabled when GRAPHOPS_REQUIRE_RESUME_AUTH=true. Use /api/threads/{thread_id}/resume/callback with HMAC-SHA256 signing.",
                },
            )
            return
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
                actor_type=body.actor_type or "human_user",
                actor_id=eff_actor_id,
                authority_role=eff_role,
                source_system=(body.source_system or "studio_ui").strip()[:40],
                auth_method=eff_auth_method,
                delegated_by=body.delegated_by or body.on_behalf_of,
            ):
                yield format_sse_event(item["event"], item["data"])
        except LookupError as exc:
            yield format_sse_event("error", {"status": 404, "detail": str(exc)})
        except PermissionError as exc:
            yield format_sse_event("error", {"status": 403, "detail": str(exc)})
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


@app.post("/api/threads/{thread_id}/resume/callback")
async def resume_thread_callback(
    thread_id: str,
    request: Request,
    x_workspace_id: str | None = Header(default=None),
    x_graphops_key_id: str | None = Header(default=None, alias="X-GraphOps-Key-Id"),
    x_graphops_timestamp: str | None = Header(default=None, alias="X-GraphOps-Timestamp"),
    x_graphops_signature_256: str | None = Header(default=None, alias="X-GraphOps-Signature-256"),
    idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
) -> dict[str, Any]:
    ws = _resolve_workspace(x_workspace_id)
    tid = _validate_thread_id(thread_id)
    if not settings.resume_hmac_secret and not settings.resume_keyring:
        raise HTTPException(
            status_code=503,
            detail="Signed callback endpoint is not configured (GRAPHOPS_RESUME_HMAC_SECRET or GRAPHOPS_RESUME_KEYRING_JSON is unset).",
        )
    raw_body = await request.body()
    try:
        parsed_json = json.loads(raw_body.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        # Verify signature first so unauthenticated malformed payloads always return 401/403
        ok, status_code, auth_err = verify_keyring_hmac(
            key_id=x_graphops_key_id,
            source_system=None,
            raw_body=raw_body,
            timestamp_header=x_graphops_timestamp,
            signature_header=x_graphops_signature_256,
            keyring=settings.resume_keyring,
            fallback_secret=settings.resume_hmac_secret,
            max_skew_sec=settings.resume_timestamp_skew_sec,
        )
        if not ok:
            raise HTTPException(
                status_code=status_code, detail=auth_err or "Invalid callback signature."
            ) from exc
        raise HTTPException(status_code=400, detail="Invalid JSON callback payload.") from exc

    raw_source = parsed_json.get("source_system") if isinstance(parsed_json, dict) else None
    ok, status_code, auth_err = verify_keyring_hmac(
        key_id=x_graphops_key_id,
        source_system=str(raw_source) if raw_source is not None else None,
        raw_body=raw_body,
        timestamp_header=x_graphops_timestamp,
        signature_header=x_graphops_signature_256,
        keyring=settings.resume_keyring,
        fallback_secret=settings.resume_hmac_secret,
        max_skew_sec=settings.resume_timestamp_skew_sec,
    )
    if not ok:
        raise HTTPException(status_code=status_code, detail=auth_err or "Invalid callback signature.")

    try:
        body = SignedResumeCallbackRequest.model_validate(parsed_json)
    except ValidationError as exc:
        raise HTTPException(status_code=422, detail=exc.errors()) from exc

    req_hash = _hash_idempotency_payload(tid, body.model_dump())
    cached = _check_idempotency(ws, "resume_callback", idempotency_key, req_hash)
    if cached is not None:
        return cached

    try:
        result = engine.resume_thread_sync(
            workspace_id=ws,
            thread_id=tid,
            decision=body.decision,
            reviewer_name=body.reviewer_name,
            reviewer_note=body.reviewer_note or "",
            modified_amount_cents=body.modified_amount_cents,
            expected_checkpoint_id=body.expected_checkpoint_id,
            client_ip=_client_ip(request),
            actor_type=body.actor_type,
            actor_id=body.actor_id,
            authority_role=body.authority_role,
            source_system=body.source_system,
            auth_method="hmac_sha256",
            delegated_by=body.delegated_by or body.on_behalf_of,
        )
    except LookupError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except PermissionError as exc:
        raise HTTPException(status_code=403, detail=str(exc)) from exc
    except RuntimeError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    _save_idempotency(ws, "resume_callback", idempotency_key, req_hash, result)
    return result


@app.post("/api/threads/{thread_id}/resume-token")
async def create_scoped_resume_token(
    thread_id: str,
    request: Request,
    x_workspace_id: str | None = Header(default=None),
    authorization: str | None = Header(default=None),
    x_graphops_key_id: str | None = Header(default=None, alias="X-GraphOps-Key-Id"),
    x_graphops_timestamp: str | None = Header(default=None, alias="X-GraphOps-Timestamp"),
    x_graphops_signature_256: str | None = Header(default=None, alias="X-GraphOps-Signature-256"),
) -> dict[str, Any]:
    ws = _resolve_workspace(x_workspace_id)
    tid = _validate_thread_id(thread_id)
    oidc_claims = _resolve_oidc_claims(authorization)
    raw_body = await request.body()
    try:
        parsed_json = json.loads(raw_body.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        if settings.require_resume_auth:
            ok, status_code, auth_err = verify_keyring_hmac(
                key_id=x_graphops_key_id,
                source_system=None,
                raw_body=raw_body,
                timestamp_header=x_graphops_timestamp,
                signature_header=x_graphops_signature_256,
                keyring=settings.resume_keyring,
                fallback_secret=settings.resume_hmac_secret,
                max_skew_sec=settings.resume_timestamp_skew_sec,
            )
            if not ok:
                raise HTTPException(
                    status_code=status_code,
                    detail=auth_err or "Invalid token issuance signature.",
                ) from exc
        raise HTTPException(status_code=400, detail="Invalid JSON token request payload.") from exc

    if settings.require_resume_auth and not oidc_claims:
        raw_source = parsed_json.get("source_system") if isinstance(parsed_json, dict) else None
        ok, status_code, auth_err = verify_keyring_hmac(
            key_id=x_graphops_key_id,
            source_system=str(raw_source) if raw_source is not None else None,
            raw_body=raw_body,
            timestamp_header=x_graphops_timestamp,
            signature_header=x_graphops_signature_256,
            keyring=settings.resume_keyring,
            fallback_secret=settings.resume_hmac_secret,
            max_skew_sec=settings.resume_timestamp_skew_sec,
        )
        if not ok:
            raise HTTPException(
                status_code=status_code,
                detail=auth_err or "Invalid token issuance signature.",
            )

    if not settings.resume_hmac_secret and (
        settings.env == "production" or not settings.enable_demo_scoped_tokens
    ):
        raise HTTPException(
            status_code=503,
            detail="Scoped token endpoint is not configured (set GRAPHOPS_RESUME_HMAC_SECRET).",
        )

    try:
        body = CreateScopedTokenRequest.model_validate(parsed_json)
    except ValidationError as exc:
        raise HTTPException(status_code=422, detail=exc.errors()) from exc

    try:
        return engine.issue_thread_resume_token(
            workspace_id=ws,
            thread_id=tid,
            authority_role=oidc_claims["role"] if oidc_claims else body.authority_role,
            source_system=body.source_system,
            ttl_seconds=body.ttl_seconds,
            delegated_by=body.delegated_by or body.on_behalf_of,
        )
    except LookupError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except RuntimeError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc


@app.post("/api/threads/{thread_id}/resume/token")
def resume_thread_with_token(
    thread_id: str,
    body: ScopedTokenResumeRequest,
    request: Request,
    x_workspace_id: str | None = Header(default=None),
    idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
) -> dict[str, Any]:
    ws = _resolve_workspace(x_workspace_id)
    tid = _validate_thread_id(thread_id)
    if not settings.resume_hmac_secret and (
        settings.env == "production" or not settings.enable_demo_scoped_tokens
    ):
        raise HTTPException(
            status_code=503,
            detail="Scoped token endpoint is not configured (set GRAPHOPS_RESUME_HMAC_SECRET).",
        )
    req_hash = _hash_idempotency_payload(tid, body.model_dump())
    cached = _check_idempotency(ws, "resume_token", idempotency_key, req_hash)
    if cached is not None:
        return cached
    try:
        result = engine.resume_with_scoped_token(
            workspace_id=ws,
            thread_id=tid,
            token=body.token,
            decision=body.decision,
            reviewer_name=body.reviewer_name,
            reviewer_note=body.reviewer_note or "",
            modified_amount_cents=body.modified_amount_cents,
            actor_id=body.actor_id,
            client_ip=_client_ip(request),
        )
    except TokenAuthError as exc:
        raise HTTPException(status_code=401, detail=str(exc)) from exc
    except LookupError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except PermissionError as exc:
        raise HTTPException(status_code=403, detail=str(exc)) from exc
    except RuntimeError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    _save_idempotency(ws, "resume_token", idempotency_key, req_hash, result)
    return result


@app.post("/api/threads/{thread_id}/compensate")
def compensate_thread(
    thread_id: str,
    body: CompensateThreadRequest,
    x_workspace_id: str | None = Header(default=None),
    authorization: str | None = Header(default=None),
    idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
) -> dict[str, Any]:
    ws = _resolve_workspace(x_workspace_id)
    tid = _validate_thread_id(thread_id)
    oidc_claims = _resolve_oidc_claims(authorization)
    req_hash = _hash_idempotency_payload(tid, body.model_dump())
    cached = _check_idempotency(ws, "compensate", idempotency_key, req_hash)
    if cached is not None:
        return cached
    try:
        result = engine.compensate_thread(
            workspace_id=ws,
            thread_id=tid,
            reviewer_name=body.reviewer_name,
            reason=body.reason,
            authority_role=oidc_claims["role"] if oidc_claims else body.authority_role,
            actor_type=body.actor_type or "human_user",
            actor_id=oidc_claims["sub"] if oidc_claims else body.actor_id,
            source_system=(body.source_system or "studio_ui").strip()[:40],
            delegated_by=body.delegated_by or body.on_behalf_of,
        )
    except LookupError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except PermissionError as exc:
        raise HTTPException(status_code=403, detail=str(exc)) from exc
    except RuntimeError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    _save_idempotency(ws, "compensate", idempotency_key, req_hash, result)
    return result


@app.post("/api/threads/{thread_id}/compact")
def compact_thread(
    thread_id: str,
    x_workspace_id: str | None = Header(default=None),
    authorization: str | None = Header(default=None),
) -> dict[str, Any]:
    ws = _resolve_workspace(x_workspace_id)
    tid = _validate_thread_id(thread_id)
    _resolve_oidc_claims(authorization)
    try:
        return engine.compact_thread(ws, tid)
    except LookupError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except RuntimeError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc


@app.get("/api/threads/{thread_id}/webhooks")
def list_thread_webhooks(
    thread_id: str,
    x_workspace_id: str | None = Header(default=None),
) -> dict[str, Any]:
    ws = _resolve_workspace(x_workspace_id)
    tid = _validate_thread_id(thread_id)
    store.ensure_workspace(ws)
    deliveries = store.list_webhook_deliveries(ws, tid)
    return {"thread_id": tid, "deliveries": deliveries}


@app.post("/api/webhooks/{delivery_id}/retry")
def retry_webhook(
    delivery_id: str,
    x_workspace_id: str | None = Header(default=None),
    authorization: str | None = Header(default=None),
) -> dict[str, Any]:
    ws = _resolve_workspace(x_workspace_id)
    _resolve_oidc_claims(authorization)
    if not THREAD_ID_RE.match(delivery_id):
        raise HTTPException(status_code=400, detail="Invalid delivery_id format.")
    try:
        return {"delivery": engine.retry_webhook_delivery(ws, delivery_id)}
    except LookupError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc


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
    format: str = Query(default="json", pattern="^(json|csv|signed_bundle)$"),
    x_workspace_id: str | None = Header(default=None),
) -> Response:
    ws = _resolve_workspace(x_workspace_id)
    tid = _validate_thread_id(thread_id)
    try:
        detail = engine.get_thread_detail(ws, tid)
    except LookupError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc

    if format == "signed_bundle":
        deliveries = store.list_webhook_deliveries(ws, tid)
        bundle = build_signed_audit_bundle(
            detail,
            deliveries,
            hmac_secret=settings.resume_hmac_secret,
        )
        return Response(
            content=json.dumps(bundle, indent=2, default=str),
            media_type="application/json",
            headers={"Content-Disposition": f'attachment; filename="{tid}_signed_bundle.json"'},
        )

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
            "assigned_team",
            "required_authority_role",
            "hitl_authority_role",
            "hitl_actor_type",
            "hitl_actor_id",
            "hitl_source_system",
            "hitl_auth_method",
            "hitl_delegated_by",
            "sla_due_at",
            "graph_version",
            "authority_policy_version",
            "hitl_role_cap_cents",
            "hitl_approval_payload_hash",
            "resumed_via_graph_version",
            "hitl_consumed_jti",
            "compensated_from_cents",
            "compensation_reason",
            "dual_control_required",
            "approval_stage",
            "first_approver_actor_id",
            "first_approver_role",
            "first_approved_amount_cents",
            "first_approval_receipt_hash",
            "second_approver_actor_id",
            "second_approver_role",
            "compacted_at",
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
                _csv_safe(s.get("assigned_team") or ""),
                _csv_safe(s.get("required_authority_role") or ""),
                _csv_safe(s.get("hitl_authority_role") or ""),
                _csv_safe(s.get("hitl_actor_type") or ""),
                _csv_safe(s.get("hitl_actor_id") or ""),
                _csv_safe(s.get("hitl_source_system") or ""),
                _csv_safe(s.get("hitl_auth_method") or ""),
                _csv_safe(s.get("hitl_delegated_by") or ""),
                _csv_safe(s.get("sla_due_at") or ""),
                _csv_safe(s.get("graph_version") or ""),
                _csv_safe(s.get("authority_policy_version") or ""),
                _csv_safe("" if s.get("hitl_role_cap_cents") is None else s.get("hitl_role_cap_cents")),
                _csv_safe(s.get("hitl_approval_payload_hash") or ""),
                _csv_safe(s.get("resumed_via_graph_version") or ""),
                _csv_safe(s.get("hitl_consumed_jti") or ""),
                _csv_safe("" if s.get("compensated_from_cents") is None else s.get("compensated_from_cents")),
                _csv_safe(s.get("compensation_reason") or ""),
                _csv_safe(bool(s.get("dual_control_required"))),
                _csv_safe(s.get("approval_stage") or ""),
                _csv_safe(s.get("first_approver_actor_id") or ""),
                _csv_safe(s.get("first_approver_role") or ""),
                _csv_safe("" if s.get("first_approved_amount_cents") is None else s.get("first_approved_amount_cents")),
                _csv_safe(s.get("first_approval_receipt_hash") or ""),
                _csv_safe(s.get("second_approver_actor_id") or ""),
                _csv_safe(s.get("second_approver_role") or ""),
                _csv_safe(s.get("compacted_at") or ""),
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


@app.post("/api/policies/simulate-impact")
def simulate_policy_impact(
    body: SimulatePolicyImpactRequest,
    x_workspace_id: str | None = Header(default=None),
) -> dict[str, Any]:
    ws = _resolve_workspace(x_workspace_id)
    if not POLICY_CODE_RE.match(body.policy_code):
        raise HTTPException(
            status_code=400,
            detail="Policy code must be 3-40 uppercase alphanumeric, underscore, or hyphen characters.",
        )
    return engine.simulate_policy_impact(ws, body)


@app.get("/api/orders")
def list_orders(x_workspace_id: str | None = Header(default=None)) -> dict[str, Any]:
    ws = _resolve_workspace(x_workspace_id)
    store.ensure_workspace(ws)
    orders = store.list_orders(ws)
    return {"workspace_id": ws, "orders": [o.model_dump() for o in orders]}
