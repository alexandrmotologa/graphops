# Architecture

`graphops` runs a stateful LangGraph supervisor workflow behind a FastAPI service and a Next.js operations console.

## Request flow

1. The browser sends an execution request to `/api/threads/stream` (or `/api/threads` for non-streaming runs) with an `X-Workspace-Id` header.
2. FastAPI validates input bounds, checks the workspace identifier format, and ensures the workspace is seeded with baseline policies and orders.
3. The LangGraph `StateGraph` executes through a compiled graph bound to a `BaseCheckpointSaver` implementation (`SupabasePostgresSaver` in PostgreSQL mode, `SqliteWalSaver` in local mode).
4. Each node reads and updates typed `AgentState`, persists a checkpoint with both the serialized LangGraph channel snapshot and a JSON view for UI diffs, and emits a Server-Sent Event.
5. When `action_guard` detects a policy threshold breach (amount over $50.00, delivery outside the policy window, prior 90-day refund, VIP exception, or low grounding score), the node calls `langgraph.types.interrupt(payload)`.
6. Execution stops with thread status `interrupted`. A reviewer submits `approved`, `rejected`, or `modified` through `/api/threads/{thread_id}/resume/stream`, which invokes `Command(resume=decision)` on the exact saved checkpoint.

## Graph topology

```text
START -> supervisor -> triage -> policy_rag -> tool_lookup -> action_guard
                                                                |
                                           +--------------------+--------------------+
                                           |                    |                    |
                                           v                    v                    v
                                        execute             hitl_pause           reject_case
                                           |                    |                    |
                                           +----------+---------+                    |
                                                      v                              |
                                                   respond <-------------------------+
                                                      |
                                                      v
                                                     END
```

An independent guard node, `escalation_fallback`, triggers whenever `step_count >= 12` to stop routing loops deterministically.

## Hybrid policy RAG

Policy documents are indexed with both:

- A 384-dimensional normalized embedding stored in `vector(384)` with an HNSW cosine index (`m = 16, ef_construction = 64`).
- A PostgreSQL generated `tsvector` column weighted across policy code (`A`), title (`A`), category (`B`), and content (`C`) with a GIN index.

Queries combine vector rank and full-text rank via Reciprocal Rank Fusion (`k = 60`):

```text
RRF(d) = 1 / (60 + rank_vec(d)) + 1 / (60 + rank_fts(d))
```

In SQLite local mode, the same 384-dimensional cosine similarity and token-frequency BM25-style ranking feed the exact same RRF formula.

## Dual persistence parity

| Layer | PostgreSQL mode (Supabase) | Local SQLite WAL mode |
| --- | --- | --- |
| Checkpoints | `graphops_checkpoints` + `graphops_writes` via PostgREST RPC | `checkpoints` + `writes` tables with `PRAGMA journal_mode=WAL` |
| Policy search | `pgvector` HNSW + `tsvector` GIN in `graphops_hybrid_policy_search` | Python cosine + lexical inverted ranking fused with RRF |
| Orders | `graphops_orders` | `orders` |
| Rate limits | `graphops_consume_rate_limit` atomic RPC | Transactional SQLite bucket table |
| RLS isolation | Fail-closed `app.workspace_id` policies on every table | Parameterized `WHERE workspace_id = ?` on every query |

## Security controls

- Workspace identifiers must match `^[a-zA-Z0-9_-]{4,64}$`.
- User messages are capped at 1,200 characters and reviewer notes at 500 characters.
- Policy uploads are capped at 20,000 characters.
- Monetary values use integer cents throughout routing, guard checks, and tool execution.
- Outbound escalation webhooks require HTTPS, reject credentials in URLs, resolve DNS and block private/loopback/link-local/metadata IP ranges, disable redirects, and attach HMAC-SHA256 signatures in `X-GraphOps-Signature-256`.
- Rate limiting protects optional LLM synthesis with burst (`10 / 120s` per salted IP hash) and daily (`40 / 24h` per IP, `200 / 24h` global) buckets, falling back to deterministic compilation when limits are reached.

## Multi-team authority, SLA routing, drift guards, and schema versioning (v1.1)

- **Multi-team routing and pause SLAs:** When `action_guard` pauses a thread, `resolve_pause_routing()` assigns `assigned_team` (`support_ops`, `operations_leads`, `finance_approvals`, or `risk_and_legal_ops`), `required_authority_role`, `sla_due_at`, and `escalation_target_team`. `sla_status` (`on_time`, `at_risk`, `breached`, `resolved`, `none`) is computed dynamically on read, and `POST /api/threads/sweep-sla` emits one-time `sla_breached` webhook notifications guarded by `sla_escalated_at`.
- **Dual-mode resume authority:** `evaluate_resume_authority()` checks role rank and per-role payout caps before resuming a paused checkpoint, returning HTTP `403` without mutating the interrupted thread on denial. Interactive demo calls use `/api/threads/{thread_id}/resume` (or `/resume/stream`), while cross-tool callers use `/api/threads/{thread_id}/resume/callback` protected by `X-GraphOps-Timestamp` (300s anti-replay window) and `X-GraphOps-Signature-256` HMAC-SHA256 verification against `GRAPHOPS_RESUME_HMAC_SECRET`. Setting `GRAPHOPS_REQUIRE_RESUME_AUTH=true` disables unauthenticated direct studio resumes.
- **Order state drift guard:** `tool_lookup` stores a deterministic SHA-256 `order_state_hash` over `(order_id, status, total_cents, prior_refunds_90d, customer_tier)`. Before executing `approved` or `modified` resumes, `resume_thread_stream` re-queries the live order and blocks stale payouts with HTTP `409 Conflict` if the hash changed while paused. `rejected` resumes remain allowed ($0.00 disbursed), and forking from `tool_lookup` re-evaluates live order state.
- **Checkpoint schema versioning (`v1` to `v5`):** New checkpoints stamp `schema_version = 5`. `upcast_checkpoint_state()` normalizes older `v1`-`v4` rows at read time inside `_row_to_tuple`, `get_checkpoint_views`, and `fork_thread` without mutating historical database rows.

## Execution receipts, graph registry, replay, and Saga lifecycle (v1.2 to v1.4)

- **Decision-time authority snapshots and topology registry:** Resumes freeze `authority_policy_version`, `hitl_role_cap_cents`, and `hitl_policy_eval_snapshot` directly in checkpoint state (with `on_behalf_of` aliased into `hitl_delegated_by`). Threads pin `graph_version`, while `GraphOpsEngine._graph_builders` (`register_graph_version`) drains compatible prior graph versions (`resumed_via_graph_version`) and continues rejecting unregistered topologies with HTTP `409 Conflict`.
- **Fail-closed tool approval receipts:** `hitl_pause_node` writes a SHA-256 `record_hitl_approval_receipt` bound to `(thread_id, order_id, approved_amount_cents, order_state_hash, decision, actor_id, authority_policy_version)`. Before calling `issue_ledger_adjustment`, `execute_node` verifies both the receipt entry and `hitl_approval_payload_hash` using `hmac.compare_digest` (or verifies `hitl_required is False` and `effective_auto_limit_cents` on `auto_approved`). Any mismatch blocks execution fail-closed at `$0.00` with `outcome = "blocked_unverified_approval"` and `verify_approval_receipt` (`status = "blocked"`). Post-execute forks strip parent execution and reversal receipts.
- **Per-`key_id` keyring and scoped single-use tokens:** `POST /api/threads/{thread_id}/resume/callback` verifies `X-GraphOps-Key-Id` against `GRAPHOPS_RESUME_KEYRING_JSON` (enforcing bound `source_system` and checking HMAC before JSON parsing on malformed payloads). `POST /api/threads/{thread_id}/resume-token` requires HMAC authentication whenever `GRAPHOPS_REQUIRE_RESUME_AUTH=true` and never falls back to demo signing in `production`. `POST /api/threads/{thread_id}/resume/token` binds tokens to `(jti, workspace_id, thread_id, checkpoint_id, authority_role, exp)`, records `hitl_consumed_jti`, and blocks replays with HTTP `409`.
- **Policy blast-radius replay and Saga reversals:** `POST /api/policies/simulate-impact` replays recent workspace threads in memory without persisting writes to quantify `auto_to_hitl_count`, `hitl_to_auto_count`, `exposure_delta_cents`, and team queue shifts (surfaced on `/policies`). `POST /api/threads/{thread_id}/compensate` executes idempotent post-execution reversals (`reverse_ledger_adjustment`, `outcome = "compensated"`, net `approved_amount_cents = 0`, original payout retained in `compensated_from_cents`) and strictly requires `authority_role = "finance_controller"` unconditionally.
- **Multi-team queue filters and SLA sweep:** `/` adds queue filter chips (`All`, `Paused`, `Finance`, `Ops Leads`, `Support`, `SLA At Risk`) backed by enriched `/api/threads` responses (`assigned_team`, `required_authority_role`, `sla_due_at`, `sla_status`) and a direct trigger for `POST /api/threads/sweep-sla`.

## Parallel verification, Dual Control, CAS locking, compaction, and OIDC (v2.0)

- **Parallel `Send()` fan-out / fan-in:** After `tool_lookup`, monetary, dispute, SLA credit, and escalation requests fan out via LangGraph `Send()` into `fraud_velocity_check`, `carrier_claim_check`, and `customer_tenure_check`. Each worker writes exclusively to `parallel_findings` merged through `_merge_parallel_findings` (supporting `{"__replace__": []}` resets in `fork_thread`), converging at `risk_aggregator` before `action_guard`. The legacy v1 linear topology remains compiled and registered in `_graph_builders` under `V1_GRAPH_TOPOLOGY_VERSION` so paused `v1.x` threads drain cleanly.
- **Dual Control (4-Eyes Quorum):** Claims at or above `$1,000.00` (`DUAL_CONTROL_THRESHOLD_CENTS = 100_000`), disputed Enterprise orders, or escalations at or above `$500.00` route through `hitl_pause` (Gate 1) into `second_hitl_pause` (Gate 2, `outcome = "awaiting_second_signoff"`). Stage 2 requires a distinct `actor_id`, `authority_role = "finance_controller"`, and forbids raising payout above `first_approved_amount_cents`. `execute_node` verifies both chained stage-1 and stage-2 receipts before issuing `issue_ledger_adjustment`.
- **Atomic CAS locking and idempotency:** `threads.current_checkpoint_id` (`graphops_threads.current_checkpoint_id`) backs `claim_thread_for_resume` (`BEGIN IMMEDIATE` in SQLite; `graphops_claim_thread_for_resume` RPC in PostgreSQL). Optional `Idempotency-Key` headers on `/resume`, `/resume/callback`, `/resume/token`, and `/compensate` cache responses in `graphops_idempotency` and return HTTP `409 Conflict` when reused with a different request payload.
- **Webhook delivery log and retry:** Outbound attempts (`hitl_paused`, `second_signoff_required`, `sla_breached`) redact URL query/fragment components before storing rows in `graphops_webhook_deliveries`. Operators inspect history via `GET /api/threads/{thread_id}/webhooks` and trigger anti-SSRF validated retries via `POST /api/webhooks/{delivery_id}/retry`.
- **Checkpoint compaction and signed audit bundles:** `POST /api/threads/{thread_id}/compact` (completed threads only; `409` on running or interrupted threads) prunes redundant intermediate rows and deduplicates large repeated fields (`retrieved_clauses`, `order_snapshot`, `parallel_findings`) into `graphops_state_blobs`, hydrating `$blob_ref` pointers transparently on read and fork. `GET /api/threads/{thread_id}/export?format=signed_bundle` outputs a canonical `bundle_sha256` signed with `HMAC-SHA256` when `GRAPHOPS_RESUME_HMAC_SECRET` is configured (or `SHA256-UNKEYED-DEMO` in unkeyed demo mode).
- **Optional OIDC/JWT auth mode (`schema_version = 6`):** Setting `GRAPHOPS_AUTH_MODE=oidc_hs256` enforces HS256 Bearer JWT verification (`exp`, `nbf`, `iss`, `aud`, `sub`, `role`) on mutating routes, overriding self-asserted request-body identity and role claims (`auth_method = "oidc_jwt"`) and failing closed (`503`) if `GRAPHOPS_JWT_SECRET` is missing. `MAX_GRAPH_STEPS` is `18`.
