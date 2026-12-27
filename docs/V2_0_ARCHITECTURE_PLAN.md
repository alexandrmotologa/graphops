# graphops v2.0 Architecture & Implementation Plan

Target repository: `graphops` (Python 3.12 + LangGraph `StateGraph` + FastAPI + PostgreSQL/SQLite WAL + Next.js 15 / React 19).
Baseline commit: `f482b33a` (v1.4 hardened runtime, 39/39 pytest checks passing).

## 1. Strategic Objective

Upgrade `graphops` from a single-lane HITL runtime (`v1.4`) into a concurrent, parallel-graph enterprise runtime (`v2.0`) without breaking:
- Instant zero-key Vercel demo usability (`GRAPHOPS_AUTH_MODE=demo` default, deterministic fallback embeddings and rules).
- Backward compatibility for all existing `v1.0` through `v1.4` API contracts, SQLite/Supabase schemas, and `39` existing pytest cases.
- Blue/green draining of paused `v1.x` threads via the `_graph_builders` registry introduced in `v1.4`.

All schema changes must be strictly additive (`CREATE TABLE IF NOT EXISTS`, `CREATE INDEX IF NOT EXISTS`, `CREATE OR REPLACE FUNCTION`, `ALTER TABLE ... ADD COLUMN IF NOT EXISTS`) across both `docs/supabase_schema.sql` and `graphops/store.py` (`SqliteWalStore` and `SupabaseStore`).

---

## 2. Architecture Pillars

### Pillar 1: Parallel Fan-Out / Fan-In Verification via LangGraph `Send()`

#### Why
Current execution in `graphops/graph.py` is strictly sequential (`supervisor -> triage -> policy_rag -> tool_lookup -> action_guard`). Real claims workflows evaluate independent risk dimensions concurrently before making a pause/auto-approve decision.

#### Graph Topology Changes (`graphops/graph.py`)
1. Retain the existing v1 linear graph compilation in `_compile_v1_graph()` and register it automatically in `self._graph_builders` under its deterministic v1 `GRAPH_TOPOLOGY_VERSION` (`compute_graph_topology_version(V1_GRAPH_NODES, V1_GRAPH_EDGES)`). That makes `v2.0` a live proof of blue/green draining for checkpoints paused under `v1.x`.
2. Define v2 topology constants (`GRAPH_NODES`, `GRAPH_EDGES`) adding four nodes between `tool_lookup` and `action_guard`:
   - `fraud_velocity_check`: inspects `prior_refunds_90d`, amount vs order total ratio, and repeat velocity flags.
   - `carrier_claim_check`: inspects `order_status` (`delayed`, `disputed`, `in_transit`), `delivered_days_ago`, and region SLA risk.
   - `customer_tenure_check`: inspects `effective_tier` (`standard`, `plus`, `vip`, `enterprise`) and policy eligibility window alignment.
   - `risk_aggregator`: fan-in node merging all parallel branch outputs into unified `risk_score` adjustments, `risk_reasons`, and deterministic `tool_observations` entries before `action_guard`.
3. Routing from `tool_lookup`:
   - Add `route_after_lookup(state: AgentState) -> list[Send] | str`.
   - For pure informational policy questions (`intent == "general_policy"` and `requested_amount_cents == 0` and not `has_negative_amount(...)`), route straight to `"action_guard"` (fast path).
   - For all monetary, dispute, SLA credit, or escalation requests, return:
     `[Send("fraud_velocity_check", worker_payload), Send("carrier_claim_check", worker_payload), Send("customer_tenure_check", worker_payload)]`.
4. Step Ceiling Update (`graphops/config.py`):
   - Raise `MAX_GRAPH_STEPS` from `12` to `18` so parallel worker runs plus two-stage dual control never trigger `escalation_fallback` prematurely. Document the change clearly so existing loop-guard tests remain intact (update any hardcoded step-limit assertions only if needed, or trigger loop guard cleanly via step count >= `MAX_GRAPH_STEPS`).

#### Critical LangGraph Reducer Trap to Avoid (`graphops/state.py`)
In LangGraph, parallel `Send()` branches writing to the same state key will raise `InvalidUpdateError` unless that key has a reducer!
- Define a custom reducer `_merge_parallel_findings(left: list[dict[str, Any]] | None, right: list[dict[str, Any]] | dict[str, Any] | None) -> list[dict[str, Any]]`:
  - If `isinstance(right, dict)` and `"__replace__"` in right: return `list(right["__replace__"])` (used by `fork_thread` to cleanly wipe stale parent findings without keeping old entries!).
  - Otherwise deduplicate by `branch` name while merging `left` + `right`.
- Do NOT write directly to `visited_nodes` or `step_count` from parallel worker nodes unless using safe reducers or letting `risk_aggregator` consolidate node telemetry cleanly. Recommended clean pattern:
  - Worker nodes (`fraud_velocity_check`, `carrier_claim_check`, `customer_tenure_check`) return ONLY `{"parallel_findings": [finding_dict]}`.
  - `risk_aggregator` runs once after all 3 workers converge, increments `step_count`, appends `["fraud_velocity_check", "carrier_claim_check", "customer_tenure_check", "risk_aggregator"]` (or records durations and tool observations cleanly), and sets `next_node = "action_guard"`.
  - This guarantees deterministic `step_count`, zero parallel write conflicts on scalar `AgentState` fields, and clean SSE `node_completed` emissions for the UI.

---

### Pillar 2: Dual Control / 4-Eyes Quorum Approval

#### Business Rules (`graphops/authority.py`)
Define `DUAL_CONTROL_THRESHOLD_CENTS = 100_000` (`$1,000.00`).
Add `requires_dual_control(*, effective_tier: str | None, order_status: str | None, requested_amount_cents: int, intent: IntentType | str) -> bool`:
- Returns `True` if `requested_amount_cents >= DUAL_CONTROL_THRESHOLD_CENTS`, OR (`effective_tier == "enterprise"` and `order_status == "disputed"`), OR (`intent == "escalation"` and `requested_amount_cents >= 50_000`).
- **Backwards-compatibility check**: Inspect `graphops/seed.py` before finalizing the threshold so existing test scenarios (like `ORD-8841` at `$180` damaged) remain single-approver and do not break existing v1.0-v1.4 single-resume tests. Add a dedicated scenario/seed order (e.g., `$1,250.00` enterprise/high-value dispute) for Dual Control flows.

#### State Fields & Schema v6 (`graphops/state.py`, `graphops/authority.py`)
Bump `CURRENT_SCHEMA_VERSION = 6` and add to `AgentState`, `_LATEST_OPTIONAL_DEFAULTS`, `fork_thread()` cleanup, and CSV/JSON audit exports:
- `dual_control_required: bool`
- `approval_stage: Literal["none", "awaiting_first", "awaiting_second", "quorum_met", "rejected"] | None`
- `first_approver_actor_id: str | None`
- `first_approver_role: AuthorityRoleType | None`
- `first_approved_amount_cents: int | None`
- `first_approved_at: str | None`
- `first_approval_receipt_hash: str | None`
- `second_approver_actor_id: str | None`
- `second_approver_role: AuthorityRoleType | None`
- `second_approved_at: str | None`

#### Graph Execution & Anti-Bypass Guards (`graphops/graph.py`, `graphops/tools.py`)
1. `action_guard_node`: computes `dual_control_required` via `requires_dual_control(...)` and sets `approval_stage = "awaiting_first"` when pausing.
2. `hitl_pause_node`:
   - On `rejected`: sets `approval_stage = "rejected"`, routes to `reject_case`.
   - On `approved` / `modified`:
     - Records stage-1 receipt (`record_hitl_approval_receipt` with stage metadata) and sets `first_approver_actor_id`, `first_approver_role`, `first_approved_amount_cents`, `first_approved_at`, `first_approval_receipt_hash`.
     - If `dual_control_required` is `True`: sets `approval_stage = "awaiting_second"` and routes to `second_hitl_pause` instead of `execute`.
     - If `dual_control_required` is `False`: sets `approval_stage = "quorum_met"` and routes to `execute` (identical to v1.4 behavior).
3. `second_hitl_pause` node:
   - Calls `interrupt(second_payload)` with `"approval_stage": "awaiting_second"`, `"first_approver_actor_id"`, `"first_approved_amount_cents"`, and `"required_authority_role": "finance_controller"`.
   - Updates `ThreadSummary.outcome = "awaiting_second_signoff"` (while `status` stays `"interrupted"`) so the queue UI clearly distinguishes stage-1 vs stage-2 pauses.
   - Enforces in `resume_thread_stream` BEFORE resuming:
     - Caller at stage 2 must hold `authority_role == "finance_controller"` (otherwise `PermissionError` -> HTTP `403`).
     - **4-Eyes Distinct Actor Guard**: normalize `caller_actor = (actor_id or reviewer_name).strip().lower()` and `first_actor = str(state_json.get("first_approver_actor_id") or "").strip().lower()`. If `caller_actor == first_actor`, raise `PermissionError("Dual control requires two distinct approvers.")` (HTTP `403`).
     - **No Stage-2 Amount Escalation Guard**: if stage-2 decision is `"modified"` and `modified_amount_cents > first_approved_amount_cents`, raise `ValueError("Second approver cannot raise payout above stage-1 approved cap.")` (HTTP `400`). Lowering or keeping the amount is allowed.
   - Writes stage-2 `record_hitl_approval_receipt` binding `(thread_id, order_id, final_amount, order_state_hash, decision, second_actor_id, authority_policy_version, first_approval_receipt_hash)` and sets `approval_stage = "quorum_met"`.
4. `execute_node` fail-closed check:
   - When `state.get("dual_control_required")` is `True`: verify BOTH `approval_stage == "quorum_met"`, `first_approver_actor_id != second_approver_actor_id`, `first_approval_receipt_hash` is present in `tool_observations`, AND stage-2 `hitl_approval_payload_hash` matches `compute_approval_payload_hash(...)`. Any missing or tampered field blocks disbursement at `$0.00` with `outcome = "blocked_unverified_approval"`.
5. `fork_thread` cleanup:
   - Reset all dual-control fields (`dual_control_required`, `approval_stage`, `first_approver_*`, `second_approver_*`), `parallel_findings` (via `{"__replace__": []}`), and strip all stage-1 and stage-2 receipts from `tool_observations`.

---

### Pillar 3: Atomic Compare-And-Swap (`claim_thread_for_resume`), Idempotency Keys & Outbound Webhook Delivery Log

#### 1. Atomic Resume Lock (`graphops/store.py`, `docs/supabase_schema.sql`, `graphops/graph.py`)
- Add `current_checkpoint_id TEXT` column to `threads` (SQLite) and `graphops_threads` (Supabase, additive `ALTER TABLE public.graphops_threads ADD COLUMN IF NOT EXISTS current_checkpoint_id text;`).
- Update `put_checkpoint` / `upsert_thread` to keep `current_checkpoint_id` updated on the thread row.
- Implement `store.claim_thread_for_resume(workspace_id: str, thread_id: str, expected_checkpoint_id: str | None) -> tuple[bool, str | None]`:
  - **SQLite**: inside `BEGIN IMMEDIATE`, run `UPDATE threads SET status = 'running', updated_at = ? WHERE workspace_id = ? AND thread_id = ? AND status = 'interrupted' AND (? IS NULL OR current_checkpoint_id IS NULL OR current_checkpoint_id = ?)`. If `cursor.rowcount == 1`, return `(True, None)`. Otherwise read current `status` / `current_checkpoint_id` and return a clear conflict reason (`Thread already running/completed` or `Checkpoint mismatch`).
  - **Supabase**: add `graphops_claim_thread_for_resume(p_workspace_id text, p_thread_id text, p_expected_checkpoint_id text DEFAULT NULL)` RPC executing the atomic `UPDATE ... RETURNING`.
- Call `claim_thread_for_resume` inside `resume_thread_stream` AFTER read-only pre-checks (order drift, RBAC, dual-control identity check, topology check) and BEFORE invoking `Command(resume=...)`. On exception inside `_stream_graph_execution`, restore `status = 'interrupted'`.
- **Important**: Support optional `Idempotency-Key` header on `POST /api/threads/{thread_id}/resume`, `/resume/callback`, `/resume/token`, and `/compensate` backed by a lightweight `graphops_idempotency` table (keyed by `(workspace_id, scope, idempotency_key)` storing `request_hash`, `status_code`, `response_json`):
  - Same key + same payload hash returns cached response safely without re-executing.
  - Same key + different payload hash returns HTTP `409 Conflict`.

#### 2. Outbound Webhook Delivery Log & Retry (`graphops/webhook.py`, `graphops/store.py`, `graphops/server.py`)
- Add `graphops_webhook_deliveries` table (SQLite + Supabase):
  `delivery_id`, `workspace_id`, `thread_id`, `event_type`, `target_url_redacted`, `payload_json`, `status` (`pending` | `delivered` | `failed`), `attempts`, `http_status`, `last_error`, `created_at`, `updated_at`.
- Implement `_redact_webhook_url(url: str)` in `graphops/webhook.py` stripping query parameters and fragments before persistence so credentials/tokens in query strings never reach storage.
- Every outbound webhook attempt (`hitl_paused`, `second_signoff_required`, `sla_breached`) writes a delivery row via `store.record_webhook_delivery(...)`.
- Add API routes in `graphops/server.py`:
  - `GET /api/threads/{thread_id}/webhooks`: returns delivery logs for the thread.
  - `POST /api/webhooks/{delivery_id}/retry`: re-validates `validate_webhook_url(settings.webhook_url)` anti-SSRF guard before dispatching, increments `attempts`, and updates `status`/`http_status`/`last_error`.
- Note for `sweep_sla_escalations`: if webhook fails, record `status="failed"` in `webhook_deliveries` so operators can inspect and retry from the UI instead of silently dropping the alert.

---

### Pillar 4: Checkpoint Compaction & Immutable Blob Deduplication

#### Design (`graphops/store.py`, `graphops/checkpointer.py`, `graphops/graph.py`, `graphops/server.py`)
1. Add `graphops_state_blobs` table (SQLite + Supabase) keyed by `(workspace_id, blob_hash)` storing deduplicated JSON payloads (`retrieved_clauses`, `order_snapshot`, `parallel_findings`).
2. Add `POST /api/threads/{thread_id}/compact` (`engine.compact_thread(workspace_id, thread_id)`):
   - Only allowed when `thread.status == "completed"` (return HTTP `409 Conflict` for `running` or `interrupted` threads).
   - Walks `checkpoints` for `thread_id`:
     - Keeps boundary checkpoints (`supervisor` step 0, `tool_lookup`, `risk_aggregator`, `hitl_pause`, `second_hitl_pause`, `execute`, `reject_case`, `compensate`, `respond`).
     - Marks or prunes redundant intermediate rows and deduplicates large repeated state snapshots (`retrieved_clauses`, `order_snapshot`) into `graphops_state_blobs`, replacing inline copies in older checkpoint `state_json` with `{"$blob_ref": "<sha256>"}` and recording `compacted_at`, `removed_checkpoints`, and `reclaimed_bytes`.
   - `upcast_checkpoint_state()` / `get_checkpoint_views()` transparently hydrates `$blob_ref` pointers on read so `/checkpoints` diffing, fork replay, and CSV/JSON exports continue working identically without breaking callers!
   - Also keep `fork_thread` smart: if the user forks from a kept boundary checkpoint after compaction, hydration restores the full state before cloning into the new thread.

---

### Pillar 5: Optional OIDC/JWT Auth Mode & Signed Audit Bundle Export

#### 1. Optional Bearer JWT Mode (`graphops/config.py`, `graphops/authority.py`, `graphops/server.py`)
- Add settings:
  - `auth_mode: Literal["demo", "oidc_hs256"]` from `GRAPHOPS_AUTH_MODE` (default `"demo"`).
  - `jwt_secret: str` from `GRAPHOPS_JWT_SECRET`, `jwt_issuer: str` from `GRAPHOPS_JWT_ISSUER`, `jwt_audience: str` from `GRAPHOPS_JWT_AUDIENCE`.
- When `auth_mode == "oidc_hs256"`:
  - Require a valid `Authorization: Bearer <jwt>` (HS256 signed with `jwt_secret`, verifying `exp`, `nbf`, `iss`, `aud`, `sub`, and `role` claim mapped to `AuthorityRoleType`) on `/resume`, `/resume/stream`, `/resume-token`, `/compensate`, `/compact`, and `/webhooks/*/retry`.
  - Override request-body `actor_id` and `authority_role` from the cryptographically verified JWT claims (`auth_method = "oidc_jwt"`). Never trust self-asserted body roles when `oidc_hs256` is enabled!
  - In `production`, fail closed (`503`) if `auth_mode == "oidc_hs256"` and `jwt_secret` is empty.
- When `auth_mode == "demo"` (Vercel showcase default): existing studio role selector and demo flows continue working seamlessly.

#### 2. Signed Compliance Audit Bundle (`graphops/server.py`, `graphops/authority.py`)
- Extend `GET /api/threads/{thread_id}/export?format=signed_bundle`:
  - Builds a deterministic canonical JSON document containing `thread`, `checkpoints` (with `authority_policy_version`, `hitl_policy_eval_snapshot`, stage-1 & stage-2 approval receipts, `parallel_findings`, `hitl_consumed_jti`, `resumed_via_graph_version`, `compensated_from_cents`), `webhook_deliveries`, and `bundle_sha256`.
  - Signs `bundle_sha256` with `GRAPHOPS_RESUME_HMAC_SECRET` when configured (`signature_alg: "HMAC-SHA256"`) or marks `signature_alg: "SHA256-UNKEYED-DEMO"` in unconfigured demo mode (never leaking a fake production signature!).

---

## 3. Frontend & UI Upgrades (`src/`)

1. **Parallel + Dual-Control DAG Visualizer (`src/components/DagCanvas.tsx`)**:
   - Update SVG node coordinates and Bezier connectors cleanly to show:
     - `tool_lookup` fanning out into the 3 stacked parallel workers (`fraud_velocity_check`, `carrier_claim_check`, `customer_tenure_check`) -> `risk_aggregator` -> `action_guard`.
     - Dual-Control branch: `hitl_pause` (Gate 1) -> `second_hitl_pause` (Gate 2) -> `execute` / `reject_case`.
   - Keep node clicking working cleanly in the inspector for every new node.
2. **Stage-Aware Interrupt Panel (`src/components/InterruptPanel.tsx` & `src/app/page.tsx`)**:
   - Show Stage 1 vs Stage 2 banner (`First Sign-Off` vs `Second Sign-Off (4-Eyes Quorum Required)`).
   - When `approval_stage == "awaiting_second"`, show Stage 1 approver (`first_approver_actor_id`, `first_approver_role`, `first_approved_amount_cents`) and pre-flag if the operator enters the same reviewer name/actor ID so the user can test the 403 4-Eyes block or switch to a distinct `finance_controller`.
   - Add a **Webhook Deliveries** drawer/list in the thread inspector showing delivery status, attempts, HTTP code, and a `Retry` button (`nowrap-control`).
3. **Compaction & Signed Export on `/checkpoints` (`src/app/checkpoints/page.tsx`)**:
   - Add `Compact History` action for `completed` threads showing saved bytes / pruned steps, plus `Export Signed Bundle` alongside existing CSV and JSON exports.
4. **Scenario Preset (`graphops/seed.py`)**:
   - Add a preset (e.g., `"High-Value Dual Control ($1,250)"`) alongside existing presets so anyone opening the live Studio can trigger parallel `Send()` branches + 2-stage 4-Eyes approval in one click.
5. **Responsive & Visual Craft Gate**:
   - Every button, tab, queue chip, and badge must keep `nowrap-control` (`white-space: nowrap; flex-shrink: 0`), zero horizontal overflow at `375x812` mobile and `1440x900` desktop, and clear error/loading states.
   - Re-capture all `docs/images/*.png` and `docs/images/graphops_demo.gif` after verifying zero text wrapping or layout defects.

---

## 4. Staged Implementation Order for Agents

Follow these steps strictly in order; do not skip validation between stages:

1. **Stage 1: Config, State & Schema (`config.py`, `state.py`, `authority.py`, `store.py`, `docs/supabase_schema.sql`)**
   - Bump `MAX_GRAPH_STEPS = 18`, `CURRENT_SCHEMA_VERSION = 6`, add `AuthMethodType` `"oidc_jwt"`, `parallel_findings` custom merge reducer, dual-control fields, `claim_thread_for_resume`, `graphops_idempotency`, `graphops_webhook_deliveries`, `graphops_state_blobs`.
   - Verify existing tests still pass before editing graph topology.
2. **Stage 2: Parallel `Send()` + Dual Control + Compaction + Webhooks (`graph.py`, `tools.py`, `webhook.py`, `seed.py`, `checkpointer.py`)**
   - Implement `_compile_v1_graph()` (registered in `_graph_builders`) and new v2 `_compile_graph()` with `Send()` workers, `risk_aggregator`, `second_hitl_pause`, fail-closed dual-receipt verification in `execute_node`, `compact_thread`, and webhook delivery persistence.
   - Verify all existing tests still pass (adjust only explicit v1 topology assumptions if any, and prove v1 paused checkpoints still drain cleanly on v2!).
3. **Stage 3: FastAPI Endpoints, CAS, Idempotency & OIDC/JWT (`server.py`, `authority.py`)**
   - Wire `Idempotency-Key`, `oidc_hs256` JWT verification, `POST /api/threads/{id}/compact`, `GET /api/threads/{id}/webhooks`, `POST /api/webhooks/{id}/retry`, and `format=signed_bundle`.
4. **Stage 4: Frontend Studio, DAG & Checkpoints (`src/lib/types.ts`, `src/lib/api.ts`, `src/components/DagCanvas.tsx`, `src/components/InterruptPanel.tsx`, `src/app/page.tsx`, `src/app/checkpoints/page.tsx`)**
   - Render parallel DAG branches, 2-stage interrupt UX, webhook delivery retry controls, `Compact History`, and `Export Signed Bundle`.
5. **Stage 5: Comprehensive Positive + Negative Tests (`tests/test_graphops.py`)**
   - Mandatory new tests:
     1. Parallel `Send()` branches execute all 3 checks, merge via reducer without overwrites, and trigger `risk_aggregator` before `action_guard`.
     2. Post-execute or post-stage-1 `fork_thread` wipes `parallel_findings` and all dual-control fields/receipts cleanly.
     3. Dual Control requires 2 distinct approvers: same actor ID at stage 2 returns `403`, non-`finance_controller` at stage 2 returns `403`, stage-2 payout increase above stage-1 cap returns `400`, distinct `finance_controller` succeeds and writes chained receipts verified by `execute_node`.
     4. Tampered stage-1 or stage-2 receipt triggers fail-closed `blocked_unverified_approval` at `$0.00`.
     5. Atomic CAS lock (`claim_thread_for_resume`) prevents concurrent double-resume (`409 Conflict`), and `Idempotency-Key` replays return deterministic cached response vs `409` on payload mismatch.
     6. Webhook delivery log records failures and `POST /api/webhooks/{delivery_id}/retry` enforces anti-SSRF validation and updates attempts.
     7. Checkpoint compaction reduces stored rows/blobs on `completed` threads, rejects `interrupted` threads with `409`, and preserves transparent read/fork hydration.
     8. `v1` paused checkpoint still drains cleanly under `v2` runtime via `_graph_builders` (`resumed_via_graph_version`).
     9. `GRAPHOPS_AUTH_MODE=oidc_hs256` rejects missing/invalid JWTs (`401`), enforces JWT `role`/`sub` over self-asserted body roles, and fails closed if `jwt_secret` is unset in `production`.
6. **Stage 6: Docs, Hygiene Scan, Visual QA & Full Verification Gate**
   - Update `README.md`, `docs/ARCHITECTURE.md`, and `.env.example` (no em/en dashes, no local paths, no internal tool names).
   - Run full checks: `pytest -v`, `ruff check .`, `npx tsc --noEmit`, `npm run lint`, `npm run build`.
   - Start app locally and run Playwright responsive screenshot + overflow/wrapping verification at `375x812` and `1440x900` before capturing updated `docs/images/*` and `docs/images/graphops_demo.gif`.

---

## 5. Coordination Guardrails for Agents

- **Never weaken existing security gates**: keep fail-closed auth on `/resume-token` (when `require_resume_auth=true`), `/resume/callback` auth-before-JSON-parse, unconditional `finance_controller` check on `compensate_thread`, and no production demo-secret fallback.
- **Check `seed.py` & existing tests before picking thresholds**: ensure `$180` test claims do not accidentally enter Dual Control (`>= $1,000`).
- **Keep SQLite and Supabase 100% in sync**: every new table or RPC in `store.py` must have an exact additive match in `docs/supabase_schema.sql`.
- **Keep local demo seamless**: when `GRAPHOPS_AUTH_MODE=demo` (default) and no API keys are provided, every feature in the UI must remain runnable with one click.
