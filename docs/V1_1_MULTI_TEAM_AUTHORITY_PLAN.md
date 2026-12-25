# graphops v1.1 Engineering Plan: Multi-Team Routing, Pause SLAs, Verified Resume Authority, Order Drift Guards, and Schema Versioning

## 1. Context and Problem Statement

`graphops` currently persists durable LangGraph checkpoints (`StateGraph` + `BaseCheckpointSaver`), pauses high-liability requests via `interrupt()`, prevents concurrent double-resumes with `expected_checkpoint_id`, and records `hitl_decision`, `hitl_reviewer`, `hitl_note`, and `approved_amount_cents`.

Four operational gaps surface when moving from a single-operator studio to multi-team, cross-tool production workflows:

1. **Unverified Reviewer Authority (Cross-Tool / Agent-to-Agent Resumes):**
   `ResumeThreadRequest` in `graphops/state.py` accepts `reviewer_name` as a free-text string (`2-80` chars) and records it in `hitl_reviewer`. The backend does not verify whether the caller is a human operator, an automated peer agent, or a webhook from Slack/Jira/n8n, nor whether that principal holds permission to approve a `VIP` or `Enterprise` payout.
2. **Flat Pause Queue Without Team Ownership or SLA Deadlines:**
   Every interrupted thread lands in one undifferentiated `hitl_pause` queue without an `assigned_team` owner (`support_ops`, `operations_leads`, `finance_approvals`, `risk_and_legal_ops`), without an SLA expiration timestamp (`sla_due_at`), and without escalation target tracking when a pause sits idle.
3. **Stale Underlying Ticket / Order State Drift While Paused:**
   `resume_thread_stream` checks `expected_checkpoint_id` (ensuring the LangGraph checkpoint has not moved), then reads `order_snapshot` from pre-pause checkpoint state. If the underlying order in `graphops_orders` is refunded, disputed, or modified while the thread sits paused for hours, an in-place `approved` or `modified` resume can still pay out against stale pre-pause state.
4. **Implicit Checkpoint Schema Evolution (`v1` -> `v2`):**
   `GraphOpsCheckpointSaver` stores both LangGraph's typed `msgpack` payload and a readable `state_json` snapshot. Additive optional fields deserialize today via `TypedDict(total=False)` and `.get()` defaults, but there is no explicit `schema_version` tag or upcaster normalizing older `v1` checkpoints when inspecting state or resuming/forking after workflow upgrades.

This plan specifies a backward-compatible v1.1 upgrade that closes all four gaps while preserving the frictionless zero-login Vercel demo experience and keeping all 14 existing tests in `tests/test_graphops.py` green.

---

## 2. Architecture Trade-Offs (Pros, Cons, and Design Decisions)

Before modifying any code, the implementing agent must understand the trade-offs behind each architectural choice.

### Decision A: Metadata Persistence (Checkpoint JSONB vs. Altering SQL Tables & Postgres RPCs)

- **Choice:** Store the new authority, delegation, team-routing, and SLA fields inside `AgentState` (`state_json` JSONB), `pending_interrupt` JSONB, and existing tool records first. Add only optional non-breaking schema extensions if SQL-level filtering becomes necessary later.
- **Pros:**
  - Zero breaking migrations on existing SQLite WAL databases (`.graphops/graphops.db`) or deployed Supabase PostgreSQL instances (`docs/supabase_schema.sql`).
  - All 16 existing `SECURITY INVOKER` Postgres RPCs (`graphops_upsert_thread`, `graphops_put_checkpoint`, etc.) remain intact without signature drift.
  - Time-travel thread forking (`graphops/graph.py`) automatically carries or resets checkpoint fields cleanly.
- **Cons:**
  - Filtering threads by `assigned_team` or sorting by `sla_due_at` happens in Python over the workspace thread list (capped at 50-200 recent threads), which would require an indexed SQL column if a workspace grew past tens of thousands of active interrupted threads.

### Decision B: Dual-Mode Resume Authorization (Zero-Friction Demo vs. Strict Production Enforcement)

- **Choice:** Support two resume paths sharing one deterministic authority evaluator (`evaluate_resume_authority()`):
  1. **Interactive Studio Endpoint (`POST /api/threads/{thread_id}/resume` & `/resume/stream`):** Keeps the existing zero-login browser demo usable. Adds an explicit Role / Principal selector in `InterruptPanel.tsx` (`Support L2`, `Ops Lead`, `Finance Controller`, `External Agent (Sim)`). When `authority_role` is supplied (or when `GRAPHOPS_REQUIRE_RESUME_AUTH=true`), the server enforces strict tier limits and returns `HTTP 403 Forbidden` on unauthorized attempts. When legacy callers omit `authority_role` under default demo config (`GRAPHOPS_REQUIRE_RESUME_AUTH=false`), it defaults to legacy fallback behavior (`auth_method="legacy_unverified"`) so existing integrations and tests keep passing.
  2. **Signed Cross-Tool / Agent Callback Endpoint (`POST /api/threads/{thread_id}/resume/callback`):** Dedicated machine-to-machine endpoint for Slack, Jira, n8n, or peer agents. Always enforces `HMAC-SHA256` verification (`X-GraphOps-Signature-256` and `X-GraphOps-Timestamp` with a `300s` anti-replay window) against `GRAPHOPS_RESUME_HMAC_SECRET` (or `403`/`503` if unconfigured), requires explicit `actor_id`, `actor_type`, `authority_role`, and `source_system`, and runs `evaluate_resume_authority()` unconditionally.
- **Pros:**
  - Visitors on the public Vercel demo can still test approving or testing a `403` role block in one click without OIDC login walls.
  - Real cross-tool callers and external agents cannot spoof `reviewer_name` or bypass authority checks.
- **Cons:**
  - Operators deploying to production must remember to set `GRAPHOPS_REQUIRE_RESUME_AUTH=true` and `GRAPHOPS_RESUME_HMAC_SECRET` so the UI endpoint requires a verified credential header instead of trusting a browser role dropdown.

### Decision C: Authority Denial Handling (`HTTP 403` Pre-Check vs. Post-Resume Rejection Node)

- **Choice:** Validate authority **before** invoking `self.graph.invoke(Command(resume=...))` inside `resume_thread_stream` / `resume_thread_sync`.
- **Pros:**
  - Leaves the paused `interrupted` checkpoint untouched when an unauthorized caller (`support_l2` or `external_agent`) tries to approve a `VIP` or `Enterprise` payout. An authorized `finance_controller` can immediately step in and resume the same checkpoint without forking.
  - Prevents polluting the `execute` / `reject_case` ledger state with failed unauthorized attempts (unauthorized attempts can still be logged cleanly in an audit event or response).
- **Cons:**
  - The denied attempt does not appear as a LangGraph node transition in `visited_nodes`; instead, it should be surfaced as an explicit denied entry in an optional `authority_audit` list or HTTP `403` structured error response.

### Decision D: Lazy SLA Evaluation vs. Background Cron Workers

- **Choice:** Compute `sla_status` (`on_time`, `at_risk`, `breached`) dynamically on read/list from `sla_due_at`, and provide an idempotent `POST /api/threads/sweep-sla` endpoint (or hook) to trigger overdue escalation webhooks once (`sla_escalated_at` guard).
- **Pros:**
  - Fully compatible with stateless serverless deployments (Vercel `api/index.py`) and local SQLite WAL without requiring Redis, Celery, or persistent background threads.
- **Cons:**
  - Automatic outbound SLA breach notifications only fire when a user opens the dashboard or an external scheduler calls `/api/threads/sweep-sla`.

### Decision E: Order / Ticket Drift Freshness Check on Resume (`order_state_hash`)

- **Choice:** Compute a deterministic SHA-256 `order_state_hash` in `tool_lookup_node` over `(order_id, status, total_cents, prior_refunds_90d, customer_tier)`. Before invoking `Command(resume=...)` on `"approved"` or `"modified"` decisions, re-query `self.store.get_order(workspace_id, order_id)` and compare hashes. Reject stale payouts with `409 Conflict` (`RuntimeError`) telling the operator to either `reject` the claim or `fork_thread` from `tool_lookup` to re-triage against live data. Allow `"rejected"` resumes to proceed (with a logged drift warning) since rejecting disburses `$0.00`.
- **Pros:**
  - Stops double-refunds or payouts on orders that became `refunded` or `disputed` while paused without requiring database locks across long human delays.
  - Preserves an operator's ability to close/reject an invalid paused thread directly.
- **Cons:**
  - When a legitimate `order` modification happens mid-pause (e.g., partial credit already posted elsewhere), the operator must either fork from `tool_lookup` or click `Reject`, adding one extra click on mutated records.

### Decision F: Checkpoint `schema_version` & Read-Time Upcaster (`v1` -> `v2`)

- **Choice:** Stamp `CHECKPOINT_SCHEMA_VERSION = 2` inside `checkpoint["channel_values"]` (or `metadata`) on newly written checkpoints and add a pure helper `upcast_checkpoint_state(state_dict)` invoked in `GraphOpsCheckpointSaver._row_to_tuple` and `get_thread_detail`. Legacy `v1` rows (missing `schema_version`) receive safe defaults (`schema_version=1`, `assigned_team=None`, `hitl_authority_role=None`, `order_state_hash=None`) without mutating historical SQLite/Postgres rows in place.
- **Pros:**
  - Prevents runtime `KeyError` or missing UI fields when reading, resuming, or forking older checkpoints persisted before v1.1.
  - Leaves existing production Postgres/SQLite rows immutable (`read-time` upcasting).
- **Cons:**
  - Breaking topology changes (renaming LangGraph node keys mid-flight) still cannot resume an old mid-graph step blindly; incompatible major versions (`version < MIN_SUPPORTED_GRAPH_VERSION`) should fail cleanly with a prompt to fork from `__start__` / `supervisor`.

---

## 3. Coordination Invariants (What Must NOT Break)

The implementing agent must verify these invariants at every step:

1. **Preserve Existing `GraphOpsEngine` Method Signatures:**
   - `engine.resume_thread_sync(workspace_id, thread_id, decision, reviewer_name, ...)` must continue accepting the original positional/keyword arguments (`tests/test_graphops.py` calls it with 4 positional arguments in `test_webhook_fires_once_not_on_resume`). All new parameters must be optional keyword arguments with backward-compatible defaults.
2. **Preserve Existing Fork Reset Behavior & Drift Hash Integrity:**
   - In `graphops/graph.py` (`fork_thread`), `update_values` resets `hitl_decision`, `hitl_reviewer`, `hitl_note`, `final_response`, and `outcome` to `None`. Extend this reset list to clear all new HITL authority fields (`hitl_actor_type`, `hitl_actor_id`, `hitl_authority_role`, `hitl_source_system`, `hitl_auth_method`, `hitl_delegated_by`, `hitl_resumed_at`), `assigned_team`, `required_authority_role`, `sla_due_at`, and `order_state_hash` (whenever `order_id` or `user_message` triggers `tool_lookup` re-execution) so forked branches never inherit stale approval or order metadata from a parent thread.
   - Because `fork_thread` clones raw checkpoints up to `target_idx`, run `upcast_checkpoint_state` safely when reading/forking older `v1` checkpoints.
3. **Preserve One-Time Outbound Webhook Semantics:**
   - `test_webhook_fires_once_not_on_resume` enforces that escalation webhooks fire once when entering `__interrupt__` and do **not** double-fire on resume. Any new SLA breach escalation webhook must use a distinct event type (`"event": "sla_breached"`) and guard against duplicate delivery via `sla_escalated_at`.
4. **Preserve Overpayment & CSV Injection Protections:**
   - Keep `max_allowed` payout checks intact for `modified` decisions and keep `_csv_safe(...)` applied to every new string column added to `GET /api/threads/{thread_id}/export?format=csv` (`authority_role`, `actor_type`, `source_system`, `assigned_team`).
5. **Keep Demo Frictionless & Offline-Ready:**
   - All new features must work identically in SQLite WAL mode (`sqlite_path`) and Supabase Postgres mode without requiring external LLM keys or OIDC providers.

---

## 4. Detailed Specification & Contracts

### 4.1 Authority Tiers & Multi-Team Routing Policy

Define deterministic authority ranks and routing rules in `graphops/tools.py` (or a new cohesive module `graphops/authority.py`):

#### Authority Roles (Ordered Rank)
1. `external_agent` (Rank `1`)
   - Intended for peer automated agents / bots calling via signed callback.
   - Permitted payouts (`approved` / `modified`): `<= $50.00` (`5_000` cents), `standard` or `plus` tier only, never `disputed`/`refunded`, never `prior_refunds_90d > 0`, never `escalation` intent.
   - Cannot approve `vip` or `enterprise`.
2. `support_l2` (Rank `2`)
   - Intended for Tier-2 Support specialists.
   - Permitted payouts: `<= $100.00` (`10_000` cents), `standard` or `plus` tier only, non-`disputed`, non-`refunded`, no `escalation` intent.
   - Permitted to `rejected` standard/plus holds within `$100.00`.
3. `ops_lead` (Rank `3`)
   - Intended for Operations Team Leads (`ORD-8841` damaged VIP `$180` and `ORD-7734` late window `$74` map here).
   - Permitted payouts: `standard`, `plus`, and `vip` tiers up to `$500.00` (`50_000` cents), including `policy_window` breaches and `prior_refunds_90d > 0` velocity flags.
   - Cannot approve `enterprise` tier, `disputed` billing holds, `escalation` intent, or payouts `> $500.00`.
4. `finance_controller` (Rank `4`)
   - Highest authority (`ORD-6509` Enterprise / Disputed SLA and `> $500.00` map here).
   - Permitted to approve, modify (up to `max_allowed`), or reject all tiers (`standard`, `plus`, `vip`, `enterprise`), `disputed`/`refunded` exceptions, `escalation` intents, and amounts up to `MAX_PAYOUT_CEILING_CENTS` (`$5,000.00`).

#### Team Routing & SLA Assignment Matrix (Evaluated at `action_guard` / `hitl_pause`)

| Condition (Highest Risk First) | `assigned_team` | `required_authority_role` | `sla_minutes` | `escalation_target_team` |
| --- | --- | --- | --- | --- |
| `effective_tier == "enterprise"` OR `order.status == "disputed"` OR `requested_amount_cents > 50_000` | `"finance_approvals"` | `"finance_controller"` | `120` (2h) | `"finance_exec"` |
| `intent == "escalation"` OR `negative_amount_detected` | `"risk_and_legal_ops"` | `"finance_controller"` | `60` (1h) | `"finance_exec"` |
| `effective_tier == "vip"` OR `order.prior_refunds_90d > 0` OR `requested_amount_cents > 10_000` | `"operations_leads"` | `"ops_lead"` | `240` (4h) | `"finance_approvals"` |
| `order.delivered_days_ago > policy_window_days` OR low cosine grounding (`< 0.20`) | `"support_ops"` | `"support_l2"` | `480` (8h) | `"operations_leads"` |

*Note on seeded scenarios:*
- `ORD-8841` (Damaged VIP `$180`): routes to `operations_leads`, requires `ops_lead` (`sla_minutes=240`). Selecting `support_l2` or `external_agent` in the UI/API returns `403`.
- `ORD-7734` (Late Window `$74`, standard tier): routes to `support_ops`, requires `support_l2` (`sla_minutes=480`). Selecting `external_agent` returns `403`.
- `ORD-6509` (Enterprise Disputed SLA `$125`): routes to `finance_approvals`, requires `finance_controller` (`sla_minutes=120`). Selecting `ops_lead`, `support_l2`, or `external_agent` returns `403`.

---

## 5. Step-by-Step Implementation Plan

### Step 1: Configuration & Contracts (`graphops/config.py`, `graphops/state.py`)

1. **`graphops/config.py`:**
   - Add environment settings to `Settings` and `load_settings()`:
     - `resume_hmac_secret: str` (`GRAPHOPS_RESUME_HMAC_SECRET`, defaults to `""`, falls back optionally to `webhook_hmac_secret` ONLY if explicitly intended—safer to keep separate `GRAPHOPS_RESUME_HMAC_SECRET` so inbound resume authority keys are isolated from outbound webhook keys).
     - `require_resume_auth: bool` (`GRAPHOPS_REQUIRE_RESUME_AUTH`, default `false` in dev/demo so browser demo remains one-click; `true` enforces verified auth on `/resume`).
     - `resume_timestamp_skew_sec: int` (default `300`).
2. **`graphops/state.py`:**
   - Add Literal types:
     - `ActorType = Literal["human_user", "external_agent", "webhook_callback"]`
     - `AuthorityRoleType = Literal["external_agent", "support_l2", "ops_lead", "finance_controller"]`
     - `AuthMethodType = Literal["hmac_sha256", "studio_role_selector", "legacy_unverified"]`
     - `TeamQueueType = Literal["support_ops", "operations_leads", "finance_approvals", "risk_and_legal_ops"]`
   - Extend `AgentState` (`total=False`):
     - `schema_version: int` (current version `2`)
     - `order_state_hash: str | None`
     - `assigned_team: TeamQueueType | None`
     - `required_authority_role: AuthorityRoleType | None`
     - `sla_due_at: str | None`
     - `escalation_target_team: str | None`
     - `hitl_actor_type: ActorType | None`
     - `hitl_actor_id: str | None`
     - `hitl_authority_role: AuthorityRoleType | None`
     - `hitl_source_system: str | None`
     - `hitl_auth_method: AuthMethodType | None`
     - `hitl_delegated_by: str | None`
     - `hitl_resumed_at: str | None`
   - Extend `ResumeThreadRequest` cleanly (all new fields optional with safe defaults):
     - `actor_type: ActorType | None = None`
     - `actor_id: str | None = Field(default=None, max_length=80)`
     - `authority_role: AuthorityRoleType | None = None`
     - `source_system: str | None = Field(default="studio_ui", max_length=40)`
     - `delegated_by: str | None = Field(default=None, max_length=80)`
   - Create `SignedResumeCallbackRequest(BaseModel)` for the machine-to-machine endpoint where `actor_id`, `actor_type`, `authority_role`, `source_system`, and `reviewer_name` are mandatory.

### Step 2: Authority & Routing Engine (`graphops/authority.py`)

Create a focused, pure-Python module `graphops/authority.py`:
- `AUTHORITY_RANK: dict[AuthorityRoleType, int]` (`external_agent: 1`, `support_l2: 2`, `ops_lead: 3`, `finance_controller: 4`).
- `resolve_pause_routing(...) -> dict[str, Any]` returning `{assigned_team, required_authority_role, sla_minutes, sla_due_at, escalation_target_team}`.
- `evaluate_resume_authority(...) -> tuple[bool, str | None]`:
  - Inputs: `decision`, `actor_type`, `authority_role`, `requested_amount_cents`, `modified_amount_cents`, `effective_tier`, `order_status`, `prior_refunds_90d`, `intent`, `required_authority_role`.
  - Checks:
    1. Role rank meets `required_authority_role` (`AUTHORITY_RANK[authority_role] >= AUTHORITY_RANK[required_authority_role]`).
    2. Payout ceiling for role (`target_amount = modified_amount_cents if decision == "modified" else requested_amount_cents`). Enforce `$50` for `external_agent`, `$100` for `support_l2`, `$500` for `ops_lead`, `MAX_PAYOUT_CEILING_CENTS` for `finance_controller` on `"approved"`/`"modified"`.
    3. Return crisp, actionable denial reason (e.g., `"Authority denied: role 'support_l2' (max $100.00) cannot resume 'operations_leads' hold requiring 'ops_lead' for $180.00 VIP refund."`).
- `compute_sla_status(sla_due_at: str | None, status: str) -> dict[str, Any]`:
  - Returns `{"sla_state": "on_time" | "at_risk" | "breached" | "resolved" | "none", "remaining_seconds": int | None}` using UTC timestamps (`datetime.now(timezone.utc)`).
- `verify_inbound_hmac(raw_body: bytes, timestamp_header: str | None, signature_header: str | None, secret: str, max_skew_sec: int = 300) -> tuple[bool, str | None]`:
  - Validates integer timestamp within `abs(now - ts) <= max_skew_sec`.
  - Computes `sha256=` HMAC over `f"{ts}.".encode("utf-8") + raw_body` and compares via `hmac.compare_digest`.
- `compute_order_state_hash(order: OrderRecord | dict[str, Any] | None) -> str`:
  - Computes deterministic SHA-256 hex digest (first 20 chars or full 64 chars) over canonical JSON `{order_id, status, total_cents, prior_refunds_90d, customer_tier}` (returning `"none"` when `order is None`).
- `upcast_checkpoint_state(state: dict[str, Any]) -> dict[str, Any]`:
  - Pure, idempotent upcaster filling safe v2 defaults (`schema_version` defaulting to `1` when missing, optional `assigned_team`, `hitl_authority_role`, `order_state_hash`, etc. defaulting to `None`) without mutating input dict in place.

### Step 3: Wire Into Checkpointer, `GraphOpsEngine` & FastAPI (`graphops/checkpointer.py`, `graphops/graph.py`, `graphops/server.py`)

1. **`graphops/checkpointer.py`:**
   - Define `CURRENT_SCHEMA_VERSION = 2`.
   - Stamp `"schema_version": CURRENT_SCHEMA_VERSION` in `GraphOpsCheckpointSaver.put(...)` metadata (or `state_json` fallback) on newly written checkpoints.
   - Apply `upcast_checkpoint_state(...)` inside `_row_to_tuple` on `checkpoint["channel_values"]` (when dict) and inside `get_thread_detail` so historical `v1` checkpoints load cleanly in both graph execution and UI inspection.

2. **`graphops/graph.py`:**
   - In `tool_lookup_node`: compute and return `"order_state_hash": compute_order_state_hash(order)` alongside `order_snapshot`, and stamp `"schema_version": CURRENT_SCHEMA_VERSION` in initial thread state.
   - In `action_guard_node`: when `hitl_required` is `True`, call `resolve_pause_routing(...)` and return `assigned_team`, `required_authority_role`, `sla_due_at`, `escalation_target_team` into `AgentState`.
   - In `hitl_pause_node`: include `assigned_team`, `required_authority_role`, `sla_due_at`, `escalation_target_team`, and `order_state_hash` inside `payload = {...}` passed to `interrupt(payload)`, and write `hitl_actor_type`, `hitl_actor_id`, `hitl_authority_role`, `hitl_source_system`, `hitl_auth_method`, `hitl_delegated_by`, `hitl_resumed_at` from `decision_data` upon resume.
   - When `__interrupt__` fires in `_stream_graph_execution`, include `assigned_team`, `required_authority_role`, and `sla_due_at` in the outbound escalation webhook payload so Slack/n8n receives queue ownership and deadline metadata.
   - In `resume_thread_stream` (and `resume_thread_sync`):
     - Accept optional trailing kwargs: `actor_type: ActorType = "human_user"`, `actor_id: str | None = None`, `authority_role: AuthorityRoleType | None = None`, `source_system: str = "studio_ui"`, `auth_method: AuthMethodType | None = None`, `delegated_by: str | None = None`.
     - **Order Drift Freshness Check (before status transition or `Command(resume=...)`):** if `decision in ("approved", "modified")` and `state_json.get("order_state_hash")` and `state_json.get("order_id")`: re-fetch `live_order = self.store.get_order(workspace_id, str(state_json["order_id"]))`, compute `live_hash = compute_order_state_hash(live_order)`, and if `live_hash != state_json["order_state_hash"]`, raise `RuntimeError(f"Order {state_json['order_id']} changed while paused (live state drift detected). Fork from tool_lookup to re-triage or reject this claim.")` (mapped to `409 Conflict`).
     - **Authority Check:** If `authority_role is None`:
       - If `self.settings.require_resume_auth`: raise `PermissionError("Verified authority_role is required when resume auth is enforced.")` (maps to HTTP `403`).
       - Otherwise set effective role to `"finance_controller"` with `auth_method = "legacy_unverified"` so backward-compatible callers/tests remain green.
     - If `authority_role is not None`:
       - Run `evaluate_resume_authority(...)`. On failure, raise `PermissionError(denial_reason)` BEFORE marking the thread `"running"` or calling `Command(resume=...)`!
     - Set `auth_method` appropriately (`"hmac_sha256"` for signed callback, `"studio_role_selector"` for UI/API with explicit role when `require_resume_auth=False`, or `"legacy_unverified"` when omitted).
   - In `fork_thread`: reset all new `hitl_*` authority fields, `assigned_team`, `required_authority_role`, `sla_due_at`, and clear `order_state_hash = None` when `order_id` or `user_message` triggers `tool_lookup` re-execution.
   - In `get_thread_detail` and `list_threads`: enrich response dynamically with `sla_status` computed from latest `pending_interrupt.sla_due_at` (or `latest_state.sla_due_at`).

3. **`graphops/server.py`:**
   - Update `POST /api/threads/{thread_id}/resume` and `/resume/stream` to forward the optional authority metadata and catch `PermissionError` -> HTTP `403 Forbidden` (or SSE `error` event with `"status": 403`).
   - Note: if `settings.require_resume_auth` is `True`, reject direct calls to `/resume` and `/resume/stream` unless a valid server/signed credential is presented, directing cross-tool callers to `/resume/callback`.
   - Add `POST /api/threads/{thread_id}/resume/callback`:
     - Reads raw request bytes via `await request.body()`.
     - Verifies `X-GraphOps-Timestamp` and `X-GraphOps-Signature-256` via `verify_inbound_hmac` against `settings.resume_hmac_secret` (`503` if secret unconfigured, `401` if invalid/stale signature).
     - Parses `SignedResumeCallbackRequest` (`422`/`400` on invalid JSON/schema).
     - Calls `engine.resume_thread_sync(..., auth_method="hmac_sha256")` and catches `PermissionError` -> `403`.
   - Update `GET /api/threads/{thread_id}/export?format=csv`:
     - Append `_csv_safe(...)` columns: `assigned_team`, `required_authority_role`, `hitl_authority_role`, `hitl_actor_type`, `hitl_actor_id`, `hitl_source_system`, `hitl_auth_method`, `hitl_delegated_by`, `sla_due_at`.

### Step 4: Frontend Studio Updates (`src/lib/types.ts`, `src/lib/api.ts`, `src/components/InterruptPanel.tsx`, `src/app/page.tsx`, `src/app/checkpoints/page.tsx`)

1. **`src/lib/types.ts` & `src/lib/api.ts`:**
   - Add `AuthorityRole`, `ActorType`, `TeamQueue`, and extend `InterruptPayload` (`assigned_team`, `required_authority_role`, `sla_due_at`, `escalation_target_team`) and `streamResumeThread(...)` payload types.
2. **`src/components/InterruptPanel.tsx`:**
   - Display two concise badges in the pause header:
     - Team queue badge (`Assigned: operations_leads`, `finance_approvals`, `support_ops`, etc.)
     - Required role & SLA badge (`Requires: ops_lead`, live countdown or `SLA Due` timestamp)
   - Add two compact controls alongside `Reviewer name`:
     - **Acting Role / Principal** dropdown (initializing to `interrupt.required_authority_role ?? "ops_lead"` so one-click approval stays frictionless on valid demos, while letting testers switch down to trigger `403 Forbidden`):
       - `Ops Lead (up to $500 / VIP)` (`ops_lead`)
       - `Finance Controller (All tiers / Enterprise)` (`finance_controller`)
       - `Support L2 (Standard/Plus <= $100)` (`support_l2`)
       - `External Agent Sim (<= $50, low risk)` (`external_agent`)
     - **Source Channel** selector (`Studio UI`, `Slack Bridge`, `n8n Workflow`, `Peer Agent`).
   - Show an inline client-side preview warning *before* or *on* `403` error if the selected demo role lacks authority for the current hold (while still allowing the visitor to click and observe the real backend `403 Forbidden` enforcement if they want to test guardrails).
   - Ensure all buttons/badges obey `white-space: nowrap; flex-shrink: 0;` (`nowrap-control` class) and check `320px / 375px` mobile reflow with zero horizontal overflow.
3. **`src/app/page.tsx` & `src/app/checkpoints/page.tsx`:**
   - In the thread list / SLA view, display `assigned_team` and SLA status pills (`On Time`, `At Risk`, `Breached`) when `status === "interrupted"`.
   - In the resolved audit summary and checkpoint state delta inspector, display `hitl_authority_role`, `hitl_actor_type`, `hitl_source_system`, and `hitl_auth_method` alongside `hitl_reviewer`.

### Step 5: Automated Test Suite (`tests/test_graphops.py`)

Add comprehensive tests without altering any existing assertions:
1. `test_pause_routing_and_sla_assignment`: verifies `ORD-8841` routes to `operations_leads` (`ops_lead`), `ORD-7734` routes to `support_ops` (`support_l2`), and `ORD-6509` routes to `finance_approvals` (`finance_controller`), each with a valid future UTC `sla_due_at`.
2. `test_authority_denial_preserves_interrupted_checkpoint`: verifies `support_l2` or `external_agent` attempting to approve `ORD-8841` ($180 VIP) raises `PermissionError` (and returns HTTP `403` on `/api/threads/{id}/resume`), leaving the thread `interrupted` so a subsequent `ops_lead` or `finance_controller` call succeeds cleanly.
3. `test_signed_callback_hmac_resume_and_replay_guard`: tests `POST /api/threads/{id}/resume/callback` with valid `X-GraphOps-Timestamp` + `X-GraphOps-Signature-256` (succeeds and logs `auth_method == "hmac_sha256"`, `actor_type == "external_agent"` / `"webhook_callback"`, `source_system == "n8n_workflow"`), rejects invalid HMAC (`401`), rejects expired timestamp `> 300s` (`401`), and rejects insufficient role (`403`).
4. `test_fork_clears_authority_and_sla_metadata`: verifies forking a completed thread strips `hitl_authority_role`, `hitl_actor_id`, `hitl_auth_method`, etc., from the child execution.
5. `test_csv_export_neutralizes_new_authority_columns`: verifies formula prefixes in `actor_id` / `delegated_by` / `reviewer_name` are safely escaped.
6. `test_order_drift_blocks_stale_resume_with_409`: pauses `ORD-8841`, mutates the underlying order in `store.upsert_order(...)` to `status="disputed"` (or `refunded`) while paused, verifies `approved` / `modified` resume raises `RuntimeError` (`409 Conflict` on `/api/threads/{id}/resume`) leaving the thread `interrupted`, while `rejected` or `fork_thread` from `tool_lookup` succeeds cleanly against the live order state.
7. `test_legacy_v1_checkpoint_upcasts_cleanly`: inserts or simulates a `v1` checkpoint payload without `schema_version`, `assigned_team`, or `order_state_hash`, verifies `_row_to_tuple`, `get_thread_detail`, and `resume_thread_sync` operate without `KeyError` or regression.

---

## 6. Verification Checklist (Must Run After Final Edit)

1. Backend tests & lint:
   ```bash
   pytest -v
   ruff check .
   ```
2. Frontend typecheck, lint & production build:
   ```bash
   npx tsc --noEmit
   npm run lint
   npm run build
   ```
3. Visual & accessibility verification on `/` and `/checkpoints`:
   - Confirm no button/badge text wrapping or horizontal overflow at `375x812` and `1440x900`.
   - Confirm `git status` contains only intended files and no secrets or local DB files committed.

---

## 7. Execution Order & Agent Handoff Readiness

1. **Before Starting:** Confirm `.venv` activates cleanly and all 14 baseline tests currently pass (`pytest -v`). Update `.env.example` with optional `GRAPHOPS_RESUME_HMAC_SECRET` and `GRAPHOPS_REQUIRE_RESUME_AUTH=false`.
2. **Implementation Sequence:**
   - Phase 1: `graphops/config.py`, `graphops/state.py`, `graphops/authority.py`
   - Phase 2: `graphops/checkpointer.py`, `graphops/graph.py`, `graphops/server.py` (run `pytest -v` right after backend changes before touching UI)
   - Phase 3: `src/lib/types.ts`, `src/lib/api.ts`, `src/components/InterruptPanel.tsx`, `src/app/page.tsx`, `src/app/checkpoints/page.tsx`
   - Phase 4: Add the 7 new tests in `tests/test_graphops.py`, update `docs/ARCHITECTURE.md` / `README.md` only for newly shipped endpoints/capabilities, and run the Section 6 Verification Checklist.

### Copy-Paste Handoff Prompt for Project Agent

```text
Read docs/V1_1_MULTI_TEAM_AUTHORITY_PLAN.md completely and implement v1.1 step-by-step following every coordination invariant and trade-off in Sections 2 and 3.
Keep all 14 existing tests in tests/test_graphops.py passing without breaking backward-compatible resume signatures or Vercel zero-login demo UX.
Implement Phase 1 -> Phase 4 in order, add all 7 new tests in Step 5, and run full verification (pytest -v, ruff check ., npx tsc --noEmit, npm run lint, npm run build) plus desktop/mobile UI verification before finishing.
```
