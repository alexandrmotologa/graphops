# graphops v1.4 Engineering Plan: Policy Blast-Radius Replay, Saga Compensation, Blue/Green Graph Registry, Scoped Tokens, and Multi-Team Queue UI

## 1. Context and Objective

Commit `2c0fc00c` (`v1.3`) established a fail-closed HITL runtime (`29/29` pytest checks passing) featuring PostgreSQL/SQLite WAL checkpoints, multi-team routing and SLAs, authority role verification, order-drift guards, frozen decision-time policy snapshots, graph topology version checks, and tool-written approval receipt verification inside `execute_node`.

To elevate `graphops` from a hardened runtime into a complete multi-team operations platform while keeping the zero-login Vercel sandbox frictionless, `v1.4` adds five cohesive capabilities:

1. **Policy Blast-Radius Replay (`/policies` + `POST /api/policies/simulate-impact`):** Non-mutating simulation replaying stored workspace threads against candidate policy edits to quantify auto-approval vs. HITL queue shifts and net dollar exposure changes before publishing.
2. **Compensating Saga Reversal (`POST /api/threads/{thread_id}/compensate`):** Idempotent post-execution reversal (`reverse_ledger_adjustment`) gated by `finance_controller` authority for reversing erroneous or charged-back payouts cleanly after completion.
3. **Blue/Green Graph Version Registry (`_graph_builders`):** Allows draining paused threads created under registered compatible prior graph versions (`resumed_via_graph_version`) while continuing to block unregistered/incompatible topologies with `409 Conflict`.
4. **Per-Key-ID Keyring & Scoped Single-Use Resume Links (`POST /api/threads/{thread_id}/resume-token` & `POST /api/threads/{thread_id}/resume/token`):** Separates cross-tool HMAC issuers via `X-GraphOps-Key-Id` (`GRAPHOPS_RESUME_KEYRING_JSON`) and issues short-lived, single-use tokens bound to `(jti, workspace_id, thread_id, checkpoint_id, required_authority_role, exp)` without requiring new SQL tables.
5. **Multi-Team Triage Queue Filters & SLA Escalation Sweep UI (`/`):** Surfaces team queue ownership (`Finance Approvals`, `Operations Leads`, `Support Ops`, `SLA At Risk / Breached`) and a one-click **"Sweep SLA"** trigger directly in the main studio.

---

## 2. Architecture Trade-Offs (Pros, Cons, and Design Choices)

### Decision A: Non-Mutating In-Memory Policy Replay vs. Batch Fork Creation

- **Choice:** `POST /api/policies/simulate-impact` evaluates candidate policy clauses deterministically in memory over the latest `AgentState` of recent workspace threads (`resolve_effective_policy_bounds`, `evaluate_policy_guard`, `resolve_pause_routing`) without writing new threads or checkpoints to storage.
- **Pros:**
  - Instant execution (<50ms for 25-50 threads) with zero database clutter or orphaned simulation branches in Thread History.
  - Zero LLM API calls or external key requirements.
- **Cons:**
  - Simulates downstream guard/routing impact directly on stored `retrieved_clauses` + `order_snapshot` rather than re-running live embeddings/RAG retrieval when policy text keywords change.

### Decision B: Blue/Green `_graph_builders` Registry Preserving `409` on Unknown Topologies

- **Choice:** Maintain `self._graph_builders: dict[str, Any]` inside `GraphOpsEngine`, pre-registered with `GRAPH_TOPOLOGY_VERSION` (and optional registered compatible prior builders), plus a clean helper `register_graph_version(version_id, compiled_graph)` for deployments and tests.
- **Coordinate Invariant With v1.2:** Unknown or unregistered `graph_version` strings (such as `"graph-v1-outdated999"` in `test_graph_topology_mismatch_blocks_incompatible_resume_with_409`) MUST continue raising `RuntimeError` (`409 Conflict`). Only registered draining versions route through the matching compiled graph.
- **Pros:** Zero regression on `v1.2` safety tests while enabling real blue/green draining across compatible minor graph versions.
- **Cons:** Maintaining draining builders across major releases assumes node dependencies in prior builders remain importable until open threads finish.

### Decision C: Zero-Migration Scoped Single-Use Tokens

- **Choice:** Sign stateless HMAC-SHA256 compact tokens (`base64url(payload).hex_hmac`) binding `(jti, workspace_id, thread_id, checkpoint_id, required_authority_role, source_system, exp)`. On submission to `POST /api/threads/{thread_id}/resume/token`, enforce `thread.status == "interrupted"`, verify `head_cp["checkpoint_id"] == token.checkpoint_id` (passed cleanly as `expected_checkpoint_id`), and stamp `hitl_consumed_jti` into checkpoint state.
- **Pros:**
  - Strictly single-use across both SQLite WAL and Supabase Postgres without requiring any schema changes to `docs/supabase_schema.sql`. Because resuming advances the checkpoint head and exits `"interrupted"`, any replay of the token immediately fails `checkpoint_id` / status verification with `409 Conflict`.
- **Cons:**
  - Tokens expire after `ttl_seconds` (max `86,400s`, default `900s`) and remain valid only while the thread sits at that exact pause checkpoint.

### Decision D: Compensating Saga Reversal on Completed Threads

- **Choice:** Allow `POST /api/threads/{thread_id}/compensate` strictly on `status == "completed"` threads whose `outcome` is `"auto_approved"`, `"approved"`, or `"modified"` (and NOT already `"compensated"`). Require `authority_role == "finance_controller"` (returning `403` otherwise), record a `reverse_ledger_adjustment` `ToolCallRecord` with `idempotency_key = f"rev_{orig_key}"`, transition `outcome = "compensated"`, preserve `compensated_from_cents`, and set net `approved_amount_cents = 0` via a synthetic `"compensate"` step/state update (or appended checkpoint).
- **Pros:** Full idempotent Saga lifecycle (pre-execution guard + post-execution reversal) without altering financial integrity of historical pre-execution checkpoints.
- **Cons:** Reversed payouts zero out `approved_amount_cents` on the latest checkpoint while preserving the original amount in `compensated_from_cents` and `reverse_ledger_adjustment.data` so charts/summaries must read `compensated_from_cents` when displaying reversal size.

---

## 3. Coordination Invariants (What Must NOT Break)

1. **All 29 Existing Tests Remain Unmodified and Green:**
   - Legacy 4-arg `resume_thread_sync(...)`, `v1.1` authority/drift/HMAC tests, `v1.2` policy-snapshot/`on_behalf_of`/`409` topology mismatch tests, and `v1.3` receipt/post-execute fork tests must all pass without edits.
2. **Additive Schema Upcasting (`CURRENT_SCHEMA_VERSION = 5`):**
   - Add new optional v1.4 defaults (`resumed_via_graph_version=None`, `hitl_consumed_jti=None`, `compensated_from_cents=None`, `compensation_reason=None`, `compensated_by=None`, `compensated_at=None`) to `_LATEST_OPTIONAL_DEFAULTS` in `graphops/authority.py` so older `v1`-`v4` checkpoints upcast cleanly.
3. **Fork State Cleanup:**
   - In `fork_thread` (`graphops/graph.py`), reset `resumed_via_graph_version`, `hitl_consumed_jti`, `compensated_from_cents`, `compensation_reason`, `compensated_by`, `compensated_at` to `None`, and strip `reverse_ledger_adjustment` alongside `issue_ledger_adjustment` from `tool_observations`.
4. **Responsive Multi-Device UI & Anti-Slop Polish:**
   - Every new filter chip, badge, and action button across `/` and `/policies` must keep `white-space: nowrap; flex-shrink: 0;` (`nowrap-control` class), `tabular-nums` on dollar deltas, and zero horizontal overflow at `320px / 375px` through `1440px / 1920px`.
5. **Zero External Key Dependencies:**
   - Blast-radius replay, Saga compensation, team filters, SLA sweep UI, and scoped tokens (with safe dev fallback key ONLY when explicitly configured or clearly disabled/explained in UI) must function cleanly in local SQLite WAL mode without external LLM or Supabase keys.

---

## 4. Step-by-Step Implementation Plan

### Step 1: Config, State Contracts & Crypto/Tool Primitives (`graphops/config.py`, `graphops/state.py`, `graphops/authority.py`, `graphops/tools.py`)

1. **`graphops/config.py`:**
   - Add `resume_keyring: dict[str, dict[str, str]]` parsed safely from `GRAPHOPS_RESUME_KEYRING_JSON` (mapping `key_id -> {"secret": "...", "source_system": "..."}`, ignoring invalid entries gracefully on empty env).
   - Add optional `scoped_token_secret: str` defaulting to `GRAPHOPS_RESUME_HMAC_SECRET` (or if unset in `development`/`test` mode ONLY when `env != "production"`, keep strict 503 if unconfigured OR document cleanly: let's keep `resume_hmac_secret` required for production scoped tokens and allow optional demo-mode signing only via explicit config or `resume_hmac_secret` check so security behavior stays consistent with `/resume/callback`!). Wait: if Vercel demo visitors want to click *"Generate Scoped Approval Token"* in the UI without setting env vars, allow an ephemeral/workspace-scoped demo token generator when `GRAPHOPS_ALLOW_DEMO_SCOPED_TOKENS=true` (default `true` when `resume_hmac_secret` is unset and `env != "production"`, or explicit opt-in via env in `.env.example`), while clearly tagging `"auth_method": "scoped_token_demo"` vs. `"hmac_sha256"`! Let's specify `"hmac_sha256"` when `resume_hmac_secret` is configured and `"scoped_token_demo"` ONLY if fallback demo key is enabled (`GRAPHOPS_ENABLE_DEMO_SCOPED_TOKENS`, default `false` in tests unless set, or auto-fallback clearly marked so security tests for unconfigured secrets pass reliably!). Even cleaner: accept an explicit `secret` fallback rule documented in `Settings`: require `resume_hmac_secret` (503 when unset) on `/resume/callback`, and on `/resume-token` require `resume_hmac_secret` unless `enable_demo_tokens=True`.
2. **`graphops/state.py`:**
   - Extend `AuthMethodType` cleanly: `Literal["hmac_sha256", "scoped_token", "studio_role_selector", "legacy_unverified"]`.
   - Add to `AgentState`:
     - `resumed_via_graph_version: str | None`
     - `hitl_consumed_jti: str | None`
     - `compensated_from_cents: int | None`
     - `compensation_reason: str | None`
     - `compensated_by: str | None`
     - `compensated_at: str | None`
   - Add Pydantic request contracts:
     - `SimulatePolicyImpactRequest`: `policy_code` (`3-40` chars), `title`, `content`, `category`, `policy_window_days` (`0-365`), `auto_limit_cents` (`0-500_000`), `limit` (`1-50`, default `25`).
     - `CompensateThreadRequest`: `reviewer_name` (`2-80`), `reason` (`5-500`), `authority_role` (optional; `finance_controller` required when enforced), `actor_type`, `actor_id`, `source_system`, `delegated_by`, `on_behalf_of`.
     - `CreateScopedTokenRequest`: `authority_role` (optional, defaults to thread's `required_authority_role`), `source_system` (default `"slack_bridge"`), `ttl_seconds` (`60-86400`, default `900`), `delegated_by` / `on_behalf_of`.
     - `ScopedTokenResumeRequest`: `token` (`min_length=20, max_length=2048`), `decision`, `reviewer_name`, `reviewer_note`, `modified_amount_cents`, `actor_id`.
3. **`graphops/authority.py`:**
   - Bump `CURRENT_SCHEMA_VERSION = 5` and update `_LATEST_OPTIONAL_DEFAULTS`.
   - Add `verify_keyring_hmac(key_id, source_system, raw_body, timestamp_header, signature_header, keyring, fallback_secret, max_skew_sec)`:
     - When `key_id` is supplied: look up `keyring.get(key_id)`, return `401` if unknown/invalid HMAC, return `403` if `bound_source_system` is defined and differs from `source_system`.
     - When `key_id` is omitted: fallback identically to `verify_inbound_hmac(..., fallback_secret, ...)`.
   - Add `issue_scoped_resume_token(...) -> dict[str, Any]` and `verify_scoped_resume_token(token, *, workspace_id, thread_id, secret, now_ts=None) -> tuple[bool, dict | None, str | None]`:
     - Uses URL-safe base64 JSON payload + `.sha256_hex` signature verified via `hmac.compare_digest`.
     - Checks `exp >= now`, `payload["workspace_id"] == workspace_id`, and `payload["thread_id"] == thread_id`.
4. **`graphops/tools.py`:**
   - Add `build_compensation_record(thread_id, order_id, original_idempotency_key, original_amount_cents, reason, actor_id) -> ToolCallRecord` producing `tool_name="reverse_ledger_adjustment"` with `idempotency_key=f"rev_{original_idempotency_key}"`.

### Step 2: Runtime Engine Methods & FastAPI Routes (`graphops/graph.py`, `graphops/server.py`, `graphops/ai_client.py`)

1. **`graphops/graph.py`:**
   - **Blue/Green Registry:** Initialize `self._graph_builders: dict[str, Any] = {GRAPH_TOPOLOGY_VERSION: self.graph}` in `GraphOpsEngine.__init__`, and expose `register_graph_version(version_id: str, compiled_graph: Any)`.
   - In `resume_thread_stream`:
     - Look up `target_graph = self.graph` if `paused_graph_version in (None, GRAPH_TOPOLOGY_VERSION)` else `self._graph_builders.get(paused_graph_version)`. If `paused_graph_version` is non-empty and `target_graph is None`, raise `RuntimeError` (`409 Conflict`).
     - Pass `target_graph` into `_stream_graph_execution(..., compiled_graph=target_graph)` and store `"resumed_via_graph_version": paused_graph_version or GRAPH_TOPOLOGY_VERSION` and `"consumed_jti"` (when resumed via scoped token) into state.
   - In `list_threads`: include `"assigned_team"` and `"required_authority_role"` directly on every enriched thread summary item alongside `"sla_due_at"` and `"sla_status"`.
   - Add `simulate_policy_impact(self, workspace_id: str, candidate: SimulatePolicyImpactRequest) -> dict[str, Any]`:
     - Queries recent workspace threads (up to `candidate.limit`), takes each thread's latest `state_json` (skipping threads missing `intent` or `"running"`), builds baseline vs. candidate policy evaluations using `resolve_effective_policy_bounds`, `evaluate_policy_guard`, and `resolve_pause_routing`, and returns summary totals (`threads_evaluated`, `auto_to_hitl_count`, `hitl_to_auto_count`, `exposure_delta_cents`, `team_shift_counts`) + per-thread diff rows.
   - Add `compensate_thread(self, workspace_id: str, thread_id: str, ...) -> dict[str, Any]`:
     - Validates `thread.status == "completed"` and `thread.outcome in ("auto_approved", "approved", "modified")` (`409` if already `"compensated"`, `"rejected"`, or `"interrupted"`).
     - Enforces `authority_role == "finance_controller"` when `authority_role is not None` or `self.settings.require_resume_auth` (`403` otherwise).
     - Finds original `issue_ledger_adjustment` observation (or uses `approved_amount_cents`), builds `reverse_ledger_adjustment`, records a `"compensate"` checkpoint via `self.store.put_checkpoint(...)` incrementing `step_index`, updates `thread` (`status="completed"`, `outcome="compensated"`, `approved_amount_cents=0`, `compensated_from_cents=orig_amount`, `final_response=...`), and returns updated `get_thread_detail(...)`.
   - Add `issue_thread_resume_token(...)` and `resume_with_scoped_token(...)`:
     - Validates `thread.status == "interrupted"`, extracts `head_cp["checkpoint_id"]`, signs token via `issue_scoped_resume_token`, and on consumption validates signature/expiry/scope, checks `head_cp["checkpoint_id"] == claims["checkpoint_id"]` (`409` on replay/stale checkpoint), and delegates to `resume_thread_sync(..., expected_checkpoint_id=claims["checkpoint_id"], authority_role=claims["authority_role"], source_system=claims["source_system"], auth_method="scoped_token", consumed_jti=claims["jti"])`.
   - Update `fork_thread`: reset all new `v1.4` fields and strip `reverse_ledger_adjustment` from cloned `tool_observations`.
2. **`graphops/server.py`:**
   - Update `POST /api/threads/{thread_id}/resume/callback` to accept optional `X-GraphOps-Key-Id` header and call `verify_keyring_hmac(...)`.
   - Add `POST /api/policies/simulate-impact`.
   - Add `POST /api/threads/{thread_id}/compensate` (mapping `LookupError -> 404`, `PermissionError -> 403`, `RuntimeError -> 409`, `ValueError -> 400`).
   - Add `POST /api/threads/{thread_id}/resume-token` and `POST /api/threads/{thread_id}/resume/token`.
   - Append `_csv_safe(...)` columns in `/export?format=csv`: `resumed_via_graph_version`, `hitl_consumed_jti`, `compensated_from_cents`, `compensation_reason`.

### Step 3: Frontend Studio & Pages (`src/lib/types.ts`, `src/lib/api.ts`, `src/app/page.tsx`, `src/app/policies/page.tsx`, `src/components/InterruptPanel.tsx`)

1. **`src/lib/types.ts` & `src/lib/api.ts`:**
   - Extend `ThreadSummary` with optional `assigned_team`, `required_authority_role`, `sla_due_at`, `sla_status`.
   - Add TypeScript interfaces & fetch helpers for `simulatePolicyImpact`, `compensateThread`, `sweepSla`, `createScopedResumeToken`, and `resumeWithScopedToken`.
2. **`src/app/page.tsx`:**
   - Add compact filter chips above Thread History: `All`, `Paused`, `Finance`, `Ops Leads`, `Support`, `SLA At Risk` (`nowrap-control`, showing live counts).
   - Add **"Sweep SLA"** button next to Thread History calling `POST /api/threads/sweep-sla` with concise result feedback.
   - On completed threads with `outcome in ("auto_approved", "approved", "modified")`, show a compact **"Saga Reversal (Finance)"** form allowing role selection (`Ops Lead` -> shows real `403`, `Finance Controller` -> reverses payout to `compensated`).
   - Show subtle `v1.4` badge styling (`compensated`, `at_risk`, `breached`).
3. **`src/components/InterruptPanel.tsx`:**
   - Add an optional collapsible or compact **"Scoped Resume Link"** generator (`Generate 15m Single-Use Token`) when paused, letting testers see/copy a scoped token JSON/CLI call or trigger a scoped-token resume test right from the panel.
4. **`src/app/policies/page.tsx`:**
   - Add **"Simulate Blast Radius"** button beside **"Save Policy"** (and quick *"Test Override"* triggers on existing policy cards) rendering a clear summary strip (`Evaluated`, `Auto -> HITL`, `HITL -> Auto`, `Net Exposure Delta`) and per-thread impact table (`Before -> After` outcome & team shift) without mutating stored threads.

### Step 4: Automated Test Suite (`tests/test_graphops.py`)

Add 7 new tests covering all 5 features without altering any existing assertions (`29 + 7 = 36` tests):
1. `test_policy_blast_radius_simulation_is_non_mutating`: runs `ORD-9012` (`$38.50`, `auto_approved`), simulates lowering `POL-REF-02` `auto_limit_cents` to `$25.00`, asserts `auto_to_hitl_count >= 1` and negative `exposure_delta_cents`, and verifies the stored `ORD-9012` thread remains untouched (`auto_approved`).
2. `test_compensate_completed_thread_requires_finance_and_prevents_double_reversal`: tests `POST /api/threads/{id}/compensate` rejecting `ops_lead` (`403`), succeeding with `finance_controller` (emits `reverse_ledger_adjustment`, sets `outcome == "compensated"`, `approved_amount_cents == 0`, `compensated_from_cents > 0`), and returning `409 Conflict` on a second compensate call.
3. `test_blue_green_registered_graph_version_drains_cleanly`: registers a synthetic compatible legacy graph builder `"graph-v1-compat-001"` via `engine.register_graph_version(...)`, creates/stamps a paused thread with that version, resumes cleanly (`resumed_via_graph_version == "graph-v1-compat-001"`), while still returning `409` for unregistered versions.
4. `test_keyring_hmac_validates_key_id_and_bound_source_system`: verifies `X-GraphOps-Key-Id` with matching secret and `source_system` succeeds (`200`), mismatched `source_system` returns `403`, and unknown `key_id` returns `401`.
5. `test_scoped_single_use_resume_token_blocks_replay_and_cross_thread`: issues a scoped token on paused `ORD-8841`, rejects cross-thread reuse (`401`/`403`), resumes once successfully (`auth_method == "scoped_token"`), and blocks token replay with `409 Conflict`.
6. `test_list_threads_exposes_team_and_sla_status_for_queue_filtering`: verifies `/api/threads` returns `assigned_team`, `required_authority_role`, `sla_due_at`, and `sla_status` fields cleanly.
7. `test_fork_from_compensated_thread_clears_compensation_and_reversal_records`: forks from a compensated thread and verifies child thread resets `compensated_from_cents` and removes `reverse_ledger_adjustment`.

---

## 5. Verification Checklist

Run after final edits:
```bash
pytest -v
ruff check .
npx tsc --noEmit
npm run lint
npm run build
```

Verify UI responsiveness (`320px`, `375px`, `768px`, `1440px`) on `/`, `/policies`, and `/checkpoints` for zero horizontal overflow, zero wrapped button/chip labels, and clean contrast.

### Copy-Paste Handoff Prompt for Project Agent

```text
Read docs/V1_4_ENTERPRISE_RUNTIME_PLAN.md completely and implement v1.4 step-by-step.
Preserve all 29 existing tests in tests/test_graphops.py (including the v1.2 409 check on unregistered graph_version values and legacy resume signatures).
Implement Steps 1 -> 4 cleanly, add all 7 new tests in Step 4, and verify with pytest -v, ruff check ., npx tsc --noEmit, npm run lint, and npm run build plus desktop/mobile UI verification before finishing.
```
