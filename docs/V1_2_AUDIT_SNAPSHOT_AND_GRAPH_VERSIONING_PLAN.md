# graphops v1.2 Engineering Plan: Decision-Time Authority Policy Snapshots & Graph Topology Versioning

## 1. Context and Remaining Production Gaps

Commit `c539d4d4` (`v1.1`) shipped multi-team queue routing, pause SLAs, role-based authority guards, signed HMAC callbacks, `order_state_hash` drift checks, and `schema_version = 2` read-time state upcasting (`21/21` pytest checks passing).

Two targeted auditability and lifecycle gaps remain before long-lived checkpoints are fully self-contained across code changes and threshold edits:

1. **Mutable Authority Thresholds Over Time (No Frozen Rule Snapshot at Decision Time):**
   `graphops/graph.py` currently records `hitl_authority_role`, `hitl_actor_id`, `hitl_delegated_by`, and `required_authority_role` when resuming an interrupt. However, `ROLE_MAX_PAYOUT_CENTS` and policy checks live only as live code constants in `graphops/authority.py`. If `ROLE_MAX_PAYOUT_CENTS["ops_lead"]` changes from `$500.00` to `$250.00` six months later, historical checkpoints cannot show what role ceiling or authority policy version permitted that earlier approval.
   Additionally, external callers may send `on_behalf_of` rather than `delegated_by` when acting on behalf of a teammate.
2. **State Schema Versioning Without Graph Topology Pinning (`graph_version`):**
   `graphops/checkpointer.py` stamps `schema_version = 2` for `AgentState` field compatibility, but does not stamp a topology version or digest over `GRAPH_NODES` and `GRAPH_EDGES`. If a later deploy renames a node or changes edge wiring downstream of `hitl_pause`, resuming an older paused thread could misroute or fail inside LangGraph instead of cleanly directing the operator to fork onto the active graph.

This plan specifies a focused, backward-compatible `v1.2` increment that closes both gaps while keeping all 21 existing tests green and keeping the Vercel UI zero-login and clutter-free.

---

## 2. Trade-Offs and Design Choices

### Decision A: Inline Policy Snapshot Dict in Checkpoint State vs. External Policy Version Table

- **Choice:** Freeze `authority_policy_version` (`str`), `hitl_role_cap_cents` (`int`), and `hitl_policy_eval_snapshot` (`dict`) directly inside `AgentState` (`state_json` JSONB and `checkpoint_b64`) when `hitl_pause_node` resolves a decision.
- **Pros:**
  - Zero SQL schema migrations or new Postgres RPC signatures needed (`docs/supabase_schema.sql` stays untouched).
  - Every exported JSON/CSV checkpoint remains completely self-contained six months later without joining external config tables.
- **Cons:**
  - Repeats a small JSON object (~200 bytes) on completed HITL checkpoints. Acceptable because `graphops_checkpoints` already snapshots per-step `state_json` and caps threads at 200 steps.

### Decision B: Permissive Legacy Bypass + Strict Mismatch Guard on `graph_version`

- **Choice:** Compute `GRAPH_TOPOLOGY_VERSION` deterministically from canonical `GRAPH_NODES` + `GRAPH_EDGES` (`f"graph-v1-{sha256[:12]}"`). Stamp it onto new threads/checkpoints. On `resume_thread_stream`:
  - If `state_json.get("graph_version")` is `None` (legacy `v1.0`/`v1.1` threads without the field), allow resume cleanly for backward compatibility.
  - If `graph_version` IS present and differs from active `GRAPH_TOPOLOGY_VERSION`, fail fast **before** calling `Command(resume=...)` with `RuntimeError` (`409 Conflict` in REST/SSE), leaving the interrupted checkpoint intact and instructing the operator to fork from `supervisor` / `tool_lookup` onto the updated graph.
- **Pros:**
  - Never bricks existing `v1.0`/`v1.1` threads created before `v1.2`.
  - Prevents mid-graph crashes when a future release modifies workflow nodes or routing edges.
- **Cons:**
  - Any deploy that legitimately adds/renames a graph node forces in-flight paused threads to re-run via `fork_thread` rather than resuming mid-graph unless dual-version graph routing is added later.

### Decision C: Backward-Compatible `on_behalf_of` Alias

- **Choice:** Accept optional `on_behalf_of: str | None` on `ResumeThreadRequest` and `SignedResumeCallbackRequest` in `graphops/state.py`, normalizing `delegated_by = delegated_by or on_behalf_of` cleanly so callers using either field populate `hitl_delegated_by`.
- **Pros:** Zero breaking changes to existing API contracts, tests, or frontend components.
- **Cons:** Minimal alias normalization logic in Pydantic/server layer.

---

## 3. Coordination Invariants (What Must NOT Break)

1. **All 21 Existing Tests Pass Unmodified:**
   - Legacy positional `engine.resume_thread_sync(...)` calls and `v1.1` authority/drift tests must remain green without modifying existing test assertions.
2. **Fork Cleans Up All Decision & Topology Metadata:**
   - In `graphops/graph.py` (`fork_thread`), `update_values` must reset `authority_policy_version`, `hitl_role_cap_cents`, and `hitl_policy_eval_snapshot` to `None`, and update `graph_version` to the active `GRAPH_TOPOLOGY_VERSION` so forked child threads reflect current topology and clean approval state.
3. **Read-Time Upcaster (`v1`/`v2` -> `v3`):**
   - Bump `CURRENT_SCHEMA_VERSION = 3` in `graphops/authority.py`, while `upcast_checkpoint_state()` fills safe defaults (`authority_policy_version=None`, `hitl_role_cap_cents=None`, `hitl_policy_eval_snapshot=None`, `graph_version=None`) without rewriting stored DB rows.
4. **CSV Injection Safety:**
   - Escape new string/JSON columns in `GET /api/threads/{thread_id}/export?format=csv` through `_csv_safe(...)`.

---

## 4. Step-by-Step Implementation Plan

### Step 1: Constants, Snapshot Builder & Topology Hash (`graphops/authority.py`, `graphops/state.py`)

1. **`graphops/authority.py`:**
   - Update `CURRENT_SCHEMA_VERSION = 3`.
   - Add `AUTHORITY_POLICY_VERSION = "auth-policy-2026-12-v1"`.
   - Extend `_V2_OPTIONAL_DEFAULTS` (or rename to `_LATEST_OPTIONAL_DEFAULTS`) with:
     - `"graph_version": None`
     - `"authority_policy_version": None`
     - `"hitl_role_cap_cents": None`
     - `"hitl_policy_eval_snapshot": None`
   - Update `evaluate_resume_authority(...)` or add a companion helper `build_authority_eval_snapshot(...) -> dict[str, Any]` returning:
     ```python
     {
         "authority_policy_version": AUTHORITY_POLICY_VERSION,
         "caller_role": role_key,
         "caller_role_rank": AUTHORITY_RANK[role_key],
         "caller_role_cap_cents": ROLE_MAX_PAYOUT_CENTS[role_key],
         "required_role": req_role,
         "required_role_rank": AUTHORITY_RANK[req_role],
         "assigned_team": assigned_team or "hitl_pause",
         "evaluated_amount_cents": target_amount,
         "decision": decision,
         "effective_tier": tier,
         "order_status": status,
         "prior_refunds_90d": int(prior_refunds_90d or 0),
     }
     ```
2. **`graphops/state.py`:**
   - Extend `AgentState`:
     - `graph_version: str | None`
     - `authority_policy_version: str | None`
     - `hitl_role_cap_cents: int | None`
     - `hitl_policy_eval_snapshot: dict[str, Any] | None`
   - Add optional `on_behalf_of: str | None = Field(default=None, max_length=80)` to both `ResumeThreadRequest` and `SignedResumeCallbackRequest` (with a validator or property normalizing `delegated_by = body.delegated_by or body.on_behalf_of`).

### Step 2: Checkpointer, Graph Engine & FastAPI (`graphops/checkpointer.py`, `graphops/graph.py`, `graphops/server.py`)

1. **`graphops/graph.py`:**
   - Define `compute_graph_topology_version(nodes: list[dict], edges: list[dict]) -> str`:
     - Computes `f"graph-v1-{hashlib.sha256(canonical_json).hexdigest()[:12]}"` and binds `GRAPH_TOPOLOGY_VERSION = compute_graph_topology_version(GRAPH_NODES, GRAPH_EDGES)`.
   - At initial thread creation (`_stream_graph_execution` when `graph_input` starts a new thread), include `"graph_version": GRAPH_TOPOLOGY_VERSION` in initial state.
   - In `resume_thread_stream`:
     - **Topology Compatibility Guard:** read `paused_graph_version = state_json.get("graph_version")`. If `paused_graph_version` is non-empty and `paused_graph_version != GRAPH_TOPOLOGY_VERSION`, raise `RuntimeError(f"Workflow topology changed ({paused_graph_version} -> {GRAPH_TOPOLOGY_VERSION}) while thread was paused. Fork from an upstream checkpoint to replay on the active graph.")` BEFORE mutating status or calling `Command(resume=...)`.
     - After `evaluate_resume_authority(...)` succeeds (and also for legacy unverified demo calls using `effective_role`), build `eval_snapshot = build_authority_eval_snapshot(...)` and pass `"authority_policy_version"`, `"role_cap_cents"`, and `"policy_eval_snapshot"` inside `resume_payload`.
   - In `hitl_pause_node`: extract and return `"authority_policy_version"`, `"hitl_role_cap_cents"`, and `"hitl_policy_eval_snapshot"` into `AgentState`.
   - In `fork_thread`: reset `"authority_policy_version": None`, `"hitl_role_cap_cents": None`, `"hitl_policy_eval_snapshot": None`, and set `"graph_version": GRAPH_TOPOLOGY_VERSION` in `update_values`.
2. **`graphops/checkpointer.py`:**
   - In `put(...)`: stamp `"schema_version": CURRENT_SCHEMA_VERSION` and preserve `"graph_version"` in `stamped_metadata`.
3. **`graphops/server.py`:**
   - Expose `"graph_topology_version": GRAPH_TOPOLOGY_VERSION` and `"authority_policy_version": AUTHORITY_POLICY_VERSION` in `GET /api/health` (additive fields).
   - Forward `body.delegated_by or body.on_behalf_of` in `/resume`, `/resume/stream`, and `/resume/callback`.
   - Append `_csv_safe(...)` columns to `GET /api/threads/{thread_id}/export?format=csv`: `graph_version`, `authority_policy_version`, `hitl_role_cap_cents`.

### Step 3: Subtle Frontend Visibility (`src/lib/types.ts`, `src/app/page.tsx`, `src/app/checkpoints/page.tsx`)

1. **`src/lib/types.ts`:**
   - Add optional `graph_topology_version?: string` and `authority_policy_version?: string` to `HealthResponse`.
2. **`src/app/page.tsx` & `src/app/checkpoints/page.tsx`:**
   - Display a compact badge or metadata line in the resolved HITL audit block and `/checkpoints` state inspector showing the frozen policy rule snapshot (`authority_policy_version` and evaluated role cap like `$500.00 cap`) alongside `hitl_authority_role` and `hitl_delegated_by`.
   - Keep `InterruptPanel.tsx` clean and avoid wrapping/overflow across `320px / 375px` mobile and `1440px` desktop viewports.

### Step 4: Automated Tests (`tests/test_graphops.py`)

Add 4 new tests without modifying existing assertions:
1. `test_authority_policy_snapshot_frozen_in_checkpoint`: pauses `ORD-8841`, resumes as `ops_lead`, mutates or compares against `ROLE_MAX_PAYOUT_CENTS["ops_lead"]` (`50_000` cents), and asserts `authority_policy_version`, `hitl_role_cap_cents == 50_000`, and `hitl_policy_eval_snapshot` persist inside the final checkpoint state and `/export?format=json` & `csv`.
2. `test_on_behalf_of_alias_normalizes_to_hitl_delegated_by`: calls `/api/threads/{id}/resume/callback` passing `"on_behalf_of": "vp.finance@acme.test"` without `delegated_by` and verifies `hitl_delegated_by == "vp.finance@acme.test"` is logged cleanly.
3. `test_graph_topology_mismatch_blocks_incompatible_resume_with_409`: simulates a paused checkpoint stamped with `"graph_version": "graph-v1-outdated999"`, calls `POST /api/threads/{id}/resume`, verifies `409 Conflict` is returned without corrupting the paused checkpoint, and verifies `fork_thread` upgrades `graph_version` to the active `GRAPH_TOPOLOGY_VERSION` and completes cleanly.
4. `test_v2_checkpoint_without_v3_snapshot_fields_upcasts_cleanly`: verifies checkpoints created at `schema_version <= 2` normalize cleanly to `v3` optional fields (`authority_policy_version=None`, `graph_version=None`) and still resume without breaking.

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

### Copy-Paste Handoff Prompt for Project Agent

```text
Read docs/V1_2_AUDIT_SNAPSHOT_AND_GRAPH_VERSIONING_PLAN.md completely and implement v1.2 step-by-step.
Preserve all 21 existing tests in tests/test_graphops.py, keep backward compatibility for v1.0/v1.1 checkpoints, add the 4 new tests in Step 4, and verify with pytest -v, ruff check ., npx tsc --noEmit, npm run lint, and npm run build before finishing.
```
