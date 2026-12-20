# LangGraph Checkpointing and Time-Travel Forking

`graphops` implements LangGraph's `BaseCheckpointSaver` contract directly so every graph transition produces a replayable, inspectable checkpoint.

## Dual serialization format

Each checkpoint row stores two representations:

1. **LangGraph native payload:** `checkpoint_type` / `checkpoint_b64` and `metadata_type` / `metadata_b64`, produced by LangGraph's `self.serde.dumps_typed(...)`. Pending task writes are stored in the writes table with the same typed encoding. This allows `StateGraph.invoke`, `stream`, `Command(resume=...)`, and `get_state_history` to resume accurately after restarts or serverless cold starts.
2. **UI inspection snapshot:** `state_json` (PostgreSQL `jsonb`, SQLite JSON text) containing the typed `AgentState` dictionary, plus `pending_interrupt` when paused at `interrupt()` and `duration_ms` for node latency tracking.

## Interrupt and resume contract

1. `action_guard` evaluates deterministic thresholds using integer cents and order ledger data.
2. When a gate fires, `hitl_pause` calls `interrupt(payload)` containing the reason codes, requested cents, order summary, policy citations, and computed risk score.
3. The API returns `status: "interrupted"` with the exact `checkpoint_id` and interrupt payload.
4. Resuming requires passing `decision` (`approved`, `rejected`, or `modified`), `reviewer_name`, optional `reviewer_note`, optional `modified_amount_cents`, and optionally `expected_checkpoint_id`.
5. If the thread is already `completed` or `failed`, or if `expected_checkpoint_id` does not match the current head checkpoint, the API responds with `409 Conflict`.

## Time-travel thread forking

Forking never mutates the original thread history. Given a source `thread_id`, a `checkpoint_id` (`C_k`), and an optional state patch:

1. Validate the patch against the allowed field whitelist:
   - `user_message`
   - `order_id`
   - `requested_amount_cents`
   - `customer_tier_override`
   - `policy_override_note`
2. Protected fields (`workspace_id`, `thread_id`, `checkpoint_id`, `parent_checkpoint_id`) are rejected with `400 Bad Request`.
3. Create a new `thread_id` with `parent_thread_id = source_thread_id`, `parent_checkpoint_id = C_k`, and `fork_from_node` set to the selected checkpoint's node.
4. Clone checkpoints from `Step 0` through `C_k` into the new thread lineage, preserving state history for delta diffing.
5. Apply the whitelisted patch onto the forked state and execute forward from the next node in the graph. The forked thread either finishes with a new outcome or pauses at its own independent `interrupt()` gate.

## State delta computation

`compute_state_deltas(prev_state, curr_state)` compares consecutive checkpoints and returns a sorted list of `{ field, kind, before, after }` entries where `kind` is `added`, `removed`, or `changed`. Large lists (`retrieved_clauses`, `tool_observations`) are diffed cleanly by JSON value so reviewers see exact policy or tool additions at each step.
