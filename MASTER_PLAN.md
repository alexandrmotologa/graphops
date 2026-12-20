# graphops: Architecture, Engineering and Deployment Master Plan

Stateful multi-agent support and escalation runtime built with LangGraph (Python 3.12), FastAPI, PostgreSQL checkpointing, hybrid `pgvector` and `tsvector` RAG, `interrupt()` human-in-the-loop gates, and time-travel thread forking.

## 1. Strategic positioning

### 1.1 Engineering problem

Customer support and SaaS billing assistants break down when implemented as stateless single-turn prompt chains:

1. Stateless webhooks drop intermediate context across pauses, retries, or server restarts during multi-step refund, dispute, and SLA workflows.
2. Direct LLM tool calls that issue refunds or credits without deterministic `interrupt()` pause gates violate financial controls and leave no replayable approval record.
3. Without serialized checkpoints, teams cannot inspect state at step 2, apply a controlled override, and fork execution forward without overwriting the original audit trail.

### 1.2 Ecosystem positioning (0% overlap)

All companion repositories listed below are public GitHub projects verified prior to implementation:

| Companion Project | Primary Responsibility | Boundary vs `graphops` |
| --- | --- | --- |
| [convosim](https://github.com/alexandrmotologa/convosim) | Pre-deployment adversarial multi-turn simulator with JUnit CI gates | Simulates external user personas; does not serve a live LangGraph runtime with Postgres persistence |
| [swarmpulse](https://github.com/alexandrmotologa/swarmpulse) | Real-time OTLP proxy, deadlock detector, and loop circuit breaker | Network observability proxy; does not own workflow state graphs or `interrupt()` HITL gates |
| [tracereplay](https://github.com/alexandrmotologa/tracereplay) | Offline trajectory recorder and regression test generator | Offline trace replay; not a live FastAPI + LangGraph checkpointer runtime |
| [agentloop](https://github.com/alexandrmotologa/agentloop) | Self-healing workflow engine with DLQ state freezing and reflection repair | Custom DLQ runner; does not use Python LangGraph `StateGraph` or `BaseCheckpointSaver` |
| [teleops](https://github.com/alexandrmotologa/teleops) | Telegram `aiogram 3` customer operations bot with policy FSM | Telegram transport bot; does not provide a DAG studio, SSE trace stream, or checkpoint fork UI |
| [tenantrag](https://github.com/alexandrmotologa/tenantrag) | Multi-tenant RLS RAG gateway comparing pre-filtered vs post-filtered search | Retrieval access-control gateway; does not orchestrate multi-agent state machines |
| [temporag](https://github.com/alexandrmotologa/temporag) | Bi-temporal versioned RAG on PostgreSQL `daterange` GiST and `pgvector` | Time-versioned document retrieval; does not manage stateful execution threads |
| [flowbench](https://github.com/alexandrmotologa/flowbench) | GenAI workflow model-mix Pareto optimizer and n8n/LangGraph config compiler | Offline optimization compiler; does not run live stateful support workflows |
| [runforge](https://github.com/alexandrmotologa/runforge) | Go durable execution engine and trajectory-to-workflow compiler | Go workflow runtime; does not run Python LangGraph or hybrid `pgvector` policy RAG |
| [a2amesh](https://github.com/alexandrmotologa/a2amesh) | Agent2Agent federation gateway and JWS AgentCard registry | Cross-agent transport gateway; does not manage internal checkpoint history |
| `graphops` (this project) | Live LangGraph (Python 3.12) multi-agent runtime on FastAPI with PostgreSQL checkpointing, hybrid `pgvector` RAG, `interrupt()` HITL gates, SSE DAG visualization, and time-travel forking | Dedicated LangGraph stateful agent runtime |

### 1.3 GitHub metadata

15 topics across 4 dimensions:

- Primary domain: `langgraph`, `ai-agents`, `agentic-workflows`, `applied-ai`
- Protocols and formats: `server-sent-events`, `postgresql`, `pgvector`, `json-schema`
- Engineering patterns: `human-in-the-loop`, `state-machine`, `time-travel-debugging`, `hybrid-rag`
- Stack: `python`, `fastapi`, `nextjs`

## 2. System architecture

```text
+-----------------------------------------------------------------------+
|       Next.js Technical Graph Operations Console (src/app/)           |
|   Live LangGraph DAG Canvas + SSE Trace Stream + Checkpoint Fork UI   |
+-----------------------------------------------------------------------+
                                   |
                   REST + Server-Sent Events (/api/*)
                                   v
+-----------------------------------------------------------------------+
|           Python 3.12 FastAPI + LangGraph Runtime (graphops/)         |
|                                                                       |
|  +-----------------------------------------------------------------+  |
|  |                 LangGraph Supervisor StateGraph                 |  |
|  |                                                                 |  |
|  |   START -> supervisor -> triage -> policy_rag -> tool_lookup    |  |
|  |                                            |                    |  |
|  |                                            v                    |  |
|  |                                      action_guard               |  |
|  |                         (auto ok)    |   |    (gate breach)     |  |
|  |                             v            |          v           |  |
|  |                          execute         |      hitl_pause      |  |
|  |                             |            |     interrupt()      |  |
|  |                             v            |          |           |  |
|  |                          respond <-------+----------+           |  |
|  |                             |                                   |  |
|  |                             v                                   |  |
|  |                            END       reject_case -> respond     |  |
|  +-----------------------------------------------------------------+  |
|                     |                              |                  |
|                     v                              v                  |
|  +-------------------------------+  +------------------------------+  |
|  | Persistent Checkpoint Store   |  | Hybrid Policy & Order Engine |  |
|  | - SupabasePostgresSaver       |  | - pgvector HNSW + GIN RRF    |  |
|  | - SqliteWalSaver fallback     |  | - Deterministic tool executor|  |
|  | - Typed serde + JSON snapshot |  | - Optional LLM + safe fallb. |  |
|  +-------------------------------+  +------------------------------+  |
+-----------------------------------------------------------------------+
```

## 3. State, routing, and persistence contracts

### 3.1 Typed `AgentState`

Every node operates on a strongly typed state snapshot serialized into every checkpoint:

- `thread_id`, `workspace_id`, `user_message`
- `intent`: `refund`, `billing_dispute`, `sla_credit`, `general_policy`, or `escalation`
- `order_id`, `requested_amount_cents`, `approved_amount_cents` (integer cents only)
- `customer_tier_override`, `policy_override_note` (whitelisted fork patch fields)
- `retrieved_clauses`: list of policy citations with cosine score, FTS rank, vector position, FTS position, and RRF score
- `tool_observations`: immutable list of order lookups, eligibility evaluations, and idempotent execution records
- `risk_score` in `[0.0, 1.0]`, `risk_reasons`
- `hitl_required`, `hitl_reason`, `hitl_decision` (`approved`, `rejected`, `modified`), `hitl_reviewer`, `hitl_note`
- `execution_mode` (`llm` or `deterministic_fallback`), `rate_limited`
- `next_node`, `step_count` (hard stop at `MAX_GRAPH_STEPS = 12`), `outcome`, `final_response`, `visited_nodes`

### 3.2 Financial gates and hybrid RAG

1. Auto-approval requires all of the following:
   - `requested_amount_cents <= 5000` ($50.00)
   - `delivered_days_ago <= policy_window_days`
   - `prior_refunds_90d == 0`
   - `intent != "escalation"`
   - `customer_tier != "enterprise"` for dispute exceptions
   - top retrieved policy grounding cosine score `>= 0.25` (or deterministic policy match)
   - `order.status` is not already `refunded`
2. Hybrid policy RAG combines 384-dimensional cosine similarity over HNSW with `ts_rank_cd` full-text ranking via Reciprocal Rank Fusion (`k = 60`):
   `RRF(d) = 1 / (60 + rank_vec(d)) + 1 / (60 + rank_fts(d))`
3. Optional LLM synthesis uses Gemini or OpenAI when keys are present and rate limits allow, validated with Pydantic `model_validate`. When keys are missing, invalid, or rate limited, the deterministic compiler executes the same graph nodes, checkpoints, interrupts, and resumes.

### 3.3 Edge cases and security guardrails

1. Loop guard: `step_count >= 12` routes deterministically to `escalation_fallback`.
2. Stale interrupt protection: resuming a completed/failed thread or passing a mismatched `expected_checkpoint_id` returns `409 Conflict`.
3. Fork immutability: forking from checkpoint `C_k` creates a new `thread_id` with `parent_thread_id` and `parent_checkpoint_id = C_k`, cloning checkpoints `0..k` without altering the source thread.
4. State patch whitelist: only `user_message`, `order_id`, `requested_amount_cents`, `customer_tier_override`, and `policy_override_note` can be patched on fork.
5. Modified payout bounds: reviewer `modified_amount_cents` must be integer cents within `0 <= amount <= min(max(requested_amount_cents * 1.5, total_cents), 500000)`.
6. Execution idempotency: `execute` computes a SHA-256 idempotency key from `(thread_id, order_id, approved_amount_cents)` and prevents duplicate refund entries.
7. Policy upload validation: max 20,000 characters, non-empty `policy_code`, zero-hit FTS safely degrades to vector-only ranking in RRF.
8. Input and workspace bounds: `workspace_id` matches `^[a-zA-Z0-9_-]{4,64}$`; `user_message <= 1200` chars; `reviewer_note <= 500` chars.
9. Anti-SSRF outbound webhook: HTTPS only, no embedded URL credentials, DNS resolution check blocking private/loopback/link-local/metadata IPs, redirects disabled, 4 second timeout, HMAC-SHA256 signature header.
10. Rate limiting: `10 / 120s` burst per salted IP hash, `40 / 24h` per IP, `200 / 24h` global. When hit, LLM calls degrade gracefully to deterministic execution.

### 3.4 Persistence tables

Isolated `graphops_*` tables in PostgreSQL (and matching tables in local SQLite WAL):

- `graphops_workspaces`
- `graphops_threads`
- `graphops_checkpoints`
- `graphops_writes`
- `graphops_policy_chunks` (`vector(384)` HNSW + `tsvector` GIN)
- `graphops_orders`
- `graphops_rate_limits`

All tables enforce fail-closed Row-Level Security using `app.workspace_id` and `app.rate_bucket` inside `SECURITY INVOKER` RPCs.

## 4. UI routes and visual system

1. `/` Live LangGraph DAG Studio: scenario composer, custom prompt form, interactive DAG topology canvas, streaming SSE execution timeline, hybrid RAG citations with RRF breakdown, and HITL interrupt approval panel.
2. `/checkpoints` Checkpoint History and Time-Travel Forking: thread selector, lineage tree badge, step-by-step checkpoint list, raw JSON state inspector, consecutive state delta view, and whitelisted fork form.
3. `/policies` Policy Knowledge Base and Order Ledger: add/delete custom Markdown policies, live hybrid RRF search tester, seeded order ledger, and JSON/CSV/print audit report export.

Visual tokens: Deep Slate Obsidian (`#0B1120`), Card Surface (`#111827`), Elevated Panel (`#1E293B`), Hairline Border (`#273549`), Primary Text (`#F8FAFC`), Muted Text (`#94A3B8`), Active Cyan (`#06B6D4`), Completed Emerald (`#10B981`), Interrupt Amber (`#F59E0B`), Violation Rose (`#F43F5E`). Typography: `Space Grotesk`, `Inter`, `JetBrains Mono` (`tabular-nums`).

## 5. Implementation and verification roadmap

1. Ecosystem audit, GitHub repository setup (`About` + 15 topics), `LICENSE`, `.env.example`, `docs/`, `README.md`, and refined `MASTER_PLAN.md`.
2. Apply `docs/supabase_schema.sql` to PostgreSQL and verify advisor cleanliness.
3. Build Python backend (`graphops/`, `api/index.py`), real LangGraph `StateGraph` + `BaseCheckpointSaver`, hybrid RAG, SSE streaming, anti-SSRF webhook, and `pytest` + `ruff`.
4. Build Next.js App Router frontend (`src/`) with responsive multi-device layout and accessible controls.
5. Verify tests, linter, TypeScript check, ESLint, production build, deploy to Vercel, verify live endpoints and SSE, and run 6-viewport Playwright + accessibility audit.
6. Final stage (deferred): logo, screenshots, demo GIF, and portfolio sync.
