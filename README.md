<p align="center">
  <img src="docs/images/logo.png?raw=true" alt="graphops Logo" width="130" style="border-radius: 24px;" />
</p>

<h1 align="center">graphops</h1>

<p align="center">
  <a href="https://graphops-psi.vercel.app"><img src="https://img.shields.io/badge/Live_Demo-Vercel-06B6D4?style=flat-square&logo=vercel" alt="Live Demo" /></a>
  <img src="https://img.shields.io/badge/Python-3.12-3776AB?style=flat-square&logo=python&logoColor=white" alt="Python 3.12" />
  <img src="https://img.shields.io/badge/LangGraph-StateGraph-10B981?style=flat-square" alt="LangGraph" />
  <img src="https://img.shields.io/badge/FastAPI-SSE-009688?style=flat-square&logo=fastapi&logoColor=white" alt="FastAPI" />
  <img src="https://img.shields.io/badge/PostgreSQL-pgvector-336791?style=flat-square&logo=postgresql&logoColor=white" alt="PostgreSQL pgvector" />
  <img src="https://img.shields.io/badge/License-MIT-94A3B8?style=flat-square" alt="MIT License" />
</p>

<p align="center">
  Stateful multi-agent support and escalation runtime built with LangGraph (Python 3.12), FastAPI, PostgreSQL checkpointing, hybrid <code>pgvector</code> and <code>tsvector</code> RAG, <code>interrupt()</code> human-in-the-loop approval gates, and time-travel thread forking.
</p>

<p align="center">
  <img src="docs/images/graphops_demo.gif?raw=true" alt="graphops live workflow demo" width="900" />
</p>

## Live demo and screenshots

Live production console: https://graphops-psi.vercel.app

### Live LangGraph DAG Studio (paused at `interrupt()` gate)

<p align="center">
  <img src="docs/images/graphops_studio_interrupted.png?raw=true" alt="LangGraph DAG paused at interrupt() HITL gate" width="900" />
</p>

### Completed resolution after reviewer approval

<p align="center">
  <img src="docs/images/graphops_studio_completed.png?raw=true" alt="LangGraph DAG completed after approval resume" width="900" />
</p>

### Checkpoint history and time-travel thread forking

<p align="center">
  <img src="docs/images/graphops_checkpoints_fork.png?raw=true" alt="Checkpoint history, state deltas, and parent vs fork comparison" width="900" />
</p>

### Hybrid `pgvector` + `tsvector` policy RAG and order ledger

<p align="center">
  <img src="docs/images/graphops_policies_rag.png?raw=true" alt="Hybrid policy RAG tester and seeded order ledger" width="900" />
</p>

## What it does

- Runs a real LangGraph `StateGraph` supervisor workflow (`supervisor`, `triage`, `policy_rag`, `tool_lookup`, parallel `Send()` verification workers `fraud_velocity_check` / `carrier_claim_check` / `customer_tenure_check`, fan-in `risk_aggregator`, `action_guard`, 2-stage 4-Eyes gates `hitl_pause` / `second_hitl_pause`, `execute`, `reject_case`, `respond`, and loop guard `escalation_fallback` at `MAX_GRAPH_STEPS = 18`).
- Persists typed LangGraph checkpoints and pending writes through a custom `BaseCheckpointSaver` supporting both PostgreSQL (`SupabaseStore` via PostgREST RPCs and RLS) and local SQLite WAL (`SqliteWalStore`).
- Retrieves policy clauses using hybrid Reciprocal Rank Fusion (`k = 60`) over `vector(384)` HNSW cosine similarity and PostgreSQL `tsvector` GIN full-text search.
- Pauses high-liability requests with `langgraph.types.interrupt()` when integer-cent limits, policy windows, prior refund counts, overpayment checks, negative monetary inputs, VIP/Enterprise rules, or grounding floors trigger.
- Resumes paused threads via `Command(resume=...)` with `approved`, `rejected`, or `modified` decisions, reviewer audit fields, role/channel authority checks (`external_agent`, `support_l2`, `ops_lead`, `finance_controller`), and live order drift detection (`HTTP 409` on mid-pause order mutation).
- Routes paused threads to team queues (`support_ops`, `operations_leads`, `finance_approvals`, `risk_and_legal_ops`) with dynamic SLA status (`on_time`, `at_risk`, `breached`), idempotent `/api/threads/sweep-sla` escalation hooks, multi-team queue filters in `/`, and read-time checkpoint schema upcasting (`v1` to `v6`).
- Enforces Dual Control (4-Eyes Quorum) on claims >= `$1,000.00` or disputed Enterprise orders with distinct actor IDs, stage-2 payout caps, chained SHA-256 receipts verified in `execute_node`, atomic compare-and-swap locking (`claim_thread_for_resume`), optional `Idempotency-Key` caching, outbound webhook delivery logging with retry (`GET /api/threads/{thread_id}/webhooks`, `POST /api/webhooks/{delivery_id}/retry`), checkpoint compaction with deduplicated `state_blobs` (`POST /api/threads/{thread_id}/compact`), and signed compliance bundle exports (`format=signed_bundle`).
- Supports blue/green draining of legacy `v1.x` linear checkpoints via `_graph_builders` (`register_graph_version`, `resumed_via_graph_version`), free-form zero-login `GRAPHOPS_AUTH_MODE=demo`, or strict Bearer HS256 JWT verification via `GRAPHOPS_AUTH_MODE=oidc_hs256`.
- Supports HMAC-SHA256 signed machine-to-machine resumes at `POST /api/threads/{thread_id}/resume/callback` with a 300-second anti-replay window (`X-GraphOps-Timestamp`, `X-GraphOps-Signature-256`), per-`key_id` keyring (`GRAPHOPS_RESUME_KEYRING_JSON`), and single-use scoped resume tokens (`POST /api/threads/{thread_id}/resume-token` and `POST /api/threads/{thread_id}/resume/token` tracking `hitl_consumed_jti`).
- Provides non-mutating Policy Blast-Radius Replay (`POST /api/policies/simulate-impact` and `/policies` UI simulator) plus idempotent post-execution Saga payout reversals (`POST /api/threads/{thread_id}/compensate`, strictly gated by `finance_controller` RBAC and recording `reverse_ledger_adjustment`).
- Forks execution from any past checkpoint into a new immutable thread lineage with whitelisted state overrides (`user_message`, `order_id`, `requested_amount_cents`, `customer_tier_override`, `policy_override_note`), re-fetching order snapshots when `order_id` changes and showing parent vs fork outcomes side by side.
- Streams live node transitions, retrieved citations, tool lookups, interrupts, and final responses over Server-Sent Events (SSE).
- Works with optional Gemini or OpenAI credentials and includes a deterministic router and response compiler when API keys are omitted or rate limited.

## Ecosystem positioning

Each repository in this ecosystem owns a distinct layer with zero functional overlap:

| Companion Repository | Responsibility | Boundary vs `graphops` |
| --- | --- | --- |
| [convosim](https://github.com/alexandrmotologa/convosim) | Pre-deployment adversarial multi-turn simulator with JUnit CI gates | Tests external bots with synthetic personas; does not run a live LangGraph API with Postgres checkpoints |
| [swarmpulse](https://github.com/alexandrmotologa/swarmpulse) | Real-time OTLP proxy, deadlock detector, and loop circuit breaker | Observability proxy; does not own workflow state graphs or `interrupt()` approval gates |
| [tracereplay](https://github.com/alexandrmotologa/tracereplay) | Offline trajectory recorder and regression test generator | Records and replays traces offline; not a live FastAPI + LangGraph runtime |
| [agentloop](https://github.com/alexandrmotologa/agentloop) | Self-healing workflow engine with DLQ state freezing and reflection repair | Custom DLQ runner; does not use Python LangGraph `StateGraph` or `BaseCheckpointSaver` |
| [teleops](https://github.com/alexandrmotologa/teleops) | Telegram `aiogram 3` customer operations bot with policy FSM | Telegram transport bot; does not provide a DAG studio, SSE trace stream, or time-travel forking |
| [tenantrag](https://github.com/alexandrmotologa/tenantrag) | Multi-tenant RLS RAG gateway comparing pre-filtered vs post-filtered search | Retrieval access-control gateway; does not orchestrate multi-agent state machines |
| [temporag](https://github.com/alexandrmotologa/temporag) | Bi-temporal versioned RAG with PostgreSQL `daterange` GiST and decay scoring | Time-versioned document retrieval; does not manage stateful execution threads |
| [flowbench](https://github.com/alexandrmotologa/flowbench) | GenAI workflow model-mix Pareto optimizer and config compiler | Offline cost/quality optimizer; does not execute live support threads |
| [runforge](https://github.com/alexandrmotologa/runforge) | Go durable execution engine and trajectory-to-workflow compiler | Go workflow runtime; does not run Python LangGraph or hybrid `pgvector` policy RAG |
| [a2amesh](https://github.com/alexandrmotologa/a2amesh) | Agent2Agent protocol federation gateway and JWS AgentCard registry | Cross-agent transport gateway; does not manage internal checkpoint history |

## Stack

- Backend: Python 3.12, FastAPI, Pydantic v2, LangGraph (`langgraph`, `langgraph-checkpoint`), `httpx`, `python-dotenv`
- Persistence: PostgreSQL (`pgvector` HNSW + `tsvector` GIN + RLS) via Supabase PostgREST RPCs, with automatic local SQLite WAL parity
- Frontend: Next.js 15.5 (App Router), React 19, TypeScript, Tailwind CSS
- Deployment: Vercel hybrid layout (Next.js frontend + Python ASGI entrypoint at `api/index.py`)

## Routes

- `/` : Live LangGraph DAG Studio, scenario composer, multi-team queue filters, SLA sweep trigger, node inspector, SSE trace timeline, hybrid RAG citations, HITL interrupt gate with scoped token generator, and Saga reversal controls.
- `/checkpoints` : Thread checkpoint history, step-by-step state delta viewer, parent vs fork comparison, frozen authority/receipt audit metadata, CSV/JSON audit export, and time-travel thread forking form.
- `/policies` : Policy knowledge base CRUD, Policy Blast-Radius Replay simulator, live hybrid RRF search tester, seeded order ledger, and printable compliance view.

## Local setup

### 1. Python backend

```bash
python -m venv .venv
source .venv/bin/activate   # Windows PowerShell: .venv\Scripts\Activate.ps1
pip install -r requirements.txt
cp .env.example .env
uvicorn graphops.server:app --reload --port 8000
```

Without Supabase variables, the backend initializes `.graphops/graphops.db` in SQLite WAL mode and seeds realistic orders and policies automatically.

### 2. PostgreSQL / Supabase schema

Apply [docs/supabase_schema.sql](docs/supabase_schema.sql) to your PostgreSQL database with `pgvector` enabled, then set `GRAPHOPS_STORAGE_MODE=supabase`, `SUPABASE_URL`, and `SUPABASE_ANON_KEY` in `.env`.

### 3. Next.js frontend

```bash
npm install
npm run dev
```

Open `http://localhost:3000`. In local development, `next.config.ts` proxies `/api/*` requests to `http://127.0.0.1:8000`.

## Verification

```bash
pytest -v
ruff check .
npx tsc --noEmit
npm run lint
npm run build
```

## Security controls

- Strict input and workspace ID validation (`^[a-zA-Z0-9_-]{4,64}$`), integer-cent financial math, overpayment detection, and mid-pause order drift hashing (`order_state_hash`).
- Fail-closed execution receipts: `hitl_pause_node` writes a SHA-256 `record_hitl_approval_receipt`, `execute_node` verifies both receipt and `hitl_approval_payload_hash` in constant time before any ledger write (blocking mismatches at `$0.00` with `blocked_unverified_approval`), and post-execute forks strip parent execution receipts.
- Dual-mode resume authorization and Saga RBAC: frictionless role selector on `/api/threads/{thread_id}/resume` in `GRAPHOPS_AUTH_MODE=demo` (`GRAPHOPS_REQUIRE_RESUME_AUTH=false`), verified HS256 Bearer JWT claims in `GRAPHOPS_AUTH_MODE=oidc_hs256`, mandatory HMAC-SHA256 verification and 300s timestamp skew checks on `/api/threads/{thread_id}/resume/callback` (with per-`key_id` keyring via `GRAPHOPS_RESUME_KEYRING_JSON`) and on `/resume-token` when `GRAPHOPS_REQUIRE_RESUME_AUTH=true`, atomic CAS resume claiming (`claim_thread_for_resume`), `Idempotency-Key` conflict guards, no demo scoped-token fallback in `production`, and unconditional `finance_controller` RBAC on `/api/threads/{thread_id}/compensate`.
- Anti-SSRF outbound escalation webhook (HTTPS only, no embedded URL credentials, DNS private/loopback/link-local/metadata IP blocklist, redirects disabled, HMAC-SHA256 `X-GraphOps-Signature-256`).
- CSV export formula-injection neutralization (`=`, `+`, `-`, `@`, `\t`, `\r`).
- Atomic fail-closed Row-Level Security on PostgreSQL tables with `SECURITY INVOKER` RPCs and burst/daily IP rate limiting on optional LLM synthesis.

## Documentation

- [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md)
- [docs/LANGGRAPH_CHECKPOINTING.md](docs/LANGGRAPH_CHECKPOINTING.md)
- [docs/supabase_schema.sql](docs/supabase_schema.sql)
- [MASTER_PLAN.md](MASTER_PLAN.md)

## License

MIT. See [LICENSE](LICENSE).
