# graphops

Stateful multi-agent support and escalation runtime built with LangGraph (Python 3.12), FastAPI, PostgreSQL checkpointing, hybrid `pgvector` and `tsvector` RAG, `interrupt()` human-in-the-loop approval gates, and time-travel thread forking.

## What it does

- Runs a real LangGraph `StateGraph` supervisor workflow (`supervisor`, `triage`, `policy_rag`, `tool_lookup`, `action_guard`, `hitl_pause`, `execute`, `reject_case`, `respond`, and loop guard `escalation_fallback`).
- Persists typed LangGraph checkpoints and pending writes through a custom `BaseCheckpointSaver` supporting both PostgreSQL (`SupabasePostgresSaver` via PostgREST RPCs and RLS) and local SQLite WAL (`SqliteWalSaver`).
- Retrieves policy clauses using hybrid Reciprocal Rank Fusion (`k = 60`) over `vector(384)` HNSW cosine similarity and PostgreSQL `tsvector` GIN full-text search.
- Pauses high-liability requests with `langgraph.types.interrupt()` when integer-cent thresholds, delivery windows, prior refund counts, VIP exceptions, or grounding thresholds trigger.
- Resumes paused threads via `Command(resume=...)` with `approved`, `rejected`, or `modified` decisions and reviewer audit fields.
- Forks execution from any past checkpoint into a new immutable thread lineage with whitelisted state overrides and consecutive state delta diffs.
- Streams live node transitions, retrieved citations, tool lookups, interrupts, and final responses over Server-Sent Events (SSE).
- Works with optional Gemini or OpenAI credentials and includes a full deterministic router and response compiler when API keys are omitted or rate limited.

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
| [temporag](https://github.com/alexandrmotologa/temporag) | Bi-temporal versioned RAG with PostgreSQL `daterange` GiST and decay scoring | Time-versioned document retrieval; does not manage stateful agent execution threads |
| [flowbench](https://github.com/alexandrmotologa/flowbench) | GenAI workflow model-mix Pareto optimizer and config compiler | Offline cost/quality optimizer; does not execute live support threads |
| [runforge](https://github.com/alexandrmotologa/runforge) | Go durable execution engine and trajectory-to-workflow compiler | Go workflow runtime; does not run Python LangGraph or hybrid `pgvector` policy RAG |
| [a2amesh](https://github.com/alexandrmotologa/a2amesh) | Agent2Agent protocol federation gateway and JWS AgentCard registry | Cross-agent transport gateway; does not manage internal thread checkpoints |

## Stack

- Backend: Python 3.12, FastAPI, Pydantic v2, LangGraph (`langgraph`, `langgraph-checkpoint`), `httpx`, `python-dotenv`
- Persistence: PostgreSQL (`pgvector` HNSW + `tsvector` GIN + RLS) via Supabase PostgREST RPCs, with automatic local SQLite WAL parity
- Frontend: Next.js 15 (App Router), React 19, TypeScript, Tailwind CSS
- Deployment: Vercel hybrid layout (Next.js frontend + Python ASGI entrypoint at `api/index.py`)

## Routes

- `/` : Live LangGraph DAG Studio, scenario composer, SSE trace timeline, hybrid RAG citations, and HITL interrupt gate.
- `/checkpoints` : Thread checkpoint history, step-by-step state delta viewer, and time-travel thread forking form.
- `/policies` : Policy knowledge base CRUD, live hybrid RRF search tester, seeded order ledger, and JSON/CSV/print audit export.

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

## Documentation

- [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md)
- [docs/LANGGRAPH_CHECKPOINTING.md](docs/LANGGRAPH_CHECKPOINTING.md)
- [docs/supabase_schema.sql](docs/supabase_schema.sql)
- [MASTER_PLAN.md](MASTER_PLAN.md)

## License

MIT. See [LICENSE](LICENSE).
