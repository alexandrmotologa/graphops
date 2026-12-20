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
