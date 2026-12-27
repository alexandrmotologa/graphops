"""Unified persistence store supporting Supabase PostgREST RPCs and SQLite WAL parity."""

from __future__ import annotations

import hashlib
import json
import sqlite3
import threading
import time
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Protocol

import httpx

from graphops.config import RRF_K, Settings
from graphops.embeddings import cosine_similarity, embed_text, tokenize, vector_to_pgvector
from graphops.seed import SEED_ORDERS, SEED_POLICIES
from graphops.state import OrderRecord, PolicyCitation, PolicyRecord, ThreadSummary


def _now_iso() -> str:
    return datetime.now(UTC).isoformat()


class GraphOpsStore(Protocol):
    backend_name: str

    def ensure_workspace(self, workspace_id: str) -> None: ...
    def list_policies(self, workspace_id: str) -> list[PolicyRecord]: ...
    def upsert_policy(
        self,
        workspace_id: str,
        policy_code: str,
        title: str,
        content: str,
        category: str,
        policy_window_days: int,
        auto_limit_cents: int,
        is_seeded: bool = False,
    ) -> PolicyRecord: ...
    def delete_policy(self, workspace_id: str, policy_code: str) -> bool: ...
    def hybrid_search_policies(
        self,
        workspace_id: str,
        query_text: str,
        limit: int = 5,
        rrf_k: int = RRF_K,
    ) -> list[PolicyCitation]: ...
    def list_orders(self, workspace_id: str) -> list[OrderRecord]: ...
    def get_order(self, workspace_id: str, order_id: str) -> OrderRecord | None: ...
    def upsert_order(self, workspace_id: str, order: OrderRecord) -> OrderRecord: ...
    def upsert_thread(self, workspace_id: str, thread: ThreadSummary) -> None: ...
    def list_threads(self, workspace_id: str, limit: int = 50) -> list[ThreadSummary]: ...
    def get_thread(self, workspace_id: str, thread_id: str) -> ThreadSummary | None: ...
    def delete_thread(self, workspace_id: str, thread_id: str) -> bool: ...
    def put_checkpoint(
        self,
        workspace_id: str,
        thread_id: str,
        checkpoint_ns: str,
        checkpoint_id: str,
        parent_checkpoint_id: str | None,
        node_name: str,
        step_index: int,
        checkpoint_type: str,
        checkpoint_b64: str,
        metadata_type: str,
        metadata_b64: str,
        state_json: dict[str, Any],
        pending_interrupt: dict[str, Any] | None = None,
        duration_ms: int = 0,
    ) -> None: ...
    def list_checkpoints(
        self,
        workspace_id: str,
        thread_id: str,
        checkpoint_ns: str = "",
        limit: int = 100,
    ) -> list[dict[str, Any]]: ...
    def put_write(
        self,
        workspace_id: str,
        thread_id: str,
        checkpoint_ns: str,
        checkpoint_id: str,
        task_id: str,
        idx: int,
        channel: str,
        value_type: str,
        value_b64: str,
        task_path: str = "",
    ) -> None: ...
    def list_writes(
        self,
        workspace_id: str,
        thread_id: str,
        checkpoint_ns: str,
        checkpoint_id: str,
    ) -> list[dict[str, Any]]: ...
    def consume_rate_limit(
        self,
        bucket_key: str,
        window_seconds: int,
        max_requests: int,
    ) -> tuple[bool, int, int]: ...
    def claim_thread_for_resume(
        self,
        workspace_id: str,
        thread_id: str,
        expected_checkpoint_id: str | None = None,
    ) -> tuple[bool, str | None]: ...
    def delete_checkpoint(
        self,
        workspace_id: str,
        thread_id: str,
        checkpoint_ns: str,
        checkpoint_id: str,
    ) -> bool: ...
    def get_idempotency(
        self,
        workspace_id: str,
        scope: str,
        idempotency_key: str,
    ) -> dict[str, Any] | None: ...
    def save_idempotency(
        self,
        workspace_id: str,
        scope: str,
        idempotency_key: str,
        request_hash: str,
        status_code: int,
        response_json: dict[str, Any],
    ) -> None: ...
    def record_webhook_delivery(
        self,
        workspace_id: str,
        thread_id: str,
        event_type: str,
        target_url_redacted: str,
        payload_json: dict[str, Any],
        status: str,
        attempts: int = 1,
        http_status: int | None = None,
        last_error: str | None = None,
        delivery_id: str | None = None,
    ) -> dict[str, Any]: ...
    def list_webhook_deliveries(
        self,
        workspace_id: str,
        thread_id: str,
    ) -> list[dict[str, Any]]: ...
    def get_webhook_delivery(
        self,
        workspace_id: str,
        delivery_id: str,
    ) -> dict[str, Any] | None: ...
    def put_state_blob(
        self,
        workspace_id: str,
        blob_hash: str,
        payload_json: Any,
    ) -> int: ...
    def get_state_blob(
        self,
        workspace_id: str,
        blob_hash: str,
    ) -> Any | None: ...


def _policy_id(workspace_id: str, policy_code: str) -> str:
    digest = hashlib.sha256(f"{workspace_id}:{policy_code}".encode()).hexdigest()[:16]
    return f"pol_{digest}"


def _lexical_rank_score(query_tokens: list[str], doc_text: str) -> float:
    if not query_tokens:
        return 0.0
    doc_tokens = tokenize(doc_text)
    if not doc_tokens:
        return 0.0
    counts: dict[str, int] = {}
    for tok in doc_tokens:
        counts[tok] = counts.get(tok, 0) + 1
    score = 0.0
    unique_q = set(query_tokens)
    for tok in unique_q:
        tf = counts.get(tok, 0)
        if tf > 0:
            score += (tf * 1.6) / (tf + 0.8 + 0.25 * (len(doc_tokens) / 40.0))
    # Exact policy code boost
    upper_doc = doc_text.upper()
    for tok in unique_q:
        if "-" in tok and tok.upper() in upper_doc:
            score += 2.5
    return round(score, 6)


class SqliteWalStore:
    """Thread-safe local SQLite WAL persistence with full schema parity."""

    backend_name = "sqlite_wal"

    def __init__(self, db_path: Path) -> None:
        self.db_path = Path(db_path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.RLock()
        self._seeded_workspaces: set[str] = set()
        self._init_schema()

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(str(self.db_path), timeout=15.0, check_same_thread=False)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode=WAL;")
        conn.execute("PRAGMA foreign_keys=ON;")
        conn.execute("PRAGMA busy_timeout=5000;")
        return conn

    def _init_schema(self) -> None:
        with self._lock, self._connect() as conn:
            conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS workspaces (
                  workspace_id TEXT PRIMARY KEY,
                  label TEXT NOT NULL DEFAULT 'Operations Workspace',
                  created_at TEXT NOT NULL,
                  last_seen_at TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS threads (
                  thread_id TEXT PRIMARY KEY,
                  workspace_id TEXT NOT NULL,
                  title TEXT NOT NULL,
                  scenario_key TEXT,
                  status TEXT NOT NULL,
                  outcome TEXT,
                  current_node TEXT NOT NULL,
                  step_count INTEGER NOT NULL DEFAULT 0,
                  parent_thread_id TEXT,
                  parent_checkpoint_id TEXT,
                  fork_from_node TEXT,
                  initial_message TEXT NOT NULL,
                  order_id TEXT,
                  execution_mode TEXT NOT NULL DEFAULT 'deterministic_fallback',
                  final_response TEXT,
                  created_at TEXT NOT NULL,
                  updated_at TEXT NOT NULL
                );
                CREATE INDEX IF NOT EXISTS idx_threads_ws_upd
                  ON threads (workspace_id, updated_at DESC);
                CREATE TABLE IF NOT EXISTS checkpoints (
                  workspace_id TEXT NOT NULL,
                  thread_id TEXT NOT NULL,
                  checkpoint_ns TEXT NOT NULL DEFAULT '',
                  checkpoint_id TEXT NOT NULL,
                  parent_checkpoint_id TEXT,
                  node_name TEXT NOT NULL,
                  step_index INTEGER NOT NULL DEFAULT 0,
                  checkpoint_type TEXT NOT NULL,
                  checkpoint_b64 TEXT NOT NULL,
                  metadata_type TEXT NOT NULL,
                  metadata_b64 TEXT NOT NULL,
                  state_json TEXT NOT NULL,
                  pending_interrupt TEXT,
                  duration_ms INTEGER NOT NULL DEFAULT 0,
                  created_at TEXT NOT NULL,
                  PRIMARY KEY (workspace_id, thread_id, checkpoint_ns, checkpoint_id)
                );
                CREATE INDEX IF NOT EXISTS idx_checkpoints_thread_step
                  ON checkpoints (workspace_id, thread_id, step_index ASC, created_at ASC);
                CREATE TABLE IF NOT EXISTS writes (
                  workspace_id TEXT NOT NULL,
                  thread_id TEXT NOT NULL,
                  checkpoint_ns TEXT NOT NULL DEFAULT '',
                  checkpoint_id TEXT NOT NULL,
                  task_id TEXT NOT NULL,
                  idx INTEGER NOT NULL,
                  channel TEXT NOT NULL,
                  value_type TEXT NOT NULL,
                  value_b64 TEXT NOT NULL,
                  task_path TEXT NOT NULL DEFAULT '',
                  created_at TEXT NOT NULL,
                  PRIMARY KEY (workspace_id, thread_id, checkpoint_ns, checkpoint_id, task_id, idx)
                );
                CREATE TABLE IF NOT EXISTS policy_chunks (
                  id TEXT PRIMARY KEY,
                  workspace_id TEXT NOT NULL,
                  policy_code TEXT NOT NULL,
                  title TEXT NOT NULL,
                  content TEXT NOT NULL,
                  category TEXT NOT NULL,
                  policy_window_days INTEGER NOT NULL DEFAULT 30,
                  auto_limit_cents INTEGER NOT NULL DEFAULT 5000,
                  embedding_json TEXT NOT NULL,
                  is_seeded INTEGER NOT NULL DEFAULT 0,
                  created_at TEXT NOT NULL,
                  UNIQUE (workspace_id, policy_code)
                );
                CREATE TABLE IF NOT EXISTS orders (
                  workspace_id TEXT NOT NULL,
                  order_id TEXT NOT NULL,
                  customer_name TEXT NOT NULL,
                  customer_tier TEXT NOT NULL,
                  total_cents INTEGER NOT NULL,
                  delivered_days_ago INTEGER NOT NULL,
                  status TEXT NOT NULL,
                  prior_refunds_90d INTEGER NOT NULL DEFAULT 0,
                  sku_summary TEXT NOT NULL,
                  region TEXT NOT NULL,
                  is_seeded INTEGER NOT NULL DEFAULT 0,
                  created_at TEXT NOT NULL,
                  PRIMARY KEY (workspace_id, order_id)
                );
                CREATE TABLE IF NOT EXISTS rate_limits (
                  bucket_key TEXT PRIMARY KEY,
                  request_count INTEGER NOT NULL DEFAULT 0,
                  window_reset_ts REAL NOT NULL,
                  updated_at REAL NOT NULL
                );
                CREATE TABLE IF NOT EXISTS idempotency_records (
                  workspace_id TEXT NOT NULL,
                  scope TEXT NOT NULL,
                  idempotency_key TEXT NOT NULL,
                  request_hash TEXT NOT NULL,
                  status_code INTEGER NOT NULL DEFAULT 200,
                  response_json TEXT NOT NULL,
                  created_at TEXT NOT NULL,
                  PRIMARY KEY (workspace_id, scope, idempotency_key)
                );
                CREATE TABLE IF NOT EXISTS webhook_deliveries (
                  delivery_id TEXT PRIMARY KEY,
                  workspace_id TEXT NOT NULL,
                  thread_id TEXT NOT NULL,
                  event_type TEXT NOT NULL,
                  target_url_redacted TEXT NOT NULL,
                  payload_json TEXT NOT NULL,
                  status TEXT NOT NULL,
                  attempts INTEGER NOT NULL DEFAULT 1,
                  http_status INTEGER,
                  last_error TEXT,
                  created_at TEXT NOT NULL,
                  updated_at TEXT NOT NULL
                );
                CREATE INDEX IF NOT EXISTS idx_webhook_deliv_thread
                  ON webhook_deliveries (workspace_id, thread_id, created_at DESC);
                CREATE TABLE IF NOT EXISTS state_blobs (
                  workspace_id TEXT NOT NULL,
                  blob_hash TEXT NOT NULL,
                  payload_json TEXT NOT NULL,
                  byte_size INTEGER NOT NULL DEFAULT 0,
                  created_at TEXT NOT NULL,
                  PRIMARY KEY (workspace_id, blob_hash)
                );
                """
            )
            # Additive migration for pre-v2.0 SQLite WAL databases
            cols = {r[1] for r in conn.execute("PRAGMA table_info(threads)").fetchall()}
            if "current_checkpoint_id" not in cols:
                conn.execute("ALTER TABLE threads ADD COLUMN current_checkpoint_id TEXT;")

    def ensure_workspace(self, workspace_id: str) -> None:
        if workspace_id in self._seeded_workspaces:
            return
        now = _now_iso()
        with self._lock, self._connect() as conn:
            conn.execute(
                """
                INSERT INTO workspaces (workspace_id, created_at, last_seen_at)
                VALUES (?, ?, ?)
                ON CONFLICT (workspace_id) DO UPDATE SET last_seen_at = excluded.last_seen_at
                """,
                (workspace_id, now, now),
            )
            pol_count = conn.execute(
                "SELECT COUNT(*) FROM policy_chunks WHERE workspace_id = ?", (workspace_id,)
            ).fetchone()[0]
            if pol_count == 0:
                for p in SEED_POLICIES:
                    text = f"{p['policy_code']} {p['title']} {p['category']} {p['content']}"
                    vec = embed_text(text)
                    conn.execute(
                        """
                        INSERT OR IGNORE INTO policy_chunks (
                          id, workspace_id, policy_code, title, content, category,
                          policy_window_days, auto_limit_cents, embedding_json, is_seeded, created_at
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 1, ?)
                        """,
                        (
                            _policy_id(workspace_id, p["policy_code"]),
                            workspace_id,
                            p["policy_code"],
                            p["title"],
                            p["content"],
                            p["category"],
                            p["policy_window_days"],
                            p["auto_limit_cents"],
                            json.dumps(vec),
                            now,
                        ),
                    )
            ord_count = conn.execute(
                "SELECT COUNT(*) FROM orders WHERE workspace_id = ?", (workspace_id,)
            ).fetchone()[0]
            if ord_count == 0:
                for o in SEED_ORDERS:
                    conn.execute(
                        """
                        INSERT OR IGNORE INTO orders (
                          workspace_id, order_id, customer_name, customer_tier, total_cents,
                          delivered_days_ago, status, prior_refunds_90d, sku_summary, region,
                          is_seeded, created_at
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 1, ?)
                        """,
                        (
                            workspace_id,
                            o.order_id,
                            o.customer_name,
                            o.customer_tier,
                            o.total_cents,
                            o.delivered_days_ago,
                            o.status,
                            o.prior_refunds_90d,
                            o.sku_summary,
                            o.region,
                            now,
                        ),
                    )
        self._seeded_workspaces.add(workspace_id)

    def list_policies(self, workspace_id: str) -> list[PolicyRecord]:
        with self._lock, self._connect() as conn:
            rows = conn.execute(
                """
                SELECT id, policy_code, title, content, category, policy_window_days,
                       auto_limit_cents, is_seeded, created_at
                FROM policy_chunks WHERE workspace_id = ? ORDER BY policy_code ASC
                """,
                (workspace_id,),
            ).fetchall()
        return [
            PolicyRecord(
                id=r["id"],
                policy_code=r["policy_code"],
                title=r["title"],
                content=r["content"],
                category=r["category"],
                policy_window_days=r["policy_window_days"],
                auto_limit_cents=r["auto_limit_cents"],
                is_seeded=bool(r["is_seeded"]),
                created_at=r["created_at"],
            )
            for r in rows
        ]

    def upsert_policy(
        self,
        workspace_id: str,
        policy_code: str,
        title: str,
        content: str,
        category: str,
        policy_window_days: int,
        auto_limit_cents: int,
        is_seeded: bool = False,
    ) -> PolicyRecord:
        pid = _policy_id(workspace_id, policy_code)
        now = _now_iso()
        vec = embed_text(f"{policy_code} {title} {category} {content}")
        with self._lock, self._connect() as conn:
            conn.execute(
                """
                INSERT INTO policy_chunks (
                  id, workspace_id, policy_code, title, content, category,
                  policy_window_days, auto_limit_cents, embedding_json, is_seeded, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT (workspace_id, policy_code) DO UPDATE SET
                  title = excluded.title,
                  content = excluded.content,
                  category = excluded.category,
                  policy_window_days = excluded.policy_window_days,
                  auto_limit_cents = excluded.auto_limit_cents,
                  embedding_json = excluded.embedding_json
                """,
                (
                    pid,
                    workspace_id,
                    policy_code,
                    title,
                    content,
                    category,
                    policy_window_days,
                    auto_limit_cents,
                    json.dumps(vec),
                    1 if is_seeded else 0,
                    now,
                ),
            )
        return PolicyRecord(
            id=pid,
            policy_code=policy_code,
            title=title,
            content=content,
            category=category,
            policy_window_days=policy_window_days,
            auto_limit_cents=auto_limit_cents,
            is_seeded=is_seeded,
            created_at=now,
        )

    def delete_policy(self, workspace_id: str, policy_code: str) -> bool:
        with self._lock, self._connect() as conn:
            cur = conn.execute(
                "DELETE FROM policy_chunks WHERE workspace_id = ? AND policy_code = ? AND is_seeded = 0",
                (workspace_id, policy_code),
            )
            return cur.rowcount > 0

    def hybrid_search_policies(
        self,
        workspace_id: str,
        query_text: str,
        limit: int = 5,
        rrf_k: int = RRF_K,
    ) -> list[PolicyCitation]:
        q_vec = embed_text(query_text)
        q_tokens = tokenize(query_text)
        with self._lock, self._connect() as conn:
            rows = conn.execute(
                """
                SELECT id, policy_code, title, content, category, policy_window_days,
                       auto_limit_cents, embedding_json
                FROM policy_chunks WHERE workspace_id = ?
                """,
                (workspace_id,),
            ).fetchall()

        scored: list[dict[str, Any]] = []
        for r in rows:
            emb = json.loads(r["embedding_json"])
            cos = cosine_similarity(q_vec, emb)
            doc_text = f"{r['policy_code']} {r['title']} {r['category']} {r['content']}"
            fts = _lexical_rank_score(q_tokens, doc_text)
            scored.append(
                {
                    "row": r,
                    "cos": cos,
                    "fts": fts,
                }
            )

        vec_order = sorted(scored, key=lambda x: (-x["cos"], x["row"]["policy_code"]))
        vec_pos = {item["row"]["id"]: idx + 1 for idx, item in enumerate(vec_order)}

        fts_hits = [x for x in scored if x["fts"] > 0]
        fts_order = sorted(fts_hits, key=lambda x: (-x["fts"], x["row"]["policy_code"]))
        fts_pos = {item["row"]["id"]: idx + 1 for idx, item in enumerate(fts_order)}

        fused: list[PolicyCitation] = []
        for item in scored:
            r = item["row"]
            did = r["id"]
            rv = vec_pos.get(did)
            rf = fts_pos.get(did)
            rrf = (1.0 / (rrf_k + rv) if rv else 0.0) + (1.0 / (rrf_k + rf) if rf else 0.0)
            fused.append(
                PolicyCitation(
                    id=did,
                    policy_code=r["policy_code"],
                    title=r["title"],
                    content=r["content"],
                    category=r["category"],
                    policy_window_days=r["policy_window_days"],
                    auto_limit_cents=r["auto_limit_cents"],
                    cosine_score=round(item["cos"], 6),
                    fts_rank=round(item["fts"], 6),
                    vector_pos=rv,
                    fts_pos=rf,
                    rrf_score=round(rrf, 6),
                )
            )
        fused.sort(key=lambda c: (-c.rrf_score, -c.cosine_score, c.policy_code))
        return fused[: max(1, min(limit, 20))]

    def list_orders(self, workspace_id: str) -> list[OrderRecord]:
        with self._lock, self._connect() as conn:
            rows = conn.execute(
                """
                SELECT order_id, customer_name, customer_tier, total_cents, delivered_days_ago,
                       status, prior_refunds_90d, sku_summary, region, is_seeded
                FROM orders WHERE workspace_id = ? ORDER BY order_id ASC
                """,
                (workspace_id,),
            ).fetchall()
        return [
            OrderRecord(
                order_id=r["order_id"],
                customer_name=r["customer_name"],
                customer_tier=r["customer_tier"],
                total_cents=r["total_cents"],
                delivered_days_ago=r["delivered_days_ago"],
                status=r["status"],
                prior_refunds_90d=r["prior_refunds_90d"],
                sku_summary=r["sku_summary"],
                region=r["region"],
                is_seeded=bool(r["is_seeded"]),
            )
            for r in rows
        ]

    def get_order(self, workspace_id: str, order_id: str) -> OrderRecord | None:
        with self._lock, self._connect() as conn:
            r = conn.execute(
                """
                SELECT order_id, customer_name, customer_tier, total_cents, delivered_days_ago,
                       status, prior_refunds_90d, sku_summary, region, is_seeded
                FROM orders WHERE workspace_id = ? AND UPPER(order_id) = UPPER(?) LIMIT 1
                """,
                (workspace_id, order_id),
            ).fetchone()
        if not r:
            return None
        return OrderRecord(
            order_id=r["order_id"],
            customer_name=r["customer_name"],
            customer_tier=r["customer_tier"],
            total_cents=r["total_cents"],
            delivered_days_ago=r["delivered_days_ago"],
            status=r["status"],
            prior_refunds_90d=r["prior_refunds_90d"],
            sku_summary=r["sku_summary"],
            region=r["region"],
            is_seeded=bool(r["is_seeded"]),
        )

    def upsert_order(self, workspace_id: str, order: OrderRecord) -> OrderRecord:
        now = _now_iso()
        with self._lock, self._connect() as conn:
            conn.execute(
                """
                INSERT INTO orders (
                  workspace_id, order_id, customer_name, customer_tier, total_cents,
                  delivered_days_ago, status, prior_refunds_90d, sku_summary, region,
                  is_seeded, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT (workspace_id, order_id) DO UPDATE SET
                  customer_name = excluded.customer_name,
                  customer_tier = excluded.customer_tier,
                  total_cents = excluded.total_cents,
                  delivered_days_ago = excluded.delivered_days_ago,
                  status = excluded.status,
                  prior_refunds_90d = excluded.prior_refunds_90d,
                  sku_summary = excluded.sku_summary,
                  region = excluded.region,
                  is_seeded = excluded.is_seeded
                """,
                (
                    workspace_id,
                    order.order_id.upper(),
                    order.customer_name,
                    order.customer_tier,
                    int(order.total_cents),
                    int(order.delivered_days_ago),
                    order.status,
                    int(order.prior_refunds_90d),
                    order.sku_summary,
                    order.region,
                    1 if order.is_seeded else 0,
                    now,
                ),
            )
        return order.model_copy(update={"order_id": order.order_id.upper()})

    def upsert_thread(self, workspace_id: str, thread: ThreadSummary) -> None:
        now = _now_iso()
        with self._lock, self._connect() as conn:
            conn.execute(
                """
                INSERT INTO threads (
                  thread_id, workspace_id, title, scenario_key, status, outcome,
                  current_node, step_count, parent_thread_id, parent_checkpoint_id,
                  fork_from_node, initial_message, order_id, execution_mode,
                  final_response, created_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT (thread_id) DO UPDATE SET
                  title = excluded.title,
                  status = excluded.status,
                  outcome = excluded.outcome,
                  current_node = excluded.current_node,
                  step_count = excluded.step_count,
                  execution_mode = excluded.execution_mode,
                  final_response = excluded.final_response,
                  updated_at = excluded.updated_at
                WHERE threads.workspace_id = excluded.workspace_id
                """,
                (
                    thread.thread_id,
                    workspace_id,
                    thread.title,
                    thread.scenario_key,
                    thread.status,
                    thread.outcome,
                    thread.current_node,
                    thread.step_count,
                    thread.parent_thread_id,
                    thread.parent_checkpoint_id,
                    thread.fork_from_node,
                    thread.initial_message,
                    thread.order_id,
                    thread.execution_mode,
                    thread.final_response,
                    thread.created_at or now,
                    now,
                ),
            )

    def list_threads(self, workspace_id: str, limit: int = 50) -> list[ThreadSummary]:
        with self._lock, self._connect() as conn:
            rows = conn.execute(
                """
                SELECT * FROM threads WHERE workspace_id = ?
                ORDER BY updated_at DESC LIMIT ?
                """,
                (workspace_id, max(1, min(limit, 200))),
            ).fetchall()
        return [self._row_to_thread(r) for r in rows]

    def get_thread(self, workspace_id: str, thread_id: str) -> ThreadSummary | None:
        with self._lock, self._connect() as conn:
            r = conn.execute(
                "SELECT * FROM threads WHERE workspace_id = ? AND thread_id = ? LIMIT 1",
                (workspace_id, thread_id),
            ).fetchone()
        return self._row_to_thread(r) if r else None

    def delete_thread(self, workspace_id: str, thread_id: str) -> bool:
        with self._lock, self._connect() as conn:
            conn.execute(
                "DELETE FROM writes WHERE workspace_id = ? AND thread_id = ?",
                (workspace_id, thread_id),
            )
            conn.execute(
                "DELETE FROM checkpoints WHERE workspace_id = ? AND thread_id = ?",
                (workspace_id, thread_id),
            )
            cur = conn.execute(
                "DELETE FROM threads WHERE workspace_id = ? AND thread_id = ?",
                (workspace_id, thread_id),
            )
            return cur.rowcount > 0

    @staticmethod
    def _row_to_thread(r: sqlite3.Row) -> ThreadSummary:
        return ThreadSummary(
            thread_id=r["thread_id"],
            title=r["title"],
            scenario_key=r["scenario_key"],
            status=r["status"],
            outcome=r["outcome"],
            current_node=r["current_node"],
            current_checkpoint_id=(
                r["current_checkpoint_id"] if "current_checkpoint_id" in r.keys() else None
            ),
            step_count=r["step_count"],
            parent_thread_id=r["parent_thread_id"],
            parent_checkpoint_id=r["parent_checkpoint_id"],
            fork_from_node=r["fork_from_node"],
            initial_message=r["initial_message"],
            order_id=r["order_id"],
            execution_mode=r["execution_mode"],
            final_response=r["final_response"],
            created_at=r["created_at"],
            updated_at=r["updated_at"],
        )

    def put_checkpoint(
        self,
        workspace_id: str,
        thread_id: str,
        checkpoint_ns: str,
        checkpoint_id: str,
        parent_checkpoint_id: str | None,
        node_name: str,
        step_index: int,
        checkpoint_type: str,
        checkpoint_b64: str,
        metadata_type: str,
        metadata_b64: str,
        state_json: dict[str, Any],
        pending_interrupt: dict[str, Any] | None = None,
        duration_ms: int = 0,
    ) -> None:
        now = _now_iso()
        with self._lock, self._connect() as conn:
            conn.execute(
                """
                INSERT INTO checkpoints (
                  workspace_id, thread_id, checkpoint_ns, checkpoint_id, parent_checkpoint_id,
                  node_name, step_index, checkpoint_type, checkpoint_b64, metadata_type,
                  metadata_b64, state_json, pending_interrupt, duration_ms, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT (workspace_id, thread_id, checkpoint_ns, checkpoint_id) DO UPDATE SET
                  node_name = excluded.node_name,
                  step_index = excluded.step_index,
                  checkpoint_type = excluded.checkpoint_type,
                  checkpoint_b64 = excluded.checkpoint_b64,
                  metadata_type = excluded.metadata_type,
                  metadata_b64 = excluded.metadata_b64,
                  state_json = excluded.state_json,
                  pending_interrupt = excluded.pending_interrupt,
                  duration_ms = excluded.duration_ms
                """,
                (
                    workspace_id,
                    thread_id,
                    checkpoint_ns or "",
                    checkpoint_id,
                    parent_checkpoint_id,
                    node_name,
                    step_index,
                    checkpoint_type,
                    checkpoint_b64,
                    metadata_type,
                    metadata_b64,
                    json.dumps(state_json, default=str),
                    json.dumps(pending_interrupt, default=str) if pending_interrupt is not None else None,
                    int(duration_ms),
                    now,
                ),
            )
            if not (checkpoint_ns or ""):
                conn.execute(
                    """
                    UPDATE threads
                    SET current_checkpoint_id = ?, updated_at = ?
                    WHERE workspace_id = ? AND thread_id = ?
                    """,
                    (checkpoint_id, now, workspace_id, thread_id),
                )

    def list_checkpoints(
        self,
        workspace_id: str,
        thread_id: str,
        checkpoint_ns: str = "",
        limit: int = 100,
    ) -> list[dict[str, Any]]:
        with self._lock, self._connect() as conn:
            rows = conn.execute(
                """
                SELECT checkpoint_id, parent_checkpoint_id, checkpoint_ns, node_name,
                       step_index, checkpoint_type, checkpoint_b64, metadata_type,
                       metadata_b64, state_json, pending_interrupt, duration_ms, created_at
                FROM checkpoints
                WHERE workspace_id = ? AND thread_id = ? AND checkpoint_ns = ?
                ORDER BY step_index ASC, created_at ASC, checkpoint_id ASC
                LIMIT ?
                """,
                (workspace_id, thread_id, checkpoint_ns or "", max(1, min(limit, 200))),
            ).fetchall()
        out: list[dict[str, Any]] = []
        for r in rows:
            out.append(
                {
                    "checkpoint_id": r["checkpoint_id"],
                    "parent_checkpoint_id": r["parent_checkpoint_id"],
                    "checkpoint_ns": r["checkpoint_ns"],
                    "node_name": r["node_name"],
                    "step_index": r["step_index"],
                    "checkpoint_type": r["checkpoint_type"],
                    "checkpoint_b64": r["checkpoint_b64"],
                    "metadata_type": r["metadata_type"],
                    "metadata_b64": r["metadata_b64"],
                    "state_json": json.loads(r["state_json"] or "{}"),
                    "pending_interrupt": json.loads(r["pending_interrupt"])
                    if r["pending_interrupt"]
                    else None,
                    "duration_ms": r["duration_ms"],
                    "created_at": r["created_at"],
                }
            )
        return out

    def put_write(
        self,
        workspace_id: str,
        thread_id: str,
        checkpoint_ns: str,
        checkpoint_id: str,
        task_id: str,
        idx: int,
        channel: str,
        value_type: str,
        value_b64: str,
        task_path: str = "",
    ) -> None:
        with self._lock, self._connect() as conn:
            conn.execute(
                """
                INSERT INTO writes (
                  workspace_id, thread_id, checkpoint_ns, checkpoint_id, task_id,
                  idx, channel, value_type, value_b64, task_path, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT (workspace_id, thread_id, checkpoint_ns, checkpoint_id, task_id, idx) DO UPDATE SET
                  channel = excluded.channel,
                  value_type = excluded.value_type,
                  value_b64 = excluded.value_b64,
                  task_path = excluded.task_path
                """,
                (
                    workspace_id,
                    thread_id,
                    checkpoint_ns or "",
                    checkpoint_id,
                    task_id,
                    idx,
                    channel,
                    value_type,
                    value_b64,
                    task_path or "",
                    _now_iso(),
                ),
            )

    def list_writes(
        self,
        workspace_id: str,
        thread_id: str,
        checkpoint_ns: str,
        checkpoint_id: str,
    ) -> list[dict[str, Any]]:
        with self._lock, self._connect() as conn:
            rows = conn.execute(
                """
                SELECT task_id, idx, channel, value_type, value_b64, task_path
                FROM writes
                WHERE workspace_id = ? AND thread_id = ? AND checkpoint_ns = ? AND checkpoint_id = ?
                ORDER BY task_id ASC, idx ASC
                """,
                (workspace_id, thread_id, checkpoint_ns or "", checkpoint_id),
            ).fetchall()
        return [dict(r) for r in rows]

    def consume_rate_limit(
        self,
        bucket_key: str,
        window_seconds: int,
        max_requests: int,
    ) -> tuple[bool, int, int]:
        now = time.time()
        with self._lock, self._connect() as conn:
            row = conn.execute(
                "SELECT request_count, window_reset_ts FROM rate_limits WHERE bucket_key = ?",
                (bucket_key,),
            ).fetchone()
            if not row or float(row["window_reset_ts"]) <= now:
                reset_ts = now + max(1, window_seconds)
                conn.execute(
                    """
                    INSERT INTO rate_limits (bucket_key, request_count, window_reset_ts, updated_at)
                    VALUES (?, 1, ?, ?)
                    ON CONFLICT (bucket_key) DO UPDATE SET
                      request_count = 1, window_reset_ts = excluded.window_reset_ts, updated_at = excluded.updated_at
                    """,
                    (bucket_key, reset_ts, now),
                )
                return True, max(0, max_requests - 1), max(1, window_seconds)
            count = int(row["request_count"])
            reset_in = max(1, int(float(row["window_reset_ts"]) - now))
            if count >= max_requests:
                return False, 0, reset_in
            conn.execute(
                "UPDATE rate_limits SET request_count = ?, updated_at = ? WHERE bucket_key = ?",
                (count + 1, now, bucket_key),
            )
            return True, max(0, max_requests - (count + 1)), reset_in

    def claim_thread_for_resume(
        self,
        workspace_id: str,
        thread_id: str,
        expected_checkpoint_id: str | None = None,
    ) -> tuple[bool, str | None]:
        now = _now_iso()
        with self._lock:
            conn = self._connect()
            try:
                conn.execute("BEGIN IMMEDIATE;")
                cur = conn.execute(
                    """
                    UPDATE threads
                    SET status = 'running', updated_at = ?
                    WHERE workspace_id = ?
                      AND thread_id = ?
                      AND status = 'interrupted'
                      AND (? IS NULL OR current_checkpoint_id IS NULL OR current_checkpoint_id = ?)
                    """,
                    (now, workspace_id, thread_id, expected_checkpoint_id, expected_checkpoint_id),
                )
                if cur.rowcount == 1:
                    conn.commit()
                    return True, None
                row = conn.execute(
                    "SELECT status, current_checkpoint_id FROM threads WHERE workspace_id = ? AND thread_id = ? LIMIT 1",
                    (workspace_id, thread_id),
                ).fetchone()
                conn.rollback()
                if not row:
                    return False, "Thread not found."
                if row["status"] != "interrupted":
                    return False, f"Thread is in status '{row['status']}' and cannot be resumed."
                return False, f"Checkpoint mismatch: head is '{row['current_checkpoint_id']}'."
            except Exception:
                conn.rollback()
                raise
            finally:
                conn.close()

    def delete_checkpoint(
        self,
        workspace_id: str,
        thread_id: str,
        checkpoint_ns: str,
        checkpoint_id: str,
    ) -> bool:
        with self._lock, self._connect() as conn:
            cur = conn.execute(
                """
                DELETE FROM checkpoints
                WHERE workspace_id = ? AND thread_id = ? AND checkpoint_ns = ? AND checkpoint_id = ?
                """,
                (workspace_id, thread_id, checkpoint_ns or "", checkpoint_id),
            )
            return cur.rowcount > 0

    def get_idempotency(
        self,
        workspace_id: str,
        scope: str,
        idempotency_key: str,
    ) -> dict[str, Any] | None:
        with self._lock, self._connect() as conn:
            row = conn.execute(
                """
                SELECT request_hash, status_code, response_json, created_at
                FROM idempotency_records
                WHERE workspace_id = ? AND scope = ? AND idempotency_key = ?
                LIMIT 1
                """,
                (workspace_id, scope, idempotency_key),
            ).fetchone()
        if not row:
            return None
        return {
            "request_hash": row["request_hash"],
            "status_code": int(row["status_code"]),
            "response_json": json.loads(row["response_json"] or "{}"),
            "created_at": row["created_at"],
        }

    def save_idempotency(
        self,
        workspace_id: str,
        scope: str,
        idempotency_key: str,
        request_hash: str,
        status_code: int,
        response_json: dict[str, Any],
    ) -> None:
        with self._lock, self._connect() as conn:
            conn.execute(
                """
                INSERT OR IGNORE INTO idempotency_records (
                  workspace_id, scope, idempotency_key, request_hash, status_code, response_json, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    workspace_id,
                    scope,
                    idempotency_key,
                    request_hash,
                    int(status_code),
                    json.dumps(response_json, default=str),
                    _now_iso(),
                ),
            )

    def record_webhook_delivery(
        self,
        workspace_id: str,
        thread_id: str,
        event_type: str,
        target_url_redacted: str,
        payload_json: dict[str, Any],
        status: str,
        attempts: int = 1,
        http_status: int | None = None,
        last_error: str | None = None,
        delivery_id: str | None = None,
    ) -> dict[str, Any]:
        did = delivery_id or f"whd_{hashlib.sha256(f'{workspace_id}:{thread_id}:{event_type}:{time.time_ns()}'.encode()).hexdigest()[:16]}"
        now = _now_iso()
        with self._lock, self._connect() as conn:
            conn.execute(
                """
                INSERT INTO webhook_deliveries (
                  delivery_id, workspace_id, thread_id, event_type, target_url_redacted,
                  payload_json, status, attempts, http_status, last_error, created_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT (delivery_id) DO UPDATE SET
                  status = excluded.status,
                  attempts = excluded.attempts,
                  http_status = excluded.http_status,
                  last_error = excluded.last_error,
                  updated_at = excluded.updated_at
                WHERE webhook_deliveries.workspace_id = excluded.workspace_id
                """,
                (
                    did,
                    workspace_id,
                    thread_id,
                    event_type,
                    target_url_redacted,
                    json.dumps(payload_json, default=str),
                    status,
                    max(1, int(attempts)),
                    http_status,
                    last_error,
                    now,
                    now,
                ),
            )
        return self.get_webhook_delivery(workspace_id, did) or {
            "delivery_id": did,
            "thread_id": thread_id,
            "event_type": event_type,
            "target_url_redacted": target_url_redacted,
            "payload_json": payload_json,
            "status": status,
            "attempts": max(1, int(attempts)),
            "http_status": http_status,
            "last_error": last_error,
            "created_at": now,
            "updated_at": now,
        }

    def list_webhook_deliveries(
        self,
        workspace_id: str,
        thread_id: str,
    ) -> list[dict[str, Any]]:
        with self._lock, self._connect() as conn:
            rows = conn.execute(
                """
                SELECT delivery_id, thread_id, event_type, target_url_redacted, payload_json,
                       status, attempts, http_status, last_error, created_at, updated_at
                FROM webhook_deliveries
                WHERE workspace_id = ? AND thread_id = ?
                ORDER BY created_at DESC
                """,
                (workspace_id, thread_id),
            ).fetchall()
        return [
            {
                "delivery_id": r["delivery_id"],
                "thread_id": r["thread_id"],
                "event_type": r["event_type"],
                "target_url_redacted": r["target_url_redacted"],
                "payload_json": json.loads(r["payload_json"] or "{}"),
                "status": r["status"],
                "attempts": int(r["attempts"]),
                "http_status": r["http_status"],
                "last_error": r["last_error"],
                "created_at": r["created_at"],
                "updated_at": r["updated_at"],
            }
            for r in rows
        ]

    def get_webhook_delivery(
        self,
        workspace_id: str,
        delivery_id: str,
    ) -> dict[str, Any] | None:
        with self._lock, self._connect() as conn:
            r = conn.execute(
                """
                SELECT delivery_id, thread_id, event_type, target_url_redacted, payload_json,
                       status, attempts, http_status, last_error, created_at, updated_at
                FROM webhook_deliveries
                WHERE workspace_id = ? AND delivery_id = ?
                LIMIT 1
                """,
                (workspace_id, delivery_id),
            ).fetchone()
        if not r:
            return None
        return {
            "delivery_id": r["delivery_id"],
            "thread_id": r["thread_id"],
            "event_type": r["event_type"],
            "target_url_redacted": r["target_url_redacted"],
            "payload_json": json.loads(r["payload_json"] or "{}"),
            "status": r["status"],
            "attempts": int(r["attempts"]),
            "http_status": r["http_status"],
            "last_error": r["last_error"],
            "created_at": r["created_at"],
            "updated_at": r["updated_at"],
        }

    def put_state_blob(
        self,
        workspace_id: str,
        blob_hash: str,
        payload_json: Any,
    ) -> int:
        encoded = json.dumps(payload_json, sort_keys=True, separators=(",", ":"), default=str)
        byte_size = len(encoded.encode("utf-8"))
        with self._lock, self._connect() as conn:
            conn.execute(
                """
                INSERT OR IGNORE INTO state_blobs (workspace_id, blob_hash, payload_json, byte_size, created_at)
                VALUES (?, ?, ?, ?, ?)
                """,
                (workspace_id, blob_hash, encoded, byte_size, _now_iso()),
            )
        return byte_size

    def get_state_blob(
        self,
        workspace_id: str,
        blob_hash: str,
    ) -> Any | None:
        with self._lock, self._connect() as conn:
            r = conn.execute(
                """
                SELECT payload_json FROM state_blobs
                WHERE workspace_id = ? AND blob_hash = ?
                LIMIT 1
                """,
                (workspace_id, blob_hash),
            ).fetchone()
        if not r:
            return None
        return json.loads(r["payload_json"])


class SupabaseStore:
    """Supabase PostgREST RPC persistence backed by pgvector HNSW + tsvector GIN + RLS."""

    backend_name = "supabase_postgres"

    def __init__(self, supabase_url: str, supabase_anon_key: str) -> None:
        self.base_url = supabase_url.rstrip("/")
        self.anon_key = supabase_anon_key
        self._seeded_workspaces: set[str] = set()
        self._headers = {
            "apikey": self.anon_key,
            "Authorization": f"Bearer {self.anon_key}",
            "Content-Type": "application/json",
        }
        self._client = httpx.Client(timeout=15.0, headers=self._headers)

    def _rpc(self, name: str, payload: dict[str, Any]) -> Any:
        url = f"{self.base_url}/rest/v1/rpc/{name}"
        resp = self._client.post(url, json=payload)
        resp.raise_for_status()
        if not resp.text or resp.text == "null":
            return None
        return resp.json()

    def ensure_workspace(self, workspace_id: str) -> None:
        if workspace_id in self._seeded_workspaces:
            return
        self._rpc("graphops_ensure_workspace", {"p_workspace_id": workspace_id})
        existing_policies = self.list_policies(workspace_id)
        if not existing_policies:
            for p in SEED_POLICIES:
                self.upsert_policy(
                    workspace_id=workspace_id,
                    policy_code=p["policy_code"],
                    title=p["title"],
                    content=p["content"],
                    category=p["category"],
                    policy_window_days=p["policy_window_days"],
                    auto_limit_cents=p["auto_limit_cents"],
                    is_seeded=True,
                )
        existing_orders = self.list_orders(workspace_id)
        if not existing_orders:
            for o in SEED_ORDERS:
                self._rpc(
                    "graphops_upsert_order",
                    {
                        "p_workspace_id": workspace_id,
                        "p_order_id": o.order_id,
                        "p_customer_name": o.customer_name,
                        "p_customer_tier": o.customer_tier,
                        "p_total_cents": o.total_cents,
                        "p_delivered_days_ago": o.delivered_days_ago,
                        "p_status": o.status,
                        "p_prior_refunds_90d": o.prior_refunds_90d,
                        "p_sku_summary": o.sku_summary,
                        "p_region": o.region,
                        "p_is_seeded": True,
                    },
                )
        self._seeded_workspaces.add(workspace_id)

    def list_policies(self, workspace_id: str) -> list[PolicyRecord]:
        rows = self._rpc("graphops_list_policies", {"p_workspace_id": workspace_id}) or []
        return [
            PolicyRecord(
                id=r["id"],
                policy_code=r["policy_code"],
                title=r["title"],
                content=r["content"],
                category=r["category"],
                policy_window_days=r["policy_window_days"],
                auto_limit_cents=r["auto_limit_cents"],
                is_seeded=bool(r["is_seeded"]),
                created_at=r.get("created_at"),
            )
            for r in rows
        ]

    def upsert_policy(
        self,
        workspace_id: str,
        policy_code: str,
        title: str,
        content: str,
        category: str,
        policy_window_days: int,
        auto_limit_cents: int,
        is_seeded: bool = False,
    ) -> PolicyRecord:
        pid = _policy_id(workspace_id, policy_code)
        vec = embed_text(f"{policy_code} {title} {category} {content}")
        self._rpc(
            "graphops_upsert_policy",
            {
                "p_workspace_id": workspace_id,
                "p_id": pid,
                "p_policy_code": policy_code,
                "p_title": title,
                "p_content": content,
                "p_category": category,
                "p_policy_window_days": policy_window_days,
                "p_auto_limit_cents": auto_limit_cents,
                "p_embedding": vector_to_pgvector(vec),
                "p_is_seeded": is_seeded,
            },
        )
        return PolicyRecord(
            id=pid,
            policy_code=policy_code,
            title=title,
            content=content,
            category=category,
            policy_window_days=policy_window_days,
            auto_limit_cents=auto_limit_cents,
            is_seeded=is_seeded,
            created_at=_now_iso(),
        )

    def delete_policy(self, workspace_id: str, policy_code: str) -> bool:
        res = self._rpc(
            "graphops_delete_policy",
            {"p_workspace_id": workspace_id, "p_policy_code": policy_code},
        )
        return bool(res)

    def hybrid_search_policies(
        self,
        workspace_id: str,
        query_text: str,
        limit: int = 5,
        rrf_k: int = RRF_K,
    ) -> list[PolicyCitation]:
        vec = embed_text(query_text)
        rows = (
            self._rpc(
                "graphops_hybrid_policy_search",
                {
                    "p_workspace_id": workspace_id,
                    "p_query_text": query_text,
                    "p_query_embedding": vector_to_pgvector(vec),
                    "p_limit": max(1, min(limit, 20)),
                    "p_rrf_k": rrf_k,
                },
            )
            or []
        )
        return [
            PolicyCitation(
                id=r["id"],
                policy_code=r["policy_code"],
                title=r["title"],
                content=r["content"],
                category=r["category"],
                policy_window_days=r["policy_window_days"],
                auto_limit_cents=r["auto_limit_cents"],
                cosine_score=float(r["cosine_score"]),
                fts_rank=float(r["fts_rank"]),
                vector_pos=r.get("vector_pos"),
                fts_pos=r.get("fts_pos"),
                rrf_score=float(r["rrf_score"]),
            )
            for r in rows
        ]

    def list_orders(self, workspace_id: str) -> list[OrderRecord]:
        rows = self._rpc("graphops_list_orders", {"p_workspace_id": workspace_id}) or []
        return [
            OrderRecord(
                order_id=r["order_id"],
                customer_name=r["customer_name"],
                customer_tier=r["customer_tier"],
                total_cents=r["total_cents"],
                delivered_days_ago=r["delivered_days_ago"],
                status=r["status"],
                prior_refunds_90d=r["prior_refunds_90d"],
                sku_summary=r["sku_summary"],
                region=r["region"],
                is_seeded=bool(r["is_seeded"]),
            )
            for r in rows
        ]

    def get_order(self, workspace_id: str, order_id: str) -> OrderRecord | None:
        target = order_id.upper()
        for o in self.list_orders(workspace_id):
            if o.order_id.upper() == target:
                return o
        return None

    def upsert_order(self, workspace_id: str, order: OrderRecord) -> OrderRecord:
        normalized = order.model_copy(update={"order_id": order.order_id.upper()})
        self._rpc(
            "graphops_upsert_order",
            {
                "p_workspace_id": workspace_id,
                "p_order_id": normalized.order_id,
                "p_customer_name": normalized.customer_name,
                "p_customer_tier": normalized.customer_tier,
                "p_total_cents": normalized.total_cents,
                "p_delivered_days_ago": normalized.delivered_days_ago,
                "p_status": normalized.status,
                "p_prior_refunds_90d": normalized.prior_refunds_90d,
                "p_sku_summary": normalized.sku_summary,
                "p_region": normalized.region,
                "p_is_seeded": normalized.is_seeded,
            },
        )
        return normalized

    def upsert_thread(self, workspace_id: str, thread: ThreadSummary) -> None:
        self._rpc(
            "graphops_upsert_thread",
            {
                "p_workspace_id": workspace_id,
                "p_thread_id": thread.thread_id,
                "p_title": thread.title,
                "p_scenario_key": thread.scenario_key,
                "p_status": thread.status,
                "p_outcome": thread.outcome,
                "p_current_node": thread.current_node,
                "p_step_count": thread.step_count,
                "p_parent_thread_id": thread.parent_thread_id,
                "p_parent_checkpoint_id": thread.parent_checkpoint_id,
                "p_fork_from_node": thread.fork_from_node,
                "p_initial_message": thread.initial_message,
                "p_order_id": thread.order_id,
                "p_execution_mode": thread.execution_mode,
                "p_final_response": thread.final_response,
            },
        )

    def list_threads(self, workspace_id: str, limit: int = 50) -> list[ThreadSummary]:
        rows = (
            self._rpc(
                "graphops_list_threads",
                {"p_workspace_id": workspace_id, "p_limit": max(1, min(limit, 200))},
            )
            or []
        )
        return [ThreadSummary(**r) for r in rows]

    def get_thread(self, workspace_id: str, thread_id: str) -> ThreadSummary | None:
        rows = (
            self._rpc(
                "graphops_get_thread",
                {"p_workspace_id": workspace_id, "p_thread_id": thread_id},
            )
            or []
        )
        return ThreadSummary(**rows[0]) if rows else None

    def delete_thread(self, workspace_id: str, thread_id: str) -> bool:
        return bool(
            self._rpc(
                "graphops_delete_thread",
                {"p_workspace_id": workspace_id, "p_thread_id": thread_id},
            )
        )

    def put_checkpoint(
        self,
        workspace_id: str,
        thread_id: str,
        checkpoint_ns: str,
        checkpoint_id: str,
        parent_checkpoint_id: str | None,
        node_name: str,
        step_index: int,
        checkpoint_type: str,
        checkpoint_b64: str,
        metadata_type: str,
        metadata_b64: str,
        state_json: dict[str, Any],
        pending_interrupt: dict[str, Any] | None = None,
        duration_ms: int = 0,
    ) -> None:
        self._rpc(
            "graphops_put_checkpoint",
            {
                "p_workspace_id": workspace_id,
                "p_thread_id": thread_id,
                "p_checkpoint_ns": checkpoint_ns or "",
                "p_checkpoint_id": checkpoint_id,
                "p_parent_checkpoint_id": parent_checkpoint_id,
                "p_node_name": node_name,
                "p_step_index": step_index,
                "p_checkpoint_type": checkpoint_type,
                "p_checkpoint_b64": checkpoint_b64,
                "p_metadata_type": metadata_type,
                "p_metadata_b64": metadata_b64,
                "p_state_json": state_json,
                "p_pending_interrupt": pending_interrupt,
                "p_duration_ms": int(duration_ms),
            },
        )

    def list_checkpoints(
        self,
        workspace_id: str,
        thread_id: str,
        checkpoint_ns: str = "",
        limit: int = 100,
    ) -> list[dict[str, Any]]:
        return (
            self._rpc(
                "graphops_list_checkpoints",
                {
                    "p_workspace_id": workspace_id,
                    "p_thread_id": thread_id,
                    "p_checkpoint_ns": checkpoint_ns or "",
                    "p_limit": max(1, min(limit, 200)),
                },
            )
            or []
        )

    def put_write(
        self,
        workspace_id: str,
        thread_id: str,
        checkpoint_ns: str,
        checkpoint_id: str,
        task_id: str,
        idx: int,
        channel: str,
        value_type: str,
        value_b64: str,
        task_path: str = "",
    ) -> None:
        self._rpc(
            "graphops_put_write",
            {
                "p_workspace_id": workspace_id,
                "p_thread_id": thread_id,
                "p_checkpoint_ns": checkpoint_ns or "",
                "p_checkpoint_id": checkpoint_id,
                "p_task_id": task_id,
                "p_idx": idx,
                "p_channel": channel,
                "p_value_type": value_type,
                "p_value_b64": value_b64,
                "p_task_path": task_path or "",
            },
        )

    def list_writes(
        self,
        workspace_id: str,
        thread_id: str,
        checkpoint_ns: str,
        checkpoint_id: str,
    ) -> list[dict[str, Any]]:
        return (
            self._rpc(
                "graphops_list_writes",
                {
                    "p_workspace_id": workspace_id,
                    "p_thread_id": thread_id,
                    "p_checkpoint_ns": checkpoint_ns or "",
                    "p_checkpoint_id": checkpoint_id,
                },
            )
            or []
        )

    def consume_rate_limit(
        self,
        bucket_key: str,
        window_seconds: int,
        max_requests: int,
    ) -> tuple[bool, int, int]:
        rows = (
            self._rpc(
                "graphops_consume_rate_limit",
                {
                    "p_bucket_key": bucket_key,
                    "p_window_seconds": max(1, window_seconds),
                    "p_max_requests": max(1, max_requests),
                },
            )
            or []
        )
        if not rows:
            return True, max(0, max_requests - 1), window_seconds
        r = rows[0]
        return bool(r["allowed"]), int(r["remaining"]), int(r["reset_in_seconds"])

    def claim_thread_for_resume(
        self,
        workspace_id: str,
        thread_id: str,
        expected_checkpoint_id: str | None = None,
    ) -> tuple[bool, str | None]:
        rows = (
            self._rpc(
                "graphops_claim_thread_for_resume",
                {
                    "p_workspace_id": workspace_id,
                    "p_thread_id": thread_id,
                    "p_expected_checkpoint_id": expected_checkpoint_id,
                },
            )
            or []
        )
        if not rows:
            return False, "Failed to claim thread for resume."
        return bool(rows[0]["claimed"]), rows[0].get("conflict_reason")

    def delete_checkpoint(
        self,
        workspace_id: str,
        thread_id: str,
        checkpoint_ns: str,
        checkpoint_id: str,
    ) -> bool:
        return bool(
            self._rpc(
                "graphops_delete_checkpoint",
                {
                    "p_workspace_id": workspace_id,
                    "p_thread_id": thread_id,
                    "p_checkpoint_ns": checkpoint_ns or "",
                    "p_checkpoint_id": checkpoint_id,
                },
            )
        )

    def get_idempotency(
        self,
        workspace_id: str,
        scope: str,
        idempotency_key: str,
    ) -> dict[str, Any] | None:
        rows = (
            self._rpc(
                "graphops_get_idempotency",
                {
                    "p_workspace_id": workspace_id,
                    "p_scope": scope,
                    "p_idempotency_key": idempotency_key,
                },
            )
            or []
        )
        return dict(rows[0]) if rows else None

    def save_idempotency(
        self,
        workspace_id: str,
        scope: str,
        idempotency_key: str,
        request_hash: str,
        status_code: int,
        response_json: dict[str, Any],
    ) -> None:
        self._rpc(
            "graphops_save_idempotency",
            {
                "p_workspace_id": workspace_id,
                "p_scope": scope,
                "p_idempotency_key": idempotency_key,
                "p_request_hash": request_hash,
                "p_status_code": int(status_code),
                "p_response_json": response_json,
            },
        )

    def record_webhook_delivery(
        self,
        workspace_id: str,
        thread_id: str,
        event_type: str,
        target_url_redacted: str,
        payload_json: dict[str, Any],
        status: str,
        attempts: int = 1,
        http_status: int | None = None,
        last_error: str | None = None,
        delivery_id: str | None = None,
    ) -> dict[str, Any]:
        did = delivery_id or f"whd_{hashlib.sha256(f'{workspace_id}:{thread_id}:{event_type}:{time.time_ns()}'.encode()).hexdigest()[:16]}"
        self._rpc(
            "graphops_record_webhook_delivery",
            {
                "p_delivery_id": did,
                "p_workspace_id": workspace_id,
                "p_thread_id": thread_id,
                "p_event_type": event_type,
                "p_target_url_redacted": target_url_redacted,
                "p_payload_json": payload_json,
                "p_status": status,
                "p_attempts": max(1, int(attempts)),
                "p_http_status": http_status,
                "p_last_error": last_error,
            },
        )
        return self.get_webhook_delivery(workspace_id, did) or {
            "delivery_id": did,
            "thread_id": thread_id,
            "event_type": event_type,
            "target_url_redacted": target_url_redacted,
            "payload_json": payload_json,
            "status": status,
            "attempts": max(1, int(attempts)),
            "http_status": http_status,
            "last_error": last_error,
        }

    def list_webhook_deliveries(
        self,
        workspace_id: str,
        thread_id: str,
    ) -> list[dict[str, Any]]:
        return (
            self._rpc(
                "graphops_list_webhook_deliveries",
                {"p_workspace_id": workspace_id, "p_thread_id": thread_id},
            )
            or []
        )

    def get_webhook_delivery(
        self,
        workspace_id: str,
        delivery_id: str,
    ) -> dict[str, Any] | None:
        rows = (
            self._rpc(
                "graphops_get_webhook_delivery",
                {"p_workspace_id": workspace_id, "p_delivery_id": delivery_id},
            )
            or []
        )
        return dict(rows[0]) if rows else None

    def put_state_blob(
        self,
        workspace_id: str,
        blob_hash: str,
        payload_json: Any,
    ) -> int:
        encoded = json.dumps(payload_json, sort_keys=True, separators=(",", ":"), default=str)
        byte_size = len(encoded.encode("utf-8"))
        self._rpc(
            "graphops_put_state_blob",
            {
                "p_workspace_id": workspace_id,
                "p_blob_hash": blob_hash,
                "p_payload_json": payload_json,
                "p_byte_size": byte_size,
            },
        )
        return byte_size

    def get_state_blob(
        self,
        workspace_id: str,
        blob_hash: str,
    ) -> Any | None:
        rows = (
            self._rpc(
                "graphops_get_state_blob",
                {"p_workspace_id": workspace_id, "p_blob_hash": blob_hash},
            )
            or []
        )
        return rows[0]["payload_json"] if rows else None


def build_store(settings: Settings) -> GraphOpsStore:
    if settings.use_supabase:
        return SupabaseStore(settings.supabase_url, settings.supabase_anon_key)
    return SqliteWalStore(settings.sqlite_path)
