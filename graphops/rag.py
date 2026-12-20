"""Hybrid policy RAG retrieval wrapper using RRF (k=60)."""

from __future__ import annotations

from graphops.config import RRF_K
from graphops.state import PolicyCitation
from graphops.store import GraphOpsStore


def retrieve_policy_clauses(
    store: GraphOpsStore,
    workspace_id: str,
    query: str,
    limit: int = 4,
) -> list[PolicyCitation]:
    cleaned = query.strip()
    if not cleaned:
        raise ValueError("Search query cannot be empty.")
    return store.hybrid_search_policies(
        workspace_id=workspace_id,
        query_text=cleaned,
        limit=max(1, min(limit, 20)),
        rrf_k=RRF_K,
    )
