"""Deterministic 384-dimensional text embeddings for hybrid pgvector + SQLite search."""

from __future__ import annotations

import hashlib
import math
import re

from graphops.config import EMBEDDING_DIM

_TOKEN_RE = re.compile(r"[a-z0-9][a-z0-9_-]*")

# Domain concept clusters improve semantic recall when exact phrasing differs
_CONCEPT_CLUSTERS: dict[str, tuple[str, ...]] = {
    "refund_core": ("refund", "reimburse", "money", "return", "payout", "repayment", "creditback"),
    "damage_claim": (
        "damaged",
        "broken",
        "cracked",
        "crushed",
        "defective",
        "faulty",
        "shattered",
        "parcel",
        "package",
        "arrived",
    ),
    "late_window": (
        "late",
        "delay",
        "delayed",
        "window",
        "days",
        "expired",
        "overdue",
        "outside",
        "after",
        "week",
    ),
    "sla_downtime": (
        "sla",
        "outage",
        "downtime",
        "incident",
        "uptime",
        "p1",
        "sev1",
        "availability",
        "latency",
    ),
    "billing_dispute": (
        "charge",
        "double",
        "duplicate",
        "billing",
        "invoice",
        "dispute",
        "chargeback",
        "overcharged",
    ),
    "vip_retention": (
        "vip",
        "enterprise",
        "retention",
        "loyalty",
        "tier",
        "account",
        "goodwill",
        "exception",
        "premium",
    ),
    "fraud_velocity": (
        "prior",
        "repeat",
        "multiple",
        "velocity",
        "abuse",
        "fraud",
        "review",
        "history",
        "90d",
    ),
    "approval_gate": (
        "approval",
        "manual",
        "human",
        "supervisor",
        "manager",
        "escalate",
        "escalation",
        "threshold",
        "limit",
    ),
}

_STOPWORDS = frozenset(
    {
        "the",
        "and",
        "for",
        "with",
        "that",
        "this",
        "from",
        "have",
        "will",
        "your",
        "been",
        "into",
        "about",
        "please",
        "would",
        "could",
        "should",
        "there",
        "their",
        "what",
        "when",
        "where",
        "which",
        "while",
        "also",
        "only",
        "just",
    }
)


def tokenize(text: str) -> list[str]:
    lowered = text.lower()
    raw = _TOKEN_RE.findall(lowered)
    return [tok for tok in raw if len(tok) > 1 and tok not in _STOPWORDS]


def _hash_feature(feature: str, weight: float, vec: list[float]) -> None:
    digest = hashlib.blake2b(feature.encode("utf-8"), digest_size=8).digest()
    idx = int.from_bytes(digest[:4], "little") % EMBEDDING_DIM
    sign = 1.0 if (digest[4] & 1) == 0 else -1.0
    vec[idx] += sign * weight


def embed_text(text: str) -> list[float]:
    """Compute a unit-normalized 384-dimensional deterministic embedding vector."""
    vec = [0.0] * EMBEDDING_DIM
    tokens = tokenize(text)
    if not tokens:
        vec[0] = 1.0
        return vec

    token_set = set(tokens)

    # Term unigrams with sublinear frequency damping
    counts: dict[str, int] = {}
    for tok in tokens:
        counts[tok] = counts.get(tok, 0) + 1

    for tok, count in counts.items():
        w = 1.0 + math.log(count)
        _hash_feature(f"tok:{tok}", w, vec)
        # Character 4-grams help match morphological variants (damage/damaged, refund/refunded)
        if len(tok) >= 4:
            for i in range(len(tok) - 3):
                _hash_feature(f"cg:{tok[i : i + 4]}", 0.35 * w, vec)

    # Adjacent bigrams
    for i in range(len(tokens) - 1):
        _hash_feature(f"bg:{tokens[i]}_{tokens[i + 1]}", 0.65, vec)

    # Semantic concept cluster projections
    for concept, terms in _CONCEPT_CLUSTERS.items():
        hits = sum(1 for term in terms if term in token_set)
        if hits > 0:
            _hash_feature(f"concept:{concept}", 2.2 * (1.0 + 0.35 * (hits - 1)), vec)
            # Spread each concept across two extra orthogonal buckets for stronger cosine separation
            _hash_feature(f"concept_b:{concept}", 1.4 * min(hits, 3), vec)

    norm = math.sqrt(sum(v * v for v in vec))
    if norm <= 1e-12:
        vec[0] = 1.0
        return vec
    return [round(v / norm, 6) for v in vec]


def vector_to_pgvector(vec: list[float]) -> str:
    return "[" + ",".join(f"{x:.6f}" for x in vec) + "]"


def cosine_similarity(a: list[float], b: list[float]) -> float:
    if len(a) != len(b) or not a:
        return 0.0
    dot = sum(x * y for x, y in zip(a, b, strict=False))
    na = math.sqrt(sum(x * x for x in a))
    nb = math.sqrt(sum(y * y for y in b))
    if na <= 1e-12 or nb <= 1e-12:
        return 0.0
    return max(0.0, min(1.0, dot / (na * nb)))
