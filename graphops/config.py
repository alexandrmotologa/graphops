"""Runtime configuration, thresholds, and validation constants for graphops."""

from __future__ import annotations

import json
import os
import re
from dataclasses import dataclass, field
from pathlib import Path

from dotenv import load_dotenv

load_dotenv()

EMBEDDING_DIM = 384
EMBEDDING_MODEL_ID = "graphops-det-384-v1"

DEFAULT_DEMO_WORKSPACE = "demo-ops"
WORKSPACE_ID_RE = re.compile(r"^[a-zA-Z0-9_-]{4,64}$")
THREAD_ID_RE = re.compile(r"^[a-zA-Z0-9_-]{4,80}$")
POLICY_CODE_RE = re.compile(r"^[A-Z0-9_-]{3,40}$")
ORDER_ID_RE = re.compile(r"\bORD-\d{3,8}\b", re.IGNORECASE)

# Financial and execution safety limits (integer cents only)
AUTO_APPROVAL_LIMIT_CENTS = 5_000
DUAL_CONTROL_THRESHOLD_CENTS = 100_000
MAX_PAYOUT_CEILING_CENTS = 500_000
MAX_GRAPH_STEPS = 18
RRF_K = 60

# Input bounds
MAX_USER_MESSAGE_CHARS = 1_200
MAX_REVIEWER_NOTE_CHARS = 500
MAX_REVIEWER_NAME_CHARS = 80
MAX_POLICY_CONTENT_CHARS = 20_000
MAX_POLICY_TITLE_CHARS = 160
MAX_TITLE_CHARS = 120
MAX_OVERRIDE_NOTE_CHARS = 400

# Whitelist of state fields allowed during time-travel forking
FORK_PATCH_ALLOWED_FIELDS = frozenset(
    {
        "user_message",
        "order_id",
        "requested_amount_cents",
        "customer_tier_override",
        "policy_override_note",
    }
)

# Rate-limiting windows for optional LLM synthesis
RATE_LIMIT_BURST_MAX = 10
RATE_LIMIT_BURST_WINDOW_SEC = 120
RATE_LIMIT_DAILY_IP_MAX = 40
RATE_LIMIT_DAILY_GLOBAL_MAX = 200
RATE_LIMIT_DAILY_WINDOW_SEC = 86_400


@dataclass(frozen=True)
class Settings:
    env: str
    storage_mode: str
    sqlite_path: Path
    supabase_url: str
    supabase_anon_key: str
    database_url: str
    gemini_api_key: str
    gemini_model: str
    openai_api_key: str
    openai_model: str
    webhook_url: str
    webhook_hmac_secret: str
    ip_salt: str
    allowed_origins: tuple[str, ...]
    resume_hmac_secret: str = ""
    require_resume_auth: bool = False
    resume_timestamp_skew_sec: int = 300
    resume_keyring: dict[str, dict[str, str]] = field(default_factory=dict)
    enable_demo_scoped_tokens: bool = False
    auth_mode: str = "demo"
    jwt_secret: str = ""
    jwt_issuer: str = ""
    jwt_audience: str = ""

    @property
    def use_supabase(self) -> bool:
        return (
            self.storage_mode == "supabase"
            and bool(self.supabase_url)
            and bool(self.supabase_anon_key)
        )

    @property
    def has_llm_key(self) -> bool:
        return bool(self.gemini_api_key or self.openai_api_key)


def _parse_resume_keyring(raw: str) -> dict[str, dict[str, str]]:
    text = (raw or "").strip()
    if not text:
        return {}
    try:
        parsed = json.loads(text)
    except json.JSONDecodeError:
        return {}
    if not isinstance(parsed, dict):
        return {}
    keyring: dict[str, dict[str, str]] = {}
    for key_id, entry in parsed.items():
        if not isinstance(key_id, str) or not key_id.strip():
            continue
        if isinstance(entry, str) and entry.strip():
            keyring[key_id.strip()] = {"secret": entry.strip(), "source_system": ""}
        elif isinstance(entry, dict) and str(entry.get("secret") or "").strip():
            keyring[key_id.strip()] = {
                "secret": str(entry["secret"]).strip(),
                "source_system": str(entry.get("source_system") or "").strip(),
            }
    return keyring


def load_settings() -> Settings:
    supabase_url = os.getenv("SUPABASE_URL", "").strip().rstrip("/")
    supabase_anon_key = os.getenv("SUPABASE_ANON_KEY", "").strip()
    requested_mode = os.getenv("GRAPHOPS_STORAGE_MODE", "").strip().lower()
    if not requested_mode:
        requested_mode = "supabase" if (supabase_url and supabase_anon_key) else "sqlite"

    raw_origins = os.getenv(
        "GRAPHOPS_ALLOWED_ORIGINS",
        "http://localhost:3000,http://127.0.0.1:3000",
    )
    origins = tuple(o.strip() for o in raw_origins.split(",") if o.strip())

    sqlite_env = os.getenv("GRAPHOPS_SQLITE_PATH", ".graphops/graphops.db").strip()
    if os.getenv("VERCEL") == "1" and sqlite_env.startswith(".graphops"):
        sqlite_path = Path("/tmp/graphops.db")
    else:
        sqlite_path = Path(sqlite_env)

    return Settings(
        env=os.getenv("GRAPHOPS_ENV", "development").strip().lower(),
        storage_mode=requested_mode,
        sqlite_path=sqlite_path,
        supabase_url=supabase_url,
        supabase_anon_key=supabase_anon_key,
        database_url=os.getenv("DATABASE_URL", "").strip(),
        gemini_api_key=os.getenv("GEMINI_API_KEY", "").strip(),
        gemini_model=os.getenv("GEMINI_MODEL", "gemini-2.5-flash").strip() or "gemini-2.5-flash",
        openai_api_key=os.getenv("OPENAI_API_KEY", "").strip(),
        openai_model=os.getenv("OPENAI_MODEL", "gpt-4o-mini").strip() or "gpt-4o-mini",
        webhook_url=os.getenv("GRAPHOPS_WEBHOOK_URL", "").strip(),
        webhook_hmac_secret=os.getenv("GRAPHOPS_WEBHOOK_HMAC_SECRET", "").strip(),
        ip_salt=os.getenv("GRAPHOPS_IP_SALT", "graphops-local-dev-salt").strip(),
        allowed_origins=origins or ("http://localhost:3000",),
        resume_hmac_secret=os.getenv("GRAPHOPS_RESUME_HMAC_SECRET", "").strip(),
        require_resume_auth=os.getenv("GRAPHOPS_REQUIRE_RESUME_AUTH", "false").strip().lower()
        in {"1", "true", "yes", "on"},
        resume_timestamp_skew_sec=max(
            30,
            int(os.getenv("GRAPHOPS_RESUME_TIMESTAMP_SKEW_SEC", "300").strip() or "300"),
        ),
        resume_keyring=_parse_resume_keyring(os.getenv("GRAPHOPS_RESUME_KEYRING_JSON", "")),
        enable_demo_scoped_tokens=os.getenv("GRAPHOPS_ENABLE_DEMO_SCOPED_TOKENS", "false")
        .strip()
        .lower()
        in {"1", "true", "yes", "on"},
        auth_mode=(
            "oidc_hs256"
            if os.getenv("GRAPHOPS_AUTH_MODE", "demo").strip().lower() == "oidc_hs256"
            else "demo"
        ),
        jwt_secret=os.getenv("GRAPHOPS_JWT_SECRET", "").strip(),
        jwt_issuer=os.getenv("GRAPHOPS_JWT_ISSUER", "").strip(),
        jwt_audience=os.getenv("GRAPHOPS_JWT_AUDIENCE", "").strip(),
    )


def validate_workspace_id(raw: str | None) -> str:
    candidate = (raw or "").strip() or DEFAULT_DEMO_WORKSPACE
    if not WORKSPACE_ID_RE.match(candidate):
        raise ValueError("Workspace ID must be 4-64 alphanumeric, underscore, or hyphen characters.")
    return candidate


def format_cents(cents: int) -> str:
    sign = "-" if cents < 0 else ""
    abs_cents = abs(int(cents))
    return f"{sign}${abs_cents // 100}.{abs_cents % 100:02d}"
