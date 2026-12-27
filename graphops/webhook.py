"""Anti-SSRF outbound escalation webhook with HMAC-SHA256 signing."""

from __future__ import annotations

import hashlib
import hmac
import ipaddress
import json
import re
import socket
from urllib.parse import urlparse, urlunparse

import httpx


def redact_webhook_url(url: str) -> str:
    """Strip credentials, query parameters, and fragments before persisting webhook target URLs."""
    raw = (url or "").strip()
    if not raw:
        return ""
    try:
        parsed = urlparse(raw)
        host = parsed.hostname or ""
        port = f":{parsed.port}" if parsed.port else ""
        return urlunparse((parsed.scheme, f"{host}{port}", parsed.path, "", "", ""))
    except Exception:
        return raw.split("?", 1)[0].split("#", 1)[0]


def parse_http_status(detail: str) -> int | None:
    match = re.search(r"\bHTTP\s+(\d{3})\b", str(detail or ""))
    return int(match.group(1)) if match else None


def _is_forbidden_ip(ip_text: str) -> bool:
    addr = ipaddress.ip_address(ip_text)
    return (
        addr.is_private
        or addr.is_loopback
        or addr.is_link_local
        or addr.is_multicast
        or addr.is_reserved
        or addr.is_unspecified
    )


def validate_webhook_url(url: str) -> tuple[bool, str | None]:
    parsed = urlparse(url.strip())
    if parsed.scheme != "https":
        return False, "Webhook URL must use HTTPS."
    if parsed.username or parsed.password:
        return False, "Webhook URL must not contain embedded credentials."
    host = parsed.hostname
    if not host:
        return False, "Webhook URL is missing a valid hostname."
    if host.lower() in {"localhost", "metadata.google.internal"}:
        return False, "Webhook target host is forbidden."
    try:
        infos = socket.getaddrinfo(host, parsed.port or 443, type=socket.SOCK_STREAM)
    except socket.gaierror:
        return False, "Webhook hostname could not be resolved."
    if not infos:
        return False, "Webhook hostname returned no IP addresses."
    for info in infos:
        ip_str = info[4][0]
        if _is_forbidden_ip(ip_str):
            return False, f"Webhook target resolves to a forbidden IP range ({ip_str})."
    return True, None


def sign_payload(body_bytes: bytes, secret: str) -> str:
    digest = hmac.new(secret.encode("utf-8"), body_bytes, hashlib.sha256).hexdigest()
    return f"sha256={digest}"


def send_escalation_webhook(
    url: str,
    secret: str,
    payload: dict,
    timeout: float = 4.0,
) -> tuple[bool, str]:
    if not url:
        return False, "No webhook configured."
    ok, err = validate_webhook_url(url)
    if not ok:
        return False, err or "Webhook URL failed validation."
    body = json.dumps(payload, separators=(",", ":"), sort_keys=True).encode("utf-8")
    headers = {"Content-Type": "application/json"}
    if secret:
        headers["X-GraphOps-Signature-256"] = sign_payload(body, secret)
    try:
        resp = httpx.post(
            url,
            content=body,
            headers=headers,
            timeout=timeout,
            follow_redirects=False,
        )
        return (200 <= resp.status_code < 300), f"HTTP {resp.status_code}"
    except Exception as exc:
        return False, f"Webhook delivery error: {exc.__class__.__name__}"
