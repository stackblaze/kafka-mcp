#!/usr/bin/env python3
"""
Connection-from-request mode (stackblaze fork).

So ONE long-lived Deployment can serve every Kafka add-on, the target bootstrap
servers + access mode arrive per request as HTTP headers set by the kubero chat
broker (X-Kubero-DB-URI = a `kafka://host:9092` URL, X-Kubero-Access-Mode =
restricted|unrestricted) instead of a process-global bootstrap. Read via the
lowlevel request_ctx contextvar so tools need no Context plumbing. On a transport
with no HTTP request (stdio) this is off and KAFKA_BOOTSTRAP_SERVERS is used.
"""

import os
from typing import Optional, Tuple

from kafka_utils import KafkaManager

connection_from_request = os.getenv("KAFKA_CONNECTION_FROM_REQUEST", "") in (
    "1",
    "true",
    "t",
)

# The broker's generic connection-URI header carries `kafka://<bootstrap>`.
HDR_BOOTSTRAP = "x-kubero-db-uri"
HDR_ACCESS_MODE = "x-kubero-access-mode"

try:
    from mcp.server.lowlevel.server import request_ctx as _request_ctx
except Exception:  # pragma: no cover - defensive
    _request_ctx = None

# Per-(bootstrap, restricted) manager cache so repeated requests reuse clients.
_managers: dict[str, KafkaManager] = {}


def _request_headers():
    if _request_ctx is None:
        return None
    try:
        rc = _request_ctx.get()
    except LookupError:
        return None
    req = getattr(rc, "request", None)
    if req is None:
        return None
    return getattr(req, "headers", None)


def _parse_bootstrap(uri: str) -> str:
    """Accept `kafka://host:9092`, `host:9092`, or comma lists thereof."""
    uri = uri.strip()
    if uri.startswith("kafka://"):
        uri = uri[len("kafka://") :]
    return uri.rstrip("/")


def _request_target() -> Tuple[Optional[str], bool]:
    """(bootstrap, restricted) from the per-request headers. Missing/invalid
    access mode => restricted (fail safe)."""
    h = _request_headers()
    if not h:
        return None, True
    raw = h.get(HDR_BOOTSTRAP)
    mode = (h.get(HDR_ACCESS_MODE) or "restricted").lower()
    bootstrap = _parse_bootstrap(raw) if raw else None
    return bootstrap, mode != "unrestricted"


def _manager_for(bootstrap: str, restricted: bool) -> KafkaManager:
    key = f"{bootstrap}|{restricted}"
    m = _managers.get(key)
    if m is None:
        if len(_managers) >= 32:  # bound: evict an arbitrary entry
            old = next(iter(_managers))
            try:
                _managers.pop(old).close()
            except Exception:  # pragma: no cover - best effort
                pass
        m = KafkaManager.from_bootstrap(bootstrap, restricted)
        _managers[key] = m
    return m


def _from_request_enabled() -> bool:
    # Read live so a CLI flag that sets the env after import still takes effect.
    return connection_from_request or os.getenv(
        "KAFKA_CONNECTION_FROM_REQUEST", ""
    ) in ("1", "true", "t")


def get_manager() -> KafkaManager:
    """Resolve the KafkaManager for the current request (or the env fallback)."""
    if _from_request_enabled():
        bootstrap, restricted = _request_target()
        if not bootstrap:
            raise ValueError(
                f"connection-from-request mode: missing {HDR_BOOTSTRAP} header"
            )
        return _manager_for(bootstrap, restricted)
    # stdio / local fallback: a single bootstrap from env, full access.
    bootstrap = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    return _manager_for(bootstrap, False)
