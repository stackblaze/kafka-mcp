#!/usr/bin/env python3
"""
Connection-from-request mode (stackblaze fork).

So ONE long-lived Deployment can serve every Kafka add-on, the target bootstrap
servers + access mode arrive per request as HTTP headers set by the kubero chat
broker (X-Kubero-DB-URI = a `kafka://host:9092` URL, X-Kubero-Access-Mode =
restricted|unrestricted) instead of a process-global bootstrap. Read via the
lowlevel request_ctx contextvar so tools need no Context plumbing. On a transport
with no HTTP request (stdio) this is off and KAFKA_BOOTSTRAP_SERVERS is used.

A Kafka with a password adds three headers: username, password and the CA
certificate (base64 of the PEM). Then the connection is SCRAM-SHA-512 over TLS
with the certificate and host name checked. They are never part of the URI, so
they cannot end up in a tool result or an error that quotes the address.
"""

import base64
import hashlib
import os
from typing import Any, Dict, Optional, Tuple

from kafka_utils import KafkaManager, scram_over_tls

connection_from_request = os.getenv("KAFKA_CONNECTION_FROM_REQUEST", "") in (
    "1",
    "true",
    "t",
)

# The broker's generic connection-URI header carries `kafka://<bootstrap>`.
HDR_BOOTSTRAP = "x-kubero-db-uri"
HDR_ACCESS_MODE = "x-kubero-access-mode"
HDR_USERNAME = "x-kubero-kafka-username"
HDR_PASSWORD = "x-kubero-kafka-password"
HDR_CA = "x-kubero-kafka-ca"

try:
    from mcp.server.lowlevel.server import request_ctx as _request_ctx
except Exception:  # pragma: no cover - defensive
    _request_ctx = None

# Per-(bootstrap, restricted, credentials) manager cache so repeated requests
# reuse clients, and a changed password gets a new one.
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


def _request_security() -> Dict[str, Any]:
    """kafka-python settings for signing in; empty for a Kafka without password."""
    h = _request_headers()
    username = h.get(HDR_USERNAME) if h else None
    if not username:
        return {}
    password, ca = h.get(HDR_PASSWORD), h.get(HDR_CA)
    if not password or not ca:
        # Never fall back to an unverified or anonymous connection.
        raise ValueError("incomplete Kafka credentials in the request")
    return scram_over_tls(username, password, base64.b64decode(ca).decode("ascii"))


def _manager_for(
    bootstrap: str, restricted: bool, security: Optional[Dict[str, Any]] = None
) -> KafkaManager:
    security = security or {}
    fingerprint = hashlib.sha256(
        "\0".join(
            security.get(k, "")
            for k in ("sasl_plain_username", "sasl_plain_password")
        ).encode()
    ).hexdigest()
    key = f"{bootstrap}|{restricted}|{fingerprint}"
    m = _managers.get(key)
    if m is None:
        if len(_managers) >= 32:  # bound: evict an arbitrary entry
            old = next(iter(_managers))
            try:
                _managers.pop(old).close()
            except Exception:  # pragma: no cover - best effort
                pass
        m = KafkaManager.from_bootstrap(bootstrap, restricted, security)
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
        return _manager_for(bootstrap, restricted, _request_security())
    # stdio / local fallback: a single bootstrap from env, full access.
    bootstrap = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    return _manager_for(bootstrap, False)
