from __future__ import annotations

import ipaddress
import os
from dataclasses import dataclass, field
from typing import Any

from middleware.idempotency import (
    IDEMPOTENCY_ENABLED,
    IDEMPOTENCY_FAIL_MODE,
    IDEMPOTENCY_LOCK_TTL_SEC,
    IDEMPOTENCY_MAX_KEY_LEN,
    IDEMPOTENCY_TTL_SEC,
)
from middleware.rate_limiter import (
    AUTH_RATE_LIMIT_CAPACITY,
    AUTH_RATE_LIMIT_WINDOW_SEC,
    IP_RATE_LIMIT_CAPACITY,
    RATE_LIMIT_FAIL_MODE_AUTH,
    RATE_LIMIT_FAIL_MODE_GENERAL,
    RATE_LIMIT_TTL_MARGIN_MS,
    RATE_LIMIT_WINDOW_SEC,
    REVOCATION_FAIL_MODE,
    TIER_LIMITS,
    TRUSTED_PROXY_HOPS,
    TRUSTED_PROXY_NETWORKS,
    RedisCircuitBreaker,
)
from proxy.forwarder import MAX_RESPONSE_BODY_BYTES
from proxy.resilience import UpstreamRegistry

from shared.internal_auth import INTERNAL_AUTH_SECRET
from shared.security_config import get_jwt_secret


def _default_tier_limits() -> dict[str, dict[str, int]]:
    return {k: dict(v) for k, v in TIER_LIMITS.items()}


def _default_cors_origins() -> list[str]:
    raw = os.getenv("CORS_ALLOWED_ORIGINS", "")
    return [o.strip() for o in raw.split(",") if o.strip()]


def _default_cors_methods() -> list[str]:
    raw = os.getenv("CORS_ALLOWED_METHODS", "GET,POST,PUT,PATCH,DELETE,OPTIONS")
    return [m.strip().upper() for m in raw.split(",") if m.strip()]


def _default_cors_headers() -> list[str]:
    raw = os.getenv("CORS_ALLOWED_HEADERS", "Authorization,Content-Type,X-Request-ID")
    return [h.strip() for h in raw.split(",") if h.strip()]


@dataclass
class GatewaySettings:
    """Explicit runtime configuration for constructing isolated gateway FastAPI instances."""

    jwt_secret: str = field(default_factory=get_jwt_secret)
    internal_auth_secret: str = INTERNAL_AUTH_SECRET
    docs_enabled: bool = field(
        default_factory=lambda: os.getenv("DOCS_ENABLED", "false").strip().lower() == "true"
    )
    hsts_enabled: bool = field(
        default_factory=lambda: os.getenv("HSTS_ENABLED", "false").strip().lower() == "true"
    )
    hsts_max_age: int = field(default_factory=lambda: int(os.getenv("HSTS_MAX_AGE", "31536000")))

    httpx_max_connections: int = field(
        default_factory=lambda: int(os.getenv("HTTPX_MAX_CONNECTIONS", "200"))
    )
    httpx_max_keepalive_connections: int = field(
        default_factory=lambda: int(os.getenv("HTTPX_MAX_KEEPALIVE_CONNECTIONS", "50"))
    )
    httpx_keepalive_expiry_sec: float = field(
        default_factory=lambda: float(os.getenv("HTTPX_KEEPALIVE_EXPIRY_SEC", "30.0"))
    )

    cors_allowed_origins: list[str] = field(default_factory=_default_cors_origins)
    cors_allow_credentials: bool = field(
        default_factory=lambda: (
            os.getenv("CORS_ALLOW_CREDENTIALS", "false").strip().lower() == "true"
        )
    )
    cors_allowed_methods: list[str] = field(default_factory=_default_cors_methods)
    cors_allowed_headers: list[str] = field(default_factory=_default_cors_headers)
    cors_max_age: int = field(default_factory=lambda: int(os.getenv("CORS_MAX_AGE", "600")))

    rate_limit_window_sec: int = RATE_LIMIT_WINDOW_SEC
    ip_rate_limit_capacity: int = IP_RATE_LIMIT_CAPACITY
    auth_rate_limit_capacity: int = AUTH_RATE_LIMIT_CAPACITY
    auth_rate_limit_window_sec: int = AUTH_RATE_LIMIT_WINDOW_SEC
    rate_limit_ttl_margin_ms: int = RATE_LIMIT_TTL_MARGIN_MS
    tier_limits: dict[str, dict[str, int]] = field(default_factory=_default_tier_limits)

    rate_limit_fail_mode_general: str = RATE_LIMIT_FAIL_MODE_GENERAL
    rate_limit_fail_mode_auth: str = RATE_LIMIT_FAIL_MODE_AUTH
    revocation_fail_mode: str = REVOCATION_FAIL_MODE

    trusted_proxy_networks: list[ipaddress.IPv4Network | ipaddress.IPv6Network] = field(
        default_factory=lambda: list(TRUSTED_PROXY_NETWORKS)
    )
    trusted_proxy_hops: int = TRUSTED_PROXY_HOPS
    max_response_body_bytes: int = MAX_RESPONSE_BODY_BYTES
    redis_key_prefix: str = ""
    idempotency_enabled: bool = IDEMPOTENCY_ENABLED
    idempotency_ttl_sec: int = IDEMPOTENCY_TTL_SEC
    idempotency_lock_ttl_sec: int = IDEMPOTENCY_LOCK_TTL_SEC
    idempotency_fail_mode: str = IDEMPOTENCY_FAIL_MODE
    idempotency_max_key_len: int = IDEMPOTENCY_MAX_KEY_LEN

    def __post_init__(self) -> None:
        if self.cors_allow_credentials and "*" in self.cors_allowed_origins:
            raise RuntimeError(
                "Invalid CORS configuration: CORS_ALLOW_CREDENTIALS=true cannot be combined with wildcard '*'"
            )

    @classmethod
    def from_env(cls) -> GatewaySettings:
        return cls()


@dataclass
class GatewayDeps:
    """Injected per-app runtime dependencies stored on ``app.state.gateway_deps``."""

    settings: GatewaySettings
    redis_client: Any
    rate_limit_script: Any
    circuit_breaker: RedisCircuitBreaker
    upstream_registry: UpstreamRegistry
    routes_config: dict[str, Any]
    upstream_configs: dict[str, Any]
    manage_redis_lifecycle: bool = True
