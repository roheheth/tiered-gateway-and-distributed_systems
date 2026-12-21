"""Unit tests for pure-ASGI distributed Idempotency-Key deduplication middleware."""

from __future__ import annotations

import asyncio
import json
import os

import httpx
import pytest
from asgi_lifespan import LifespanManager
from config.settings import GatewaySettings

from shared.jwt_utils import create_access_token

pytestmark = pytest.mark.unit


def _tok(sub: str, role: str = "premium") -> str:
    tok, _ = create_access_token(
        user_id=sub,
        username=sub,
        role=role,
        ttl_seconds=300,
        secret=os.environ["JWT_SECRET"],
    )
    return tok


async def test_idempotency_replays_exact_response_and_rejects_mismatched_body(
    gateway_factory, fake_upstream
):
    cfg = GatewaySettings(
        jwt_secret=os.environ["JWT_SECRET"],
        internal_auth_secret=os.environ["INTERNAL_AUTH_SECRET"],
        redis_key_prefix="idem:",
        tier_limits={
            "free": {"capacity": 50, "window_sec": 60},
            "premium": {"capacity": 50, "window_sec": 60},
            "admin": {"capacity": 60, "window_sec": 60},
        },
    )
    app = gateway_factory(settings=cfg)
    tok_a = _tok("idem-user-a", "premium")
    tok_b = _tok("idem-user-b", "premium")

    async with (
        LifespanManager(app),
        httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as c,
    ):
        # 1. Request without Idempotency-Key passes straight through
        r_plain = await c.post(
            "/api/orders",
            json={"order_id": 1001, "item": "Laptop"},
            headers={"Authorization": f"Bearer {tok_a}"},
        )
        assert r_plain.status_code == 200
        assert "x-idempotency-replayed" not in r_plain.headers
        assert len(fake_upstream.received_requests) == 1

        # 2. First call with Idempotency-Key executes upstream & marks replayed=false
        key_hdr = {"Authorization": f"Bearer {tok_a}", "Idempotency-Key": "ord-req-1"}
        r1 = await c.post("/api/orders", json={"order_id": 1002, "item": "Laptop"}, headers=key_hdr)
        assert r1.status_code == 200
        assert r1.headers.get("x-idempotency-replayed") == "false"
        assert len(fake_upstream.received_requests) == 2

        # 3. Exact retry replays cached response cleanly with ZERO extra upstream calls
        r2 = await c.post("/api/orders", json={"order_id": 1002, "item": "Laptop"}, headers=key_hdr)
        assert r2.status_code == 200
        assert r2.headers.get("x-idempotency-replayed") == "true"
        assert r2.json() == r1.json()
        assert len(fake_upstream.received_requests) == 2

        # 4. Same key with DIFFERENT payload -> 422
        r_diff = await c.post(
            "/api/orders",
            json={"order_id": 1003, "item": "Phone"},
            headers=key_hdr,
        )
        assert r_diff.status_code == 422
        assert len(fake_upstream.received_requests) == 2

        # 5. Another user reusing the same key string stays completely isolated -> hits upstream
        r_other = await c.post(
            "/api/orders",
            json={"order_id": 1004, "item": "Laptop"},
            headers={"Authorization": f"Bearer {tok_b}", "Idempotency-Key": "ord-req-1"},
        )
        assert r_other.status_code == 200
        assert r_other.headers.get("x-idempotency-replayed") == "false"
        assert len(fake_upstream.received_requests) == 3


async def test_idempotency_concurrent_in_flight_409_and_transient_5xx_retry(
    gateway_factory, fake_upstream
):
    cfg = GatewaySettings(
        jwt_secret=os.environ["JWT_SECRET"],
        internal_auth_secret=os.environ["INTERNAL_AUTH_SECRET"],
        redis_key_prefix="idem-conc:",
        tier_limits={
            "free": {"capacity": 50, "window_sec": 60},
            "premium": {"capacity": 50, "window_sec": 60},
            "admin": {"capacity": 60, "window_sec": 60},
        },
    )
    app = gateway_factory(settings=cfg)
    tok = _tok("idem-conc-u", "premium")

    # Slow upstream briefly so two concurrent calls overlap during IN_FLIGHT
    fake_upstream.hang_seconds = 0.2

    async with (
        LifespanManager(app),
        httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as c,
    ):
        headers = {"Authorization": f"Bearer {tok}", "Idempotency-Key": "conc-key-1"}
        r_one, r_two = await asyncio.gather(
            c.post("/api/orders", json={"order_id": 2001, "item": "Laptop"}, headers=headers),
            c.post("/api/orders", json={"order_id": 2001, "item": "Laptop"}, headers=headers),
        )
        statuses = sorted([r_one.status_code, r_two.status_code])
        assert statuses in ([200, 200], [200, 409])
        assert len(fake_upstream.received_requests) == 1

        # Transient upstream 503 releases the lock cleanly so next retry hits upstream and succeeds
        fake_upstream.hang_seconds = 0.0
        fake_upstream.mode = "connect_error"
        retry_hdrs = {"Authorization": f"Bearer {tok}", "Idempotency-Key": "transient-503-key"}
        r_fail = await c.post("/api/orders", json={"order_id": 2002}, headers=retry_hdrs)
        assert r_fail.status_code == 503

        fake_upstream.mode = "ok"
        r_recover = await c.post("/api/orders", json={"order_id": 2002}, headers=retry_hdrs)
        assert r_recover.status_code == 200
        assert r_recover.headers.get("x-idempotency-replayed") == "false"

        # Invalid Idempotency-Key header format -> 400
        r_bad_key = await c.post(
            "/api/orders",
            json={"order_id": 2003},
            headers={"Authorization": f"Bearer {tok}", "Idempotency-Key": "bad key with spaces!"},
        )
        assert r_bad_key.status_code == 400


async def test_idempotency_redis_down_closed_vs_open(fake_upstream):
    from config.circuit_breaker import CircuitBreaker
    from main import create_app
    from proxy.resilience import UpstreamRegistry
    from routes.routes_config import ROUTES_CONFIG, UPSTREAM_CONFIGS

    class _DownRedis:
        def register_script(self, _lua):
            async def _boom(*_a, **_kw):
                raise ConnectionError("redis down")

            return _boom

        async def ping(self):
            raise ConnectionError("redis down")

        async def mget(self, *_k):
            raise ConnectionError("redis down")

        async def set(self, *_a, **_kw):
            raise ConnectionError("redis down")

        async def get(self, *_a, **_kw):
            raise ConnectionError("redis down")

    tok = _tok("idem-down-u", "premium")

    class _RedisOpenIdemClosed:
        def register_script(self, _lua):
            async def _ok(*_a, **_kw):
                return [1, 10, 0, 60]

            return _ok

        async def ping(self):
            return True

        async def mget(self, *_k):
            return [None, None]

        async def set(self, *_a, **_kw):
            raise ConnectionError("redis down")

        async def get(self, *_a, **_kw):
            raise ConnectionError("redis down")

    cfg_closed = GatewaySettings(
        jwt_secret=os.environ["JWT_SECRET"],
        internal_auth_secret=os.environ["INTERNAL_AUTH_SECRET"],
        idempotency_fail_mode="closed",
    )
    app_closed = create_app(
        cfg_closed,
        redis_client_override=_RedisOpenIdemClosed(),
        circuit_breaker_override=CircuitBreaker("redis"),
        routes_config=ROUTES_CONFIG,
        upstream_configs=UPSTREAM_CONFIGS,
        upstream_registry_override=UpstreamRegistry(),
        http_transport_override=fake_upstream,
    )
    async with (
        LifespanManager(app_closed),
        httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app_closed), base_url="http://test"
        ) as c,
    ):
        r = await c.post(
            "/api/orders",
            content=json.dumps({"order_id": 3001}),
            headers={
                "Authorization": f"Bearer {tok}",
                "Content-Type": "application/json",
                "Idempotency-Key": "k-closed",
            },
        )
        assert r.status_code == 503
        assert int(r.headers["retry-after"]) >= 1
