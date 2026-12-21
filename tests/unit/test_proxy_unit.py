"""Comprehensive unit tests for pure ASGI middleware pipeline, headers, streaming, resilience, and error mapping."""

from __future__ import annotations

import asyncio
import copy
import ipaddress
import os
import socket
import threading
import time
import tracemalloc
from contextlib import contextmanager

import httpx
import middleware.asgi as gw_asgi
import pytest
import uvicorn
from asgi_lifespan import LifespanManager
from config.settings import GatewaySettings

from tests.helpers.clock import wait_until

pytestmark = pytest.mark.unit


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


@contextmanager
def _live_inprocess_gateway(app_obj):
    port = _free_port()
    cfg = uvicorn.Config(
        app_obj,
        host="127.0.0.1",
        port=port,
        log_level="error",
        http="h11",
        interface="asgi3",
    )
    srv = uvicorn.Server(cfg)
    thread = threading.Thread(target=srv.run, daemon=True)
    thread.start()
    deadline = time.monotonic() + 5.0
    while time.monotonic() < deadline:
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=0.2):
                break
        except OSError:
            time.sleep(0.02)
    try:
        yield port
    finally:
        srv.should_exit = True
        thread.join(timeout=3)


async def test_middleware_order_and_no_basehttp_middleware(
    gateway_factory, fake_upstream, monkeypatch
):
    from middleware.idempotency import IdempotencyMiddleware
    from starlette.middleware.base import BaseHTTPMiddleware
    from starlette.middleware.cors import CORSMiddleware

    app = gateway_factory()
    classes = [m.cls for m in app.user_middleware]
    assert classes == [
        gw_asgi.RequestContextAndErrorBoundaryMiddleware,
        CORSMiddleware,
        gw_asgi.SecurityHeadersMiddleware,
        gw_asgi.PathValidationMiddleware,
        gw_asgi.IPRateLimiterMiddleware,
        gw_asgi.AuthenticationMiddleware,
        gw_asgi.AuthorizationMiddleware,
        gw_asgi.UserRateLimiterMiddleware,
        IdempotencyMiddleware,
        gw_asgi.ProxyDispatchMiddleware,
    ]
    for cls in classes:
        assert not issubclass(cls, BaseHTTPMiddleware)

    captured_trace: list[str] | None = None
    orig_proxy = gw_asgi.proxy_asgi_request

    async def spy_proxy(scope, *args, **kwargs):
        nonlocal captured_trace
        captured_trace = list(scope["state"]["middleware_trace"])
        return await orig_proxy(scope, *args, **kwargs)

    monkeypatch.setattr(gw_asgi, "proxy_asgi_request", spy_proxy)

    async with (
        LifespanManager(app),
        httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as c,
    ):
        r = await c.get("/api/users")
        assert r.status_code == 200

    assert captured_trace == [
        "RequestContext",
        "SecurityHeaders",
        "PathValidation",
        "IPRateLimiter",
        "Authentication",
        "Authorization",
        "UserRateLimiter",
        "Idempotency",
        "Proxy",
    ]
    assert len(fake_upstream.received_requests) == 1


async def test_global_error_boundary_500_and_midstream_abort():
    async def boom_app(_scope, _receive, _send):
        raise RuntimeError("secret-db-password-boom")

    wrapped = gw_asgi.RequestContextAndErrorBoundaryMiddleware(boom_app)
    sent = []

    async def cap_send(msg):
        sent.append(msg)

    async def dummy_recv():
        return {"type": "http.disconnect"}

    scope = {
        "type": "http",
        "method": "GET",
        "path": "/x",
        "raw_path": b"/x",
        "query_string": b"",
        "headers": [],
        "client": ("127.0.0.1", 1234),
        "scheme": "http",
    }
    await wrapped(scope, dummy_recv, cap_send)
    assert sent[0]["status"] == 500
    assert b"secret-db-password-boom" not in sent[1]["body"]
    assert b"request_id" in sent[1]["body"]

    async def boom_after_start(_scope, _receive, send):
        await send({"type": "http.response.start", "status": 200, "headers": []})
        raise RuntimeError("midstream-failure")

    wrapped2 = gw_asgi.RequestContextAndErrorBoundaryMiddleware(boom_after_start)
    sent2 = []

    async def cap_send2(msg):
        sent2.append(msg)

    await wrapped2(scope, dummy_recv, cap_send2)
    assert len(sent2) == 1
    assert sent2[0]["type"] == "http.response.start"


async def test_headers_gzip_multi_cookies_hop_by_hop_redirect_and_upgrade(
    gateway_factory, fake_upstream
):
    app = gateway_factory()
    async with (
        LifespanManager(app),
        httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as c,
    ):
        res = await c.get(
            "/api/users/gzip",
            headers={
                "Accept-Encoding": "gzip",
                "Connection": "X-Foo",
                "X-Foo": "must-be-stripped",
                "Keep-Alive": "timeout=5",
                "TE": "trailers",
            },
        )
        assert res.status_code == 200
        assert res.text == "hello-gzip-" * 20
        assert res.headers.get_list("set-cookie") == [
            "sid=abc; Path=/; HttpOnly",
            "prefs=dark; Path=/",
        ]
        vary_vals = [v.strip() for h in res.headers.get_list("vary") for v in h.split(",")]
        assert "Origin" in vary_vals
        assert "Accept-Encoding" in vary_vals
        assert res.headers.get("via") == "1.1 upstream, 1.1 gateway"
        assert "x-upstream-temp" not in res.headers
        assert "server" not in res.headers

        up_hdr_names = {k.lower() for k, _ in fake_upstream.received_requests[-1]["headers"]}
        assert "x-foo" not in up_hdr_names
        assert "keep-alive" not in up_hdr_names
        assert "te" not in up_hdr_names

        r204 = await c.get("/api/users/204")
        assert r204.status_code == 204
        assert r204.content == b""
        assert "content-length" not in r204.headers

        r302 = await c.get("/api/users/redirect-internal", follow_redirects=False)
        assert r302.status_code == 302
        assert "order-service" not in r302.headers["location"]
        assert "5053" not in r302.headers["location"]
        assert r302.headers["location"] == "/api/users/101?view=full"

        r_upg = await c.get("/api/users", headers={"Connection": "Upgrade", "Upgrade": "websocket"})
        assert r_upg.status_code == 426


async def test_streaming_413_smuggling_memory_and_disconnect_cleanup(
    gateway_factory, fake_upstream, isolated_routes
):
    routes = copy.deepcopy(isolated_routes)
    routes["/api/users"]["max_body_bytes"] = 1024
    routes["/api/users"]["methods"]["POST"] = {"protected": False}
    cfg = GatewaySettings(
        jwt_secret=os.environ["JWT_SECRET"],
        internal_auth_secret=os.environ["INTERNAL_AUTH_SECRET"],
        max_response_body_bytes=0,
    )
    app = gateway_factory(settings=cfg, routes_override=routes)

    async with (
        LifespanManager(app),
        httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as c,
    ):
        # 1. Oversized Content-Length -> 413 before upstream receives anything
        r_big = await c.post("/api/users", content=b"A" * 2048)
        assert r_big.status_code == 413
        assert len(fake_upstream.received_requests) == 0

        # 2. Oversized chunked request -> 413
        async def chunked_gen():
            for _ in range(10):
                yield b"B" * 300

        r_chunk = await c.post("/api/users", content=chunked_gen())
        assert r_chunk.status_code == 413

    # 3. Smuggling differential + 6 MiB streamed response memory + disconnect cleanup via loopback HTTP/1.1
    with _live_inprocess_gateway(app) as port:
        with socket.create_connection(("127.0.0.1", port), timeout=2.0) as s:
            s.sendall(
                f"POST /api/users HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\n"
                "Content-Length: 5\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n"
                "5\r\nhello\r\n0\r\n\r\n".encode("latin-1")
            )
            smuggle_resp = s.recv(4096)
        assert b"400" in smuggle_resp.split(b"\r\n", 1)[0]

        fake_upstream.stream_chunks = 96  # 96 * 64 KiB = 6 MiB
        fake_upstream.stream_chunk_bytes = 65536
        tracemalloc.start()
        try:
            async with (
                httpx.AsyncClient(base_url=f"http://127.0.0.1:{port}", timeout=10.0) as live_c,
                live_c.stream("GET", "/api/users/stream") as s_resp,
            ):
                assert s_resp.status_code == 200
                received_total = 0
                async for ch in s_resp.aiter_bytes():
                    received_total += len(ch)
            _curr, peak = tracemalloc.get_traced_memory()
        finally:
            tracemalloc.stop()
        assert received_total == 96 * 65536
        assert peak < 4 * 1024 * 1024

        # Client disconnect mid-stream releases bulkhead slot cleanly
        fake_upstream.stream_chunks = 20
        fake_upstream.stream_delay = 0.03
        with socket.create_connection(("127.0.0.1", port), timeout=2.0) as s:
            s.sendall(f"GET /api/users/stream HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\n\r\n".encode())
            s.recv(512)

        await wait_until(
            lambda: (
                app.state.gateway_deps.upstream_registry.all_metrics()
                .get("user-service", {})
                .get("in_flight", 0)
                == 0
            ),
            timeout_sec=2.0,
            description="in-flight bulkhead slot release after disconnect",
        )


async def test_upstream_error_mapping_timeouts_retries_bulkhead_breaker_and_max_resp(
    gateway_factory, fake_upstream, isolated_routes
):
    routes = copy.deepcopy(isolated_routes)
    routes["/api/users"]["methods"]["POST"] = {"protected": False}
    routes["/api/users"]["timeouts"] = {
        "connect": 0.25,
        "read": 0.25,
        "write": 0.25,
        "pool": 0.25,
        "total_deadline": 0.45,
    }
    routes["/api/users"]["breaker"] = {
        "failure_threshold": 3,
        "failure_window_sec": 30.0,
        "cooldown_sec": 0.2,
    }
    routes["/api/users"]["retries"] = {
        "max_attempts": 2,
        "backoff_base_sec": 0.01,
        "backoff_max_sec": 0.03,
        "retry_budget_ratio": 0.2,
        "retry_budget_burst": 1.0,
        "idempotent_methods": {"GET", "HEAD", "OPTIONS"},
    }
    routes["/api/users"]["max_concurrency"] = 2
    routes["/api/users"]["queue_timeout_sec"] = 0.05

    cfg = GatewaySettings(
        jwt_secret=os.environ["JWT_SECRET"],
        internal_auth_secret=os.environ["INTERNAL_AUTH_SECRET"],
        ip_rate_limit_capacity=500,
    )
    app = gateway_factory(settings=cfg, routes_override=routes)
    registry = app.state.gateway_deps.upstream_registry

    async with (
        LifespanManager(app),
        httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as c,
    ):
        # 1. GET retries on transient 503 and succeeds on attempt 2
        fake_upstream.flaky_remaining = 1
        r_get = await c.get("/api/users")
        assert r_get.status_code == 200
        assert len(fake_upstream.received_requests) == 2

        # 2. POST is NEVER retried
        fake_upstream.reset()
        registry.reset_all()
        fake_upstream.flaky_remaining = 2
        r_post = await c.post("/api/users", json={"name": "no-retry"})
        assert r_post.status_code == 503
        assert len(fake_upstream.received_requests) == 1

        # 3. Direct transport failures -> sanitized 503 / 504 / 502 with request_id
        for err_mode, expected_status in (
            ("connect_error", 503),
            ("connect_timeout", 504),
            ("read_timeout", 504),
            ("pool_timeout", 503),
            ("protocol_error", 502),
        ):
            fake_upstream.reset()
            registry.reset_all()
            fake_upstream.mode = err_mode
            r_err = await c.post("/api/users", json={"x": 1})
            assert r_err.status_code == expected_status
            assert "request_id" in r_err.json()
            assert "Connection refused" not in r_err.text

        # 4. Upstream 500 & 502 pass through cleanly
        fake_upstream.reset()
        registry.reset_all()
        assert (await c.get("/api/users/500")).status_code == 500
        assert (await c.get("/api/users/502")).status_code == 502

        # 5. Hanging upstream triggers fast 504 within configured deadline (< 1.2s)
        fake_upstream.reset()
        registry.reset_all()
        fake_upstream.hang_seconds = 1.2
        t0 = time.perf_counter()
        r504 = await c.post("/api/users", json={"hang": True})
        assert r504.status_code == 504
        assert (time.perf_counter() - t0) < 1.2

        # 6. Bulkhead caps concurrency at 2 -> 2 succeed, 2 return 503 + Retry-After
        routes["/api/users"]["timeouts"] = {
            "connect": 2.0,
            "read": 2.0,
            "write": 2.0,
            "pool": 2.0,
            "total_deadline": 3.0,
        }
        fake_upstream.reset()
        registry.reset_all()
        fake_upstream.hang_seconds = 0.25
        resps = await asyncio.gather(*[c.get("/api/users") for _ in range(4)])
        codes = sorted(r.status_code for r in resps)
        assert codes == [200, 200, 503, 503]

        # 7. Circuit breaker opens after 3 ConnectErrors, short-circuits (0 upstream hits), then recovers
        routes["/api/users"]["retries"]["max_attempts"] = 1
        fake_upstream.reset()
        registry.reset_all()
        fake_upstream.mode = "connect_error"
        for _ in range(3):
            r_fail = await c.get("/api/users")
            assert r_fail.status_code == 503
            assert int(r_fail.headers["retry-after"]) >= 1
        assert registry.all_metrics()["user-service"]["circuit_state"] == "open"

        hits_before_short = len(fake_upstream.received_requests)
        r_short = await c.get("/api/users")
        assert r_short.status_code == 503
        assert len(fake_upstream.received_requests) == hits_before_short

        fake_upstream.mode = "ok"
        await asyncio.sleep(0.25)
        r_rec = await c.get("/api/users")
        assert r_rec.status_code == 200
        assert registry.all_metrics()["user-service"]["circuit_state"] == "closed"

    # 8. Mid-stream upstream abort after headers started exits cleanly over TCP
    fake_upstream.reset()
    registry.reset_all()
    fake_upstream.mode = "midstream_drop"
    with _live_inprocess_gateway(app) as port:
        async with httpx.AsyncClient(base_url=f"http://127.0.0.1:{port}", timeout=5.0) as tcp_c:
            with pytest.raises((httpx.ReadError, httpx.RemoteProtocolError)):
                await tcp_c.get("/api/users")

    # 9. MAX_RESPONSE_BODY_BYTES enforces 502 on oversized upstream Content-Length
    cfg_resp_cap = GatewaySettings(
        jwt_secret=os.environ["JWT_SECRET"],
        internal_auth_secret=os.environ["INTERNAL_AUTH_SECRET"],
        max_response_body_bytes=16,
    )
    fake_upstream.reset()
    fake_upstream.custom_status = 200
    fake_upstream.custom_json = {"big_payload": "x" * 100}
    app_cap = gateway_factory(settings=cfg_resp_cap)
    async with (
        LifespanManager(app_cap),
        httpx.AsyncClient(transport=httpx.ASGITransport(app=app_cap), base_url="http://test") as c2,
    ):
        r_cap = await c2.get("/api/users")
        assert r_cap.status_code == 502


async def test_forwarding_headers_and_trace_context(gateway_factory, fake_upstream):
    # 1. Untrusted peer replaces spoofed XFF/X-User-* and continues valid traceparent
    app = gateway_factory()
    async with (
        LifespanManager(app),
        httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as c,
    ):
        trace_id = "4bf92f3577b34da6a3ce929d0e0e4736"
        old_parent = "00f067aa0ba902b7"
        res1 = await c.get(
            "/api/users",
            headers={
                "X-Forwarded-For": "1.2.3.4",
                "X-Forwarded-Proto": "https",
                "X-User-Id": "forged",
                "X-User-Role": "admin",
                "traceparent": f"00-{trace_id}-{old_parent}-01",
                "tracestate": "congo=t61rcWkgMzE",
            },
        )
        assert res1.status_code == 200
        up_hdrs = {k.lower(): v for k, v in res1.json()["headers"]}
        assert up_hdrs["x-forwarded-for"] == "127.0.0.1"
        assert up_hdrs["x-forwarded-proto"] == "http"
        assert "x-user-id" not in up_hdrs
        assert "x-user-role" not in up_hdrs
        assert up_hdrs["x-request-id"] == res1.headers["x-request-id"]
        assert up_hdrs["tracestate"] == "congo=t61rcWkgMzE"
        tp_parts = up_hdrs["traceparent"].split("-")
        assert tp_parts[1] == trace_id
        assert tp_parts[2] != old_parent

        # 2. Invalid traceparent replaced with fresh traceparent & drops tracestate
        res2 = await c.get(
            "/api/users",
            headers={
                "traceparent": "ff-00000000000000000000000000000000-0000000000000000-01",
                "tracestate": "evil=1",
            },
        )
        up_hdrs2 = {k.lower(): v for k, v in res2.json()["headers"]}
        assert "tracestate" not in up_hdrs2
        assert up_hdrs2["traceparent"].startswith("00-")

    # 3. Trusted proxy appends peer IP cleanly to validated X-Forwarded-For
    cfg_tp = GatewaySettings(
        jwt_secret=os.environ["JWT_SECRET"],
        internal_auth_secret=os.environ["INTERNAL_AUTH_SECRET"],
        trusted_proxy_networks=[ipaddress.ip_network("127.0.0.0/8")],
    )
    app_tp = gateway_factory(settings=cfg_tp)
    async with (
        LifespanManager(app_tp),
        httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app_tp), base_url="http://test"
        ) as c_tp,
    ):
        res3 = await c_tp.get(
            "/api/users",
            headers={"X-Forwarded-For": "203.0.113.5", "X-Forwarded-Proto": "https"},
        )
        up_hdrs3 = {k.lower(): v for k, v in res3.json()["headers"]}
        assert up_hdrs3["x-forwarded-for"].startswith("203.0.113.5")
        assert up_hdrs3["x-real-ip"] == "203.0.113.5"
        assert up_hdrs3["x-forwarded-proto"] == "https"
