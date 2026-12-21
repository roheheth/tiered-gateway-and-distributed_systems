"""Focused End-to-End tests verifying live Docker Compose wiring, auth flow, RBAC, and persistence."""

from __future__ import annotations

import os
import subprocess

import pytest

pytestmark = pytest.mark.e2e


def _headers(unique_ip: str, token: str | None = None) -> dict[str, str]:
    hdrs: dict[str, str] = {}
    if os.getenv("E2E_TRUSTED_PROXY", "").strip().lower() == "true":
        hdrs["X-Forwarded-For"] = unique_ip
    if token:
        hdrs["Authorization"] = f"Bearer {token}"
    return hdrs


def test_e2e_health_and_security_headers(e2e_client):
    r_health = e2e_client.get("/health")
    assert r_health.status_code == 200
    assert r_health.headers.get("x-content-type-options") == "nosniff"
    assert r_health.headers.get("referrer-policy") == "no-referrer"
    assert r_health.headers.get("x-frame-options") == "DENY"

    r_ready = e2e_client.get("/health/ready")
    assert r_ready.status_code == 200
    assert r_ready.json()["status"] == "ready"


def test_e2e_auth_flow_and_protected_order_roundtrip(e2e_client, unique_ip, unique_user):
    uname, pwd = unique_user
    r_reg = e2e_client.post(
        "/auth/register",
        json={"username": uname, "password": pwd},
        headers=_headers(unique_ip),
    )
    assert r_reg.status_code == 201, r_reg.text

    r_login = e2e_client.post(
        "/auth/login",
        json={"username": uname, "password": pwd},
        headers=_headers(unique_ip),
    )
    assert r_login.status_code == 200, r_login.text
    token = r_login.json()["access_token"]

    # Unauthenticated protected access blocked with 401 + WWW-Authenticate
    r_unauth = e2e_client.get("/api/orders", headers=_headers(unique_ip))
    assert r_unauth.status_code == 401
    assert "www-authenticate" in r_unauth.headers

    # Free user blocked from admin-only write on products -> 403
    r_forb = e2e_client.post(
        "/api/products",
        json={"name": "ForbiddenItem"},
        headers=_headers(unique_ip, token),
    )
    assert r_forb.status_code == 403

    # Free user creates & reads their own persisted order (with edge Idempotency-Key replay + Saga polling) -> 200
    order_id = 800_000 + abs(hash(uname)) % 90_000
    idem_hdrs = {**_headers(unique_ip, token), "Idempotency-Key": f"e2e-{order_id}"}
    r_create = e2e_client.post(
        "/api/orders",
        json={"order_id": order_id, "item": "Laptop", "quantity": 1},
        headers=idem_hdrs,
    )
    assert r_create.status_code == 200, r_create.text
    assert r_create.headers.get("x-idempotency-replayed") == "false"

    r_replay = e2e_client.post(
        "/api/orders",
        json={"order_id": order_id, "item": "Laptop", "quantity": 1},
        headers=idem_hdrs,
    )
    assert r_replay.status_code == 200
    assert r_replay.headers.get("x-idempotency-replayed") == "true"

    r_get = e2e_client.get(f"/api/orders/{order_id}", headers=_headers(unique_ip, token))
    assert r_get.status_code == 200
    assert r_get.json()["item"] == "Laptop"

    # Wait for Kafka + Celery Saga worker settlement -> PAID without exhausting the 5 req/min free bucket
    import time as _time

    _time.sleep(2.0)
    deadline = _time.monotonic() + 12.0
    final_status = r_get.json().get("saga_status")
    events_seen: list[str] = []
    while final_status != "PAID" and _time.monotonic() < deadline:
        poll = e2e_client.get(f"/api/orders/{order_id}/events", headers=_headers(unique_ip, token))
        if poll.status_code == 200:
            payload = poll.json()
            final_status = payload.get("saga_status")
            events_seen = [ev.get("event_type", "") for ev in payload.get("events", [])]
            if final_status == "PAID":
                break
        _time.sleep(1.5)
    assert final_status == "PAID", f"Expected PAID, got {final_status}; events={events_seen}"


def test_e2e_free_tier_rate_limit_and_headers(e2e_client, unique_ip, unique_user):
    uname, pwd = unique_user
    assert (
        e2e_client.post(
            "/auth/register",
            json={"username": uname, "password": pwd},
            headers=_headers(unique_ip),
        ).status_code
        == 201
    )
    tok = e2e_client.post(
        "/auth/login",
        json={"username": uname, "password": pwd},
        headers=_headers(unique_ip),
    ).json()["access_token"]

    # Unique user ensures fresh per-user rate-limit bucket even on a shared localhost IP
    for _ in range(5):
        r = e2e_client.get("/api/orders", headers=_headers(unique_ip, tok))
        assert r.status_code == 200
        assert r.headers["x-ratelimit-limit"] == "5"

    r_429 = e2e_client.get("/api/orders", headers=_headers(unique_ip, tok))
    assert r_429.status_code == 429
    assert int(r_429.headers["retry-after"]) >= 1
    assert r_429.headers["x-ratelimit-remaining"] == "0"


def test_e2e_public_routes_and_upstream_container_isolation(e2e_client):
    r_users = e2e_client.get("/api/users")
    r_prods = e2e_client.get("/api/products")
    assert r_users.status_code == 200
    assert r_prods.status_code == 200

    # Verify stopping an upstream container fails closed cleanly with 503 + Retry-After, then restore
    subprocess.run(["docker", "compose", "stop", "product-service"], check=True)
    try:
        r_down = e2e_client.get("/api/products")
        assert r_down.status_code == 503
        assert int(r_down.headers["retry-after"]) >= 1
    finally:
        subprocess.run(["docker", "compose", "start", "product-service"], check=True)
