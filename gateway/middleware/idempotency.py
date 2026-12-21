"""Pure ASGI Redis-backed distributed Idempotency-Key deduplication middleware."""

from __future__ import annotations

import base64
import contextlib
import hashlib
import json
import os
import re
import time
from typing import Any

from logger import logger
from middleware.rate_limiter import get_client_ip_from_scope

from shared.log_utils import sanitize_for_log

_MUTATING_METHODS = {"POST", "PUT", "PATCH"}
_VALID_KEY_RE = re.compile(r"^[A-Za-z0-9_.:=-]{1,128}$")

IDEMPOTENCY_ENABLED = os.getenv("IDEMPOTENCY_ENABLED", "true").strip().lower() == "true"
IDEMPOTENCY_TTL_SEC = int(os.getenv("IDEMPOTENCY_TTL_SEC", "86400"))
IDEMPOTENCY_LOCK_TTL_SEC = int(os.getenv("IDEMPOTENCY_LOCK_TTL_SEC", "30"))
IDEMPOTENCY_FAIL_MODE = os.getenv("IDEMPOTENCY_FAIL_MODE", "open").strip().lower()
IDEMPOTENCY_MAX_KEY_LEN = int(os.getenv("IDEMPOTENCY_MAX_KEY_LEN", "128"))

_SKIP_CACHE_HEADERS = {
    b"date",
    b"x-request-id",
    b"traceparent",
    b"content-length",
    b"transfer-encoding",
    b"connection",
}


def _get_header(raw_headers: list[tuple[bytes, bytes]], name: bytes) -> str | None:
    low = name.lower()
    for k, v in raw_headers:
        if k.lower() == low:
            return v.decode("latin-1", errors="ignore")
    return None


async def _send_json(
    send: Any,
    status_code: int,
    body: dict[str, Any],
    extra_headers: list[tuple[bytes, bytes]] | None = None,
) -> None:
    raw = json.dumps(body).encode("utf-8")
    headers: list[tuple[bytes, bytes]] = [
        (b"content-type", b"application/json"),
        (b"content-length", str(len(raw)).encode("latin-1")),
    ]
    if extra_headers:
        headers.extend(extra_headers)
    await send({"type": "http.response.start", "status": status_code, "headers": headers})
    await send({"type": "http.response.body", "body": raw, "more_body": False})


async def _read_bounded_body(receive: Any, max_bytes: int) -> tuple[bool, bytes]:
    chunks: list[bytes] = []
    total = 0
    while True:
        msg = await receive()
        msg_type = msg.get("type")
        if msg_type == "http.disconnect":
            return False, b"".join(chunks)
        if msg_type != "http.request":
            continue
        chunk = msg.get("body") or b""
        if chunk:
            total += len(chunk)
            if total > max_bytes:
                return True, b""
            chunks.append(chunk)
        if not msg.get("more_body", False):
            return False, b"".join(chunks)


def _replay_receive(body_bytes: bytes, orig_receive: Any) -> Any:
    sent_body = False

    async def _recv() -> dict[str, Any]:
        nonlocal sent_body
        if not sent_body:
            sent_body = True
            return {"type": "http.request", "body": body_bytes, "more_body": False}
        return dict(await orig_receive())

    return _recv


class IdempotencyMiddleware:
    """
    Pure ASGI edge idempotency layer for mutating requests carrying `Idempotency-Key`.

    - Requests without `Idempotency-Key` pass through untouched with zero body buffering.
    - Concurrent duplicates while `IN_FLIGHT` receive `409 Conflict`.
    - Completed replays with matching SHA-256 payload digest return the cached status/headers/body
      plus `X-Idempotency-Replayed: true`.
    - Reusing an `Idempotency-Key` with a different body returns `422 Unprocessable Entity`.
    """

    def __init__(self, app: Any) -> None:
        self.app = app

    async def __call__(self, scope: dict[str, Any], receive: Any, send: Any) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return

        state = scope.setdefault("state", {})
        state.setdefault("middleware_trace", []).append("Idempotency")

        method = (scope.get("method") or "GET").upper()
        if method not in _MUTATING_METHODS or state.get("is_builtin_route"):
            await self.app(scope, receive, send)
            return

        deps = getattr(getattr(scope.get("app"), "state", None), "gateway_deps", None)
        settings = deps.settings if deps is not None else None
        enabled = settings.idempotency_enabled if settings is not None else IDEMPOTENCY_ENABLED
        if not enabled:
            await self.app(scope, receive, send)
            return

        raw_headers: list[tuple[bytes, bytes]] = scope.get("headers") or []
        idem_key = _get_header(raw_headers, b"idempotency-key")
        if idem_key is None:
            await self.app(scope, receive, send)
            return

        req_id = state.get("request_id")
        max_len = (
            settings.idempotency_max_key_len if settings is not None else IDEMPOTENCY_MAX_KEY_LEN
        )
        cleaned_key = idem_key.strip()
        if not cleaned_key or len(cleaned_key) > max_len or not _VALID_KEY_RE.match(cleaned_key):
            await _send_json(
                send,
                400,
                {
                    "detail": "Invalid Idempotency-Key header",
                    "request_id": req_id,
                },
            )
            return

        resolution = state.get("route_resolution") or (None, None, None, "/")
        prefix, cfg, _policy, _raw_path = resolution
        route_key = prefix or (scope.get("path") or "/")
        max_body = int((cfg or {}).get("max_body_bytes", 1024 * 1024))

        too_large, req_body = await _read_bounded_body(receive, max_body)
        if too_large:
            await _send_json(send, 413, {"detail": "Payload Too Large", "request_id": req_id})
            return

        payload_hash = hashlib.sha256(req_body).hexdigest()
        user = state.get("user")
        actor = (
            f"user:{user['sub']}"
            if (user and user.get("sub"))
            else f"ip:{get_client_ip_from_scope(scope)}"
        )
        key_hash = hashlib.sha256(cleaned_key.encode("utf-8")).hexdigest()
        redis_prefix = settings.redis_key_prefix if settings is not None else ""
        redis_key = f"{redis_prefix}idemp:{actor}:{method}:{route_key}:{key_hash}"

        redis_client = deps.redis_client if deps is not None else None
        fail_mode = (
            settings.idempotency_fail_mode if settings is not None else IDEMPOTENCY_FAIL_MODE
        )
        lock_ttl = (
            settings.idempotency_lock_ttl_sec if settings is not None else IDEMPOTENCY_LOCK_TTL_SEC
        )
        record_ttl = settings.idempotency_ttl_sec if settings is not None else IDEMPOTENCY_TTL_SEC

        if redis_client is None:
            await self.app(scope, _replay_receive(req_body, receive), send)
            return

        in_flight_doc = json.dumps(
            {"state": "IN_FLIGHT", "hash": payload_hash, "started_at": time.time()}
        )
        try:
            acquired = await redis_client.set(redis_key, in_flight_doc, nx=True, ex=lock_ttl)
            existing_raw = None if acquired else await redis_client.get(redis_key)
        except Exception as exc:
            if fail_mode == "closed":
                logger.error(
                    f"Idempotency Redis error; failing CLOSED (503): {sanitize_for_log(exc)}",
                    extra={"extra_fields": {"request_id": req_id}},
                )
                await _send_json(
                    send,
                    503,
                    {"detail": "Idempotency store unavailable", "request_id": req_id},
                    [(b"retry-after", b"2")],
                )
                return
            logger.warning(
                f"Idempotency Redis error; failing OPEN: {sanitize_for_log(exc)}",
                extra={"extra_fields": {"request_id": req_id}},
            )
            await self.app(scope, _replay_receive(req_body, receive), send)
            return

        if not acquired:
            if existing_raw:
                try:
                    existing = json.loads(existing_raw)
                except ValueError:
                    existing = {}
                if existing.get("hash") and existing.get("hash") != payload_hash:
                    await _send_json(
                        send,
                        422,
                        {
                            "detail": "Idempotency-Key reused with different request payload",
                            "request_id": req_id,
                        },
                    )
                    return
                if existing.get("state") == "COMPLETED":
                    cached_hdrs = [
                        (k.encode("latin-1"), v.encode("latin-1"))
                        for k, v in existing.get("headers", [])
                    ]
                    cached_hdrs.append((b"x-idempotency-replayed", b"true"))
                    cached_body = base64.b64decode(existing.get("body_b64", ""))
                    cached_hdrs.append((b"content-length", str(len(cached_body)).encode("latin-1")))
                    await send(
                        {
                            "type": "http.response.start",
                            "status": int(existing["status"]),
                            "headers": cached_hdrs,
                        }
                    )
                    await send(
                        {"type": "http.response.body", "body": cached_body, "more_body": False}
                    )
                    return

            await _send_json(
                send,
                409,
                {
                    "detail": "Request with this Idempotency-Key is already in progress",
                    "request_id": req_id,
                },
            )
            return

        # Acquired in-flight lock: stream downstream & capture deterministic response if < 500
        resp_status = 500
        resp_headers: list[tuple[bytes, bytes]] = []
        resp_chunks: list[bytes] = []
        resp_size = 0
        max_cache_bytes = max(65536, max_body)

        async def _capture_send(message: dict[str, Any]) -> None:
            nonlocal resp_status, resp_headers, resp_size
            mtype = message["type"]
            if mtype == "http.response.start":
                resp_status = int(message["status"])
                resp_headers = list(message.get("headers") or [])
                hdrs_out = [*resp_headers, (b"x-idempotency-replayed", b"false")]
                message = {**message, "headers": hdrs_out}
            elif mtype == "http.response.body":
                chunk = message.get("body") or b""
                if chunk and resp_size + len(chunk) <= max_cache_bytes:
                    resp_chunks.append(chunk)
                resp_size += len(chunk)
            await send(message)

        try:
            await self.app(scope, _replay_receive(req_body, receive), _capture_send)
        except Exception:
            await _safe_delete(redis_client, redis_key)
            raise

        if resp_status >= 500 or resp_size > max_cache_bytes:
            # Release lock so callers can retry transient 5xx failures cleanly
            await _safe_delete(redis_client, redis_key)
            return

        serializable_headers = [
            [k.decode("latin-1"), v.decode("latin-1")]
            for k, v in resp_headers
            if k.lower() not in _SKIP_CACHE_HEADERS
        ]
        completed_doc = json.dumps(
            {
                "state": "COMPLETED",
                "hash": payload_hash,
                "status": resp_status,
                "headers": serializable_headers,
                "body_b64": base64.b64encode(b"".join(resp_chunks)).decode("ascii"),
            }
        )
        try:
            await redis_client.setex(redis_key, record_ttl, completed_doc)
        except Exception as exc:
            logger.warning(
                f"Failed saving idempotency completion record: {sanitize_for_log(exc)}",
                extra={"extra_fields": {"request_id": req_id}},
            )


async def _safe_delete(redis_client: Any, key: str) -> None:
    with contextlib.suppress(Exception):
        await redis_client.delete(key)
