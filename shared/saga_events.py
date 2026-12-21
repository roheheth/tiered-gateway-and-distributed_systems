"""Shared Order/Inventory/Payment Saga event schemas, Outbox relay, and EventBus."""

from __future__ import annotations

import asyncio
import datetime
import json
import os
import time
import uuid
from collections import defaultdict
from collections.abc import Awaitable, Callable
from typing import Any, Protocol

DEFAULT_ORDERS_TOPIC = os.getenv("KAFKA_ORDERS_TOPIC", "orders.events").strip() or "orders.events"


def utc_iso_now() -> str:
    return (
        datetime.datetime.now(datetime.UTC)
        .isoformat(timespec="milliseconds")
        .replace("+00:00", "Z")
    )


def make_saga_event(
    event_type: str,
    *,
    order_id: int,
    user_id: str,
    tier: str = "free",
    fence_token: int | None = None,
    request_id: str | None = None,
    traceparent: str | None = None,
    payload: dict[str, Any] | None = None,
    event_id: str | None = None,
) -> dict[str, Any]:
    """Construct a canonical Saga event envelope preserving identity & tracing context."""
    return {
        "event_id": event_id or str(uuid.uuid4()),
        "event_type": event_type,
        "order_id": int(order_id),
        "user_id": str(user_id),
        "tier": str(tier),
        "fence_token": fence_token,
        "request_id": request_id,
        "traceparent": traceparent,
        "occurred_at": utc_iso_now(),
        "payload": dict(payload or {}),
    }


def queue_for_tier(tier: str | None) -> str:
    """Map gateway-verified X-User-Role tier to Celery worker priority queue."""
    if str(tier or "free").lower() in {"premium", "admin"}:
        return "orders.priority"
    return "orders.standard"


class EventBus(Protocol):
    async def publish(self, topic: str, key: str, event: dict[str, Any]) -> None: ...


EventHandler = Callable[[dict[str, Any]], Awaitable[None]]


class InMemoryEventBus:
    """Deterministic in-memory EventBus mirroring Kafka keyed topic partitions for unit/chaos tests."""

    def __init__(self) -> None:
        self._subscribers: dict[str, list[EventHandler]] = defaultdict(list)
        self.published: list[tuple[str, str, dict[str, Any]]] = []

    def subscribe(self, topic: str, handler: EventHandler) -> None:
        self._subscribers[topic].append(handler)

    async def publish(self, topic: str, key: str, event: dict[str, Any]) -> None:
        self.published.append((topic, key, event))
        for handler in list(self._subscribers.get(topic, [])):
            await handler(dict(event))


class KafkaEventBus:
    """Async Kafka producer wrapper keyed by order_id for strict per-order partition ordering."""

    def __init__(self, bootstrap_servers: str) -> None:
        self.bootstrap_servers = bootstrap_servers
        self._producer: Any = None

    async def start(self) -> None:
        from aiokafka import AIOKafkaProducer

        self._producer = AIOKafkaProducer(
            bootstrap_servers=self.bootstrap_servers,
            value_serializer=lambda v: json.dumps(v).encode("utf-8"),
            key_serializer=lambda k: k.encode("utf-8") if k is not None else None,
            acks="all",
            enable_idempotence=True,
        )
        await self._producer.start()

    async def stop(self) -> None:
        if self._producer is not None:
            await self._producer.stop()
            self._producer = None

    async def publish(self, topic: str, key: str, event: dict[str, Any]) -> None:
        if self._producer is None:
            raise RuntimeError("Kafka producer is not started")
        await self._producer.send_and_wait(topic, value=event, key=key)


def build_outbox_document(
    event: dict[str, Any],
    *,
    topic: str = DEFAULT_ORDERS_TOPIC,
) -> dict[str, Any]:
    return {
        "event_id": event["event_id"],
        "topic": topic,
        "key": str(event["order_id"]),
        "event": event,
        "status": "PENDING",
        "attempts": 0,
        "created_at": utc_iso_now(),
        "next_attempt_at": 0.0,
        "last_error": None,
    }


async def queue_outbox_event(
    outbox_coll: Any,
    event: dict[str, Any],
    *,
    topic: str = DEFAULT_ORDERS_TOPIC,
    session: Any = None,
) -> dict[str, Any]:
    """Persist an outbox record alongside domain mutations before relay publishing."""
    doc = build_outbox_document(event, topic=topic)
    if session is not None:
        await outbox_coll.insert_one(doc, session=session)
    else:
        await outbox_coll.insert_one(doc)
    return doc


async def flush_outbox_once(
    outbox_coll: Any,
    bus: EventBus,
    *,
    batch_size: int = 50,
    max_backoff_sec: float = 10.0,
    logger: Any = None,
) -> int:
    """
    Publish ready PENDING outbox entries to the EventBus with exponential retry backoff.
    Returns count of successfully published events in this sweep.
    """
    now = time.time()
    cursor = (
        outbox_coll.find({"status": "PENDING", "next_attempt_at": {"$lte": now}})
        .sort("created_at", 1)
        .limit(batch_size)
    )
    published_count = 0
    async for doc in cursor:
        event_id = doc["event_id"]
        try:
            await bus.publish(doc["topic"], doc["key"], doc["event"])
            await outbox_coll.update_one(
                {"event_id": event_id, "status": "PENDING"},
                {
                    "$set": {
                        "status": "PUBLISHED",
                        "published_at": utc_iso_now(),
                        "last_error": None,
                    }
                },
            )
            published_count += 1
        except Exception as exc:
            attempts = int(doc.get("attempts", 0)) + 1
            delay = min(max_backoff_sec, 0.25 * (2 ** min(attempts, 6)))
            await outbox_coll.update_one(
                {"event_id": event_id, "status": "PENDING"},
                {
                    "$set": {
                        "attempts": attempts,
                        "next_attempt_at": time.time() + delay,
                        "last_error": type(exc).__name__,
                    }
                },
            )
            if logger is not None:
                logger.warning(
                    f"Outbox publish failed for event {event_id} (attempt {attempts}); "
                    f"retrying in {delay:.2f}s ({type(exc).__name__})"
                )
    return published_count


async def run_outbox_relay_loop(
    outbox_coll: Any,
    bus: EventBus,
    *,
    stop_event: asyncio.Event,
    wakeup_event: asyncio.Event,
    poll_interval_sec: float = 0.25,
    max_backoff_sec: float = 10.0,
    logger: Any = None,
) -> None:
    """Background outbox relay loop combining fast wakeups with periodic retry sweeps."""
    while not stop_event.is_set():
        try:
            await flush_outbox_once(
                outbox_coll,
                bus,
                max_backoff_sec=max_backoff_sec,
                logger=logger,
            )
        except Exception as exc:
            if logger is not None:
                logger.error(f"Outbox relay sweep error: {type(exc).__name__}")

        wakeup_event.clear()
        stop_task = asyncio.create_task(stop_event.wait())
        wake_task = asyncio.create_task(wakeup_event.wait())
        try:
            _done, pending = await asyncio.wait(
                {stop_task, wake_task},
                timeout=poll_interval_sec,
                return_when=asyncio.FIRST_COMPLETED,
            )
            for t in pending:
                t.cancel()
            await asyncio.gather(*pending, return_exceptions=True)
        except Exception:
            stop_task.cancel()
            wake_task.cancel()
            await asyncio.gather(stop_task, wake_task, return_exceptions=True)
