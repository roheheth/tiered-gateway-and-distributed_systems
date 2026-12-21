"""Celery priority workers for idempotent payment execution and delayed reservation expiry."""

from __future__ import annotations

import asyncio
import os
import sys
from typing import Any

from celery import Celery
from kombu import Queue
from pymongo import MongoClient, ReturnDocument
from pymongo.errors import DuplicateKeyError

from shared.log_utils import configure_logging
from shared.saga_events import (
    DEFAULT_ORDERS_TOPIC,
    build_outbox_document,
    make_saga_event,
    queue_outbox_event,
    utc_iso_now,
)

CELERY_BROKER_URL = os.getenv("CELERY_BROKER_URL", "memory://").strip() or "memory://"
CELERY_RESULT_BACKEND = (
    os.getenv("CELERY_RESULT_BACKEND", "cache+memory://").strip() or "cache+memory://"
)
KAFKA_ORDERS_TOPIC = os.getenv("KAFKA_ORDERS_TOPIC", DEFAULT_ORDERS_TOPIC).strip()
CELERY_PAYMENT_MAX_RETRIES = int(os.getenv("CELERY_PAYMENT_MAX_RETRIES", "3"))
CELERY_WORKER_CONCURRENCY = int(os.getenv("CELERY_WORKER_CONCURRENCY", "2"))

logger = configure_logging("order-worker")

celery_app = Celery(
    "order_saga",
    broker=CELERY_BROKER_URL,
    backend=CELERY_RESULT_BACKEND,
)
celery_app.conf.update(
    task_serializer="json",
    result_serializer="json",
    accept_content=["json"],
    task_acks_late=True,
    task_reject_on_worker_lost=True,
    worker_prefetch_multiplier=1,
    broker_connection_retry_on_startup=True,
    task_default_queue="orders.standard",
    task_queues=(
        Queue("orders.priority", routing_key="orders.priority"),
        Queue("orders.standard", routing_key="orders.standard"),
    ),
)


class TransientPaymentError(RuntimeError):
    """Transient payment gateway error triggering bounded Celery exponential retries."""


async def execute_payment_step(
    *,
    order_id: int,
    user_id: str,
    tier: str,
    fence_token: int,
    item: str,
    quantity: int,
    attempt: int,
    simulate_failures: int,
    orders_coll: Any,
    payments_coll: Any,
    outbox_coll: Any,
    outbox_wakeup: asyncio.Event | None = None,
) -> dict[str, Any]:
    """
    Idempotent async payment step shared by Celery workers & unit/chaos tests.

    Guarantees:
    1. Rejects stale execution if order is already settled (`PAID`/`EXPIRED`) or `fence_token`
       no longer matches the active reservation.
    2. Enforces unique payment charge ledger (`order_id`) -> 0 double-charges on retries/replays.
    3. Raises `TransientPaymentError` while `attempt <= simulate_failures` (bounded retries),
       publishing `payment.failed` when retries exhaust or `payment.succeeded` on capture.
    """
    order_doc = await orders_coll.find_one({"order_id": int(order_id)})
    if not order_doc:
        return {"status": "missing_order", "charged": False}

    active_fence = order_doc.get("fence_token")
    current_state = order_doc.get("saga_status")
    if current_state in {"PAID", "EXPIRED", "CANCELLED_OUT_OF_STOCK"} or (
        active_fence is not None and int(active_fence) != int(fence_token)
    ):
        return {"status": "stale_fence_aborted", "charged": False}

    await orders_coll.update_one(
        {"order_id": int(order_id)},
        {"$set": {"payment_attempts": int(attempt)}},
    )

    if attempt <= simulate_failures:
        if attempt <= CELERY_PAYMENT_MAX_RETRIES:
            raise TransientPaymentError(
                f"Simulated transient payment failure (attempt {attempt}/{simulate_failures})"
            )
        fail_ev = make_saga_event(
            "payment.failed",
            order_id=int(order_id),
            user_id=user_id,
            tier=tier,
            fence_token=int(fence_token),
            payload={"item": item, "quantity": int(quantity), "attempts": attempt},
        )
        await queue_outbox_event(outbox_coll, fail_ev, topic=KAFKA_ORDERS_TOPIC)
        rel_ev = make_saga_event(
            "inventory.release_requested",
            order_id=int(order_id),
            user_id=user_id,
            tier=tier,
            fence_token=int(fence_token),
            payload={"item": item, "quantity": int(quantity), "reason": "payment_failed"},
        )
        await queue_outbox_event(outbox_coll, rel_ev, topic=KAFKA_ORDERS_TOPIC)
        if outbox_wakeup is not None:
            outbox_wakeup.set()
        return {"status": "failed", "charged": False}

    # Idempotent charge ledger: unique index on order_id prevents double charges on duplicate workers
    try:
        await payments_coll.insert_one(
            {
                "order_id": int(order_id),
                "user_id": user_id,
                "fence_token": int(fence_token),
                "tier": tier,
                "status": "CHARGED",
                "charged_at": utc_iso_now(),
            }
        )
    except DuplicateKeyError:
        return {"status": "already_charged_idempotent", "charged": False}

    paid_ev = make_saga_event(
        "payment.succeeded",
        order_id=int(order_id),
        user_id=user_id,
        tier=tier,
        fence_token=int(fence_token),
        payload={"item": item, "quantity": int(quantity), "attempts": attempt},
    )
    await queue_outbox_event(outbox_coll, paid_ev, topic=KAFKA_ORDERS_TOPIC)
    if outbox_wakeup is not None:
        outbox_wakeup.set()
    return {"status": "charged", "charged": True}


async def execute_expiry_step(
    *,
    order_id: int,
    user_id: str,
    tier: str,
    fence_token: int,
    item: str,
    quantity: int,
    orders_coll: Any,
    outbox_coll: Any,
    outbox_wakeup: asyncio.Event | None = None,
) -> dict[str, Any]:
    """
    Compensating timeout check: if order is still unsettled (`PENDING`/`RESERVED`) for the given
    `fence_token`, flip atomically to `EXPIRED` and queue `inventory.release_requested`.
    """
    expired_doc = await orders_coll.find_one_and_update(
        {
            "order_id": int(order_id),
            "fence_token": int(fence_token),
            "saga_status": {"$in": ["PENDING", "RESERVED"]},
        },
        {"$set": {"saga_status": "EXPIRED", "payment_status": "EXPIRED"}},
        return_document=ReturnDocument.AFTER,
    )
    if expired_doc is None:
        return {"status": "skipped_already_settled"}

    rel_ev = make_saga_event(
        "inventory.release_requested",
        order_id=int(order_id),
        user_id=user_id,
        tier=tier,
        fence_token=int(fence_token),
        payload={"item": item, "quantity": int(quantity), "reason": "reservation_expired"},
    )
    await queue_outbox_event(outbox_coll, rel_ev, topic=KAFKA_ORDERS_TOPIC)
    if outbox_wakeup is not None:
        outbox_wakeup.set()
    return {"status": "release_requested"}


def _sync_db_collections() -> tuple[MongoClient[Any], Any, Any, Any]:
    from shared.security_config import get_mongo_uri

    client: MongoClient[Any] = MongoClient(get_mongo_uri())
    db = client.get_default_database()
    db["payments"].create_index("order_id", unique=True)
    db["outbox"].create_index("event_id", unique=True)
    return client, db["orders"], db["payments"], db["outbox"]


@celery_app.task(
    bind=True,
    name="order_saga.process_order_payment",
    autoretry_for=(TransientPaymentError,),
    retry_backoff=True,
    retry_backoff_max=15,
    max_retries=CELERY_PAYMENT_MAX_RETRIES,
)
def process_order_payment(
    self: Any,
    *,
    order_id: int,
    user_id: str,
    tier: str,
    fence_token: int,
    item: str,
    quantity: int,
    simulate_failures: int = 0,
) -> dict[str, Any]:
    """Celery task executing idempotent payment settlement with exponential retry backoff."""
    attempt = int(getattr(self.request, "retries", 0)) + 1
    client, orders_coll, payments_coll, outbox_coll = _sync_db_collections()
    try:
        order_doc = orders_coll.find_one({"order_id": int(order_id)})
        if not order_doc:
            return {"status": "missing_order", "charged": False}

        active_fence = order_doc.get("fence_token")
        current_state = order_doc.get("saga_status")
        if current_state in {"PAID", "EXPIRED", "CANCELLED_OUT_OF_STOCK"} or (
            active_fence is not None and int(active_fence) != int(fence_token)
        ):
            return {"status": "stale_fence_aborted", "charged": False}

        orders_coll.update_one({"order_id": int(order_id)}, {"$set": {"payment_attempts": attempt}})
        if attempt <= simulate_failures:
            if attempt <= CELERY_PAYMENT_MAX_RETRIES:
                raise TransientPaymentError(
                    f"Simulated transient failure (attempt {attempt}/{simulate_failures})"
                )
            fail_ev = make_saga_event(
                "payment.failed",
                order_id=int(order_id),
                user_id=user_id,
                tier=tier,
                fence_token=int(fence_token),
                payload={"item": item, "quantity": int(quantity), "attempts": attempt},
            )
            rel_ev = make_saga_event(
                "inventory.release_requested",
                order_id=int(order_id),
                user_id=user_id,
                tier=tier,
                fence_token=int(fence_token),
                payload={"item": item, "quantity": int(quantity), "reason": "payment_failed"},
            )
            outbox_coll.insert_one(build_outbox_document(fail_ev, topic=KAFKA_ORDERS_TOPIC))
            outbox_coll.insert_one(build_outbox_document(rel_ev, topic=KAFKA_ORDERS_TOPIC))
            return {"status": "failed", "charged": False}

        try:
            payments_coll.insert_one(
                {
                    "order_id": int(order_id),
                    "user_id": user_id,
                    "fence_token": int(fence_token),
                    "tier": tier,
                    "status": "CHARGED",
                    "charged_at": utc_iso_now(),
                }
            )
        except DuplicateKeyError:
            return {"status": "already_charged_idempotent", "charged": False}

        paid_ev = make_saga_event(
            "payment.succeeded",
            order_id=int(order_id),
            user_id=user_id,
            tier=tier,
            fence_token=int(fence_token),
            payload={"item": item, "quantity": int(quantity), "attempts": attempt},
        )
        outbox_coll.insert_one(build_outbox_document(paid_ev, topic=KAFKA_ORDERS_TOPIC))
        return {"status": "charged", "charged": True}
    finally:
        client.close()


@celery_app.task(name="order_saga.expire_unpaid_reservation")
def expire_unpaid_reservation(
    *,
    order_id: int,
    user_id: str,
    tier: str,
    fence_token: int,
    item: str,
    quantity: int,
) -> dict[str, Any]:
    """Delayed compensating task releasing un-settled inventory reservations."""
    client, orders_coll, _payments_coll, outbox_coll = _sync_db_collections()
    try:
        expired_doc = orders_coll.find_one_and_update(
            {
                "order_id": int(order_id),
                "fence_token": int(fence_token),
                "saga_status": {"$in": ["PENDING", "RESERVED"]},
            },
            {"$set": {"saga_status": "EXPIRED", "payment_status": "EXPIRED"}},
            return_document=ReturnDocument.AFTER,
        )
        if expired_doc is None:
            return {"status": "skipped_already_settled"}

        rel_ev = make_saga_event(
            "inventory.release_requested",
            order_id=int(order_id),
            user_id=user_id,
            tier=tier,
            fence_token=int(fence_token),
            payload={"item": item, "quantity": int(quantity), "reason": "reservation_expired"},
        )
        outbox_coll.insert_one(build_outbox_document(rel_ev, topic=KAFKA_ORDERS_TOPIC))
        return {"status": "release_requested"}
    finally:
        client.close()


def main() -> None:
    worker_args = [
        "worker",
        "-Q",
        "orders.priority,orders.standard",
        "-c",
        str(max(1, CELERY_WORKER_CONCURRENCY)),
        "--loglevel=INFO",
    ]
    sys.exit(celery_app.worker_main(argv=worker_args))


if __name__ == "__main__":
    main()
