"""Offline unit & chaos fault-injection tests for Order/Inventory/Payment Saga & Outbox."""

from __future__ import annotations

import asyncio
import importlib.util
import sys
from pathlib import Path
from typing import Any

import httpx
import pytest
from asgi_lifespan import LifespanManager

from shared.internal_auth import INTERNAL_AUTH_SECRET
from shared.saga_events import (
    DEFAULT_ORDERS_TOPIC,
    InMemoryEventBus,
    flush_outbox_once,
    make_saga_event,
    queue_for_tier,
)
from tests.helpers.fake_mongo import FakeAsyncMongoDB

pytestmark = pytest.mark.unit

ROOT = Path(__file__).resolve().parent.parent.parent


def _load_mod(name: str, rel_dir: str, filename: str = "main.py") -> Any:
    full_dir = str(ROOT / rel_dir)
    if full_dir not in sys.path:
        sys.path.insert(0, full_dir)
    if name in sys.modules:
        return sys.modules[name]
    spec = importlib.util.spec_from_file_location(name, ROOT / rel_dir / filename)
    assert spec and spec.loader
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


def _internal_headers(user_id: str, role: str) -> dict[str, str]:
    return {
        "X-Internal-Auth": INTERNAL_AUTH_SECRET,
        "X-User-Id": user_id,
        "X-User-Role": role,
    }


async def test_saga_happy_path_priority_queues_and_atomic_inventory():
    prod_mod = _load_mod("unit_product_main", "services/product-service")
    celery_mod = _load_mod("celery_worker", "services/order-service", "celery_worker.py")
    order_mod = _load_mod("unit_order_main", "services/order-service")

    prod_db = FakeAsyncMongoDB()
    order_db = FakeAsyncMongoDB()
    bus = InMemoryEventBus()
    dispatched_tasks: list[dict[str, Any]] = []

    async def _wire_product_event(ev: dict[str, Any]) -> None:
        await prod_mod.handle_product_saga_event(
            ev,
            products_coll=prod_db["products"],
            reservations_coll=prod_db["reservations"],
            counters_coll=prod_db["counters"],
            processed_coll=prod_db["processed_events"],
            outbox_coll=prod_db["outbox"],
        )

    async def _wire_order_event(ev: dict[str, Any]) -> None:
        await order_mod.handle_order_saga_event(
            ev,
            orders_coll=order_db["orders"],
            processed_coll=order_db["processed_events"],
            task_dispatcher=_fake_celery_dispatch,
        )

    async def _fake_celery_dispatch(spec: dict[str, Any]) -> None:
        spec = {**spec, "queue": queue_for_tier(spec["tier"])}
        dispatched_tasks.append(spec)
        await celery_mod.execute_payment_step(
            order_id=spec["order_id"],
            user_id=spec["user_id"],
            tier=spec["tier"],
            fence_token=spec["fence_token"],
            item=spec["item"],
            quantity=spec["quantity"],
            attempt=1,
            simulate_failures=spec["simulate_payment_failures"],
            orders_coll=order_db["orders"],
            payments_coll=order_db["payments"],
            outbox_coll=order_db["outbox"],
        )

    bus.subscribe(DEFAULT_ORDERS_TOPIC, _wire_product_event)
    bus.subscribe(DEFAULT_ORDERS_TOPIC, _wire_order_event)

    prod_app = prod_mod.create_app(mongo_db=prod_db, event_bus_override=bus, run_saga_workers=False)
    order_app = order_mod.create_app(
        mongo_db=order_db,
        event_bus_override=bus,
        task_dispatcher_override=_fake_celery_dispatch,
        run_saga_workers=False,
    )

    async with (
        LifespanManager(prod_app),
        LifespanManager(order_app),
        httpx.AsyncClient(
            transport=httpx.ASGITransport(app=order_app), base_url="http://orders"
        ) as oc,
        httpx.AsyncClient(
            transport=httpx.ASGITransport(app=prod_app), base_url="http://products"
        ) as pc,
    ):
        # Premium user buys 3 Laptops -> routed to orders.priority queue
        r = await oc.post(
            "/",
            json={"order_id": 5001, "item": "Laptop", "quantity": 3},
            headers=_internal_headers("prem-u-1", "premium"),
        )
        assert r.status_code == 200
        assert r.json()["saga_status"] == "PENDING"

        # Drain outbox rounds across services until quiescent
        for _ in range(4):
            await flush_outbox_once(order_db["outbox"], bus)
            await flush_outbox_once(prod_db["outbox"], bus)

        r_state = await oc.get("/5001", headers=_internal_headers("prem-u-1", "premium"))
        assert r_state.status_code == 200
        assert r_state.json()["saga_status"] == "PAID"
        assert r_state.json()["payment_status"] == "CHARGED"
        assert r_state.json()["fence_token"] == 1

        r_events = await oc.get("/5001/events", headers=_internal_headers("prem-u-1", "premium"))
        event_types = [e["event_type"] for e in r_events.json()["events"]]
        assert event_types == ["order.created", "inventory.reserved", "payment.succeeded"]

        assert dispatched_tasks[0]["queue"] == "orders.priority"

        # Verify Laptop stock went 50 -> 47 and reserved returned to 0 after CONSUMED
        r_inv = await pc.get("/", headers={"X-Internal-Auth": INTERNAL_AUTH_SECRET})
        laptop = next(x for x in r_inv.json()["inventory"] if x["name"] == "Laptop")
        assert laptop["stock"] == 47
        assert laptop["reserved"] == 0


async def test_saga_outbox_resilience_and_concurrent_zero_over_allocation():
    prod_mod = _load_mod("unit_product_main", "services/product-service")
    celery_mod = _load_mod("celery_worker", "services/order-service", "celery_worker.py")
    order_mod = _load_mod("unit_order_main", "services/order-service")

    prod_db = FakeAsyncMongoDB()
    order_db = FakeAsyncMongoDB()

    class _FlakyBus(InMemoryEventBus):
        def __init__(self) -> None:
            super().__init__()
            self.fail_publishes = 0

        async def publish(self, topic: str, key: str, event: dict[str, Any]) -> None:
            if self.fail_publishes > 0:
                self.fail_publishes -= 1
                raise ConnectionError("Kafka broker temporarily unreachable")
            await super().publish(topic, key, event)

    bus = _FlakyBus()

    async def _wire_prod(ev: dict[str, Any]) -> None:
        await prod_mod.handle_product_saga_event(
            ev,
            products_coll=prod_db["products"],
            reservations_coll=prod_db["reservations"],
            counters_coll=prod_db["counters"],
            processed_coll=prod_db["processed_events"],
            outbox_coll=prod_db["outbox"],
        )

    async def _wire_ord(ev: dict[str, Any]) -> None:
        await order_mod.handle_order_saga_event(
            ev,
            orders_coll=order_db["orders"],
            processed_coll=order_db["processed_events"],
            task_dispatcher=_dispatch,
        )

    async def _dispatch(spec: dict[str, Any]) -> None:
        await celery_mod.execute_payment_step(
            order_id=spec["order_id"],
            user_id=spec["user_id"],
            tier=spec["tier"],
            fence_token=spec["fence_token"],
            item=spec["item"],
            quantity=spec["quantity"],
            attempt=1,
            simulate_failures=0,
            orders_coll=order_db["orders"],
            payments_coll=order_db["payments"],
            outbox_coll=order_db["outbox"],
        )

    bus.subscribe(DEFAULT_ORDERS_TOPIC, _wire_prod)
    bus.subscribe(DEFAULT_ORDERS_TOPIC, _wire_ord)

    prod_app = prod_mod.create_app(
        mongo_db=prod_db, event_bus_override=None, run_saga_workers=False
    )
    order_app = order_mod.create_app(
        mongo_db=order_db, event_bus_override=None, run_saga_workers=False
    )

    async with (
        LifespanManager(prod_app),
        LifespanManager(order_app),
        httpx.AsyncClient(
            transport=httpx.ASGITransport(app=prod_app), base_url="http://products"
        ) as pc,
        httpx.AsyncClient(
            transport=httpx.ASGITransport(app=order_app), base_url="http://orders"
        ) as oc,
    ):
        # Set Laptop stock strictly to 5
        r_upd = await pc.put(
            "/Laptop", json={"stock": 5}, headers={"X-Internal-Auth": INTERNAL_AUTH_SECRET}
        )
        assert r_upd.status_code == 200

        # Simulate Kafka outage while 20 concurrent free users race for the 5 Laptops
        bus.fail_publishes = 20
        create_res = await asyncio.gather(
            *[
                oc.post(
                    "/",
                    json={"order_id": 6000 + i, "item": "Laptop", "quantity": 1},
                    headers=_internal_headers(f"race-u-{i}", "free"),
                )
                for i in range(20)
            ]
        )
        assert all(r.status_code == 200 for r in create_res)

        # Flush during outage: events remain PENDING in outbox safely (never dropped!)
        sent_during_outage = await flush_outbox_once(order_db["outbox"], bus)
        assert sent_during_outage == 0
        pending_count = await order_db["outbox"].count_documents({"status": "PENDING"})
        assert pending_count == 20

        # Bypass next_attempt_at backoff timestamp as broker recovers and flush all outbox queues
        await order_db["outbox"].update_many(
            {"status": "PENDING"}, {"$set": {"next_attempt_at": 0.0}}
        )
        bus.fail_publishes = 0
        for _ in range(6):
            await flush_outbox_once(order_db["outbox"], bus)
            await flush_outbox_once(prod_db["outbox"], bus)

        paid = await order_db["orders"].count_documents({"saga_status": "PAID"})
        rejected = await order_db["orders"].count_documents(
            {"saga_status": "CANCELLED_OUT_OF_STOCK"}
        )
        charges = await order_db["payments"].count_documents({})
        laptop_doc = await prod_db["products"].find_one({"name": "Laptop"})
        assert laptop_doc is not None
        assert paid == 5
        assert rejected == 15
        assert charges == 5
        assert laptop_doc["stock"] == 0
        assert laptop_doc["reserved"] == 0


async def test_fencing_compensation_and_chaos_fault_injection_invariants():
    """
    Fault-injection chaos suite verifying:
    - Expired reservation refunds inventory cleanly and blocks late stale payment (`stale_fence_aborted`)
    - Retry exhaustion rolls back inventory once (0 double refunds)
    - 150 injected duplicate/out-of-order deliveries preserve 0 over-allocations & 0 double charges
    """
    prod_mod = _load_mod("unit_product_main", "services/product-service")
    celery_mod = _load_mod("celery_worker", "services/order-service", "celery_worker.py")
    order_mod = _load_mod("unit_order_main", "services/order-service")

    prod_db = FakeAsyncMongoDB()
    order_db = FakeAsyncMongoDB()
    bus = InMemoryEventBus()

    prod_app = prod_mod.create_app(
        mongo_db=prod_db, event_bus_override=None, run_saga_workers=False
    )
    order_app = order_mod.create_app(
        mongo_db=order_db, event_bus_override=None, run_saga_workers=False
    )

    async def _wire_prod(ev: dict[str, Any]) -> None:
        await prod_mod.handle_product_saga_event(
            ev,
            products_coll=prod_db["products"],
            reservations_coll=prod_db["reservations"],
            counters_coll=prod_db["counters"],
            processed_coll=prod_db["processed_events"],
            outbox_coll=prod_db["outbox"],
        )

    async def _wire_ord(ev: dict[str, Any]) -> None:
        await order_mod.handle_order_saga_event(
            ev,
            orders_coll=order_db["orders"],
            processed_coll=order_db["processed_events"],
        )

    bus.subscribe(DEFAULT_ORDERS_TOPIC, _wire_prod)
    bus.subscribe(DEFAULT_ORDERS_TOPIC, _wire_ord)

    async with (
        LifespanManager(prod_app),
        LifespanManager(order_app),
        httpx.AsyncClient(
            transport=httpx.ASGITransport(app=order_app), base_url="http://orders"
        ) as oc,
    ):
        # 1. Timeout expiry preempts slow worker via fencing token
        await oc.post(
            "/",
            json={"order_id": 7001, "item": "Phone", "quantity": 4},
            headers=_internal_headers("fence-u", "free"),
        )
        await flush_outbox_once(order_db["outbox"], bus)
        await flush_outbox_once(prod_db["outbox"], bus)

        phone_mid = await prod_db["products"].find_one({"name": "Phone"})
        assert phone_mid is not None and phone_mid["stock"] == 46 and phone_mid["reserved"] == 4

        ord_7001 = await order_db["orders"].find_one({"order_id": 7001})
        assert ord_7001 is not None
        fence = int(ord_7001["fence_token"])

        # Expiry worker fires first -> triggers compensating inventory release
        exp_res = await celery_mod.execute_expiry_step(
            order_id=7001,
            user_id="fence-u",
            tier="free",
            fence_token=fence,
            item="Phone",
            quantity=4,
            orders_coll=order_db["orders"],
            outbox_coll=order_db["outbox"],
        )
        assert exp_res["status"] == "release_requested"
        await flush_outbox_once(order_db["outbox"], bus)
        await flush_outbox_once(prod_db["outbox"], bus)

        # Late/stalled payment worker arrives with old fence -> cleanly aborted!
        late_pay = await celery_mod.execute_payment_step(
            order_id=7001,
            user_id="fence-u",
            tier="free",
            fence_token=fence,
            item="Phone",
            quantity=4,
            attempt=1,
            simulate_failures=0,
            orders_coll=order_db["orders"],
            payments_coll=order_db["payments"],
            outbox_coll=order_db["outbox"],
        )
        assert late_pay == {"status": "stale_fence_aborted", "charged": False}

        # Duplicate release event injection -> 0 double refunds!
        dup_rel = make_saga_event(
            "inventory.release_requested",
            order_id=7001,
            user_id="fence-u",
            fence_token=fence,
            payload={"item": "Phone", "quantity": 4},
        )
        await _wire_prod(dup_rel)
        await flush_outbox_once(prod_db["outbox"], bus)

        phone_after = await prod_db["products"].find_one({"name": "Phone"})
        assert (
            phone_after is not None and phone_after["stock"] == 50 and phone_after["reserved"] == 0
        )

        # 2. Retry exhaustion rolls back inventory cleanly & duplicate payment calls stay idempotent
        await oc.post(
            "/",
            json={
                "order_id": 7002,
                "item": "Laptop",
                "quantity": 2,
                "simulate_payment_failures": 5,
            },
            headers=_internal_headers("retry-u", "premium"),
        )
        await flush_outbox_once(order_db["outbox"], bus)
        await flush_outbox_once(prod_db["outbox"], bus)
        ord_7002 = await order_db["orders"].find_one({"order_id": 7002})
        assert ord_7002 is not None
        f7002 = int(ord_7002["fence_token"])

        for attempt in range(1, celery_mod.CELERY_PAYMENT_MAX_RETRIES + 1):
            with pytest.raises(celery_mod.TransientPaymentError):
                await celery_mod.execute_payment_step(
                    order_id=7002,
                    user_id="retry-u",
                    tier="premium",
                    fence_token=f7002,
                    item="Laptop",
                    quantity=2,
                    attempt=attempt,
                    simulate_failures=5,
                    orders_coll=order_db["orders"],
                    payments_coll=order_db["payments"],
                    outbox_coll=order_db["outbox"],
                )
        final_fail = await celery_mod.execute_payment_step(
            order_id=7002,
            user_id="retry-u",
            tier="premium",
            fence_token=f7002,
            item="Laptop",
            quantity=2,
            attempt=celery_mod.CELERY_PAYMENT_MAX_RETRIES + 1,
            simulate_failures=5,
            orders_coll=order_db["orders"],
            payments_coll=order_db["payments"],
            outbox_coll=order_db["outbox"],
        )
        assert final_fail["status"] == "failed"
        for _ in range(3):
            await flush_outbox_once(order_db["outbox"], bus)
            await flush_outbox_once(prod_db["outbox"], bus)
        laptop_after = await prod_db["products"].find_one({"name": "Laptop"})
        assert (
            laptop_after is not None
            and laptop_after["stock"] == 50
            and laptop_after["reserved"] == 0
        )

        # 3. Chaos duplicate payment/event flood (150 injected duplicate deliveries on one settled order)
        await oc.post(
            "/",
            json={"order_id": 7003, "item": "Laptop", "quantity": 1},
            headers=_internal_headers("chaos-u", "premium"),
        )
        await flush_outbox_once(order_db["outbox"], bus)
        await flush_outbox_once(prod_db["outbox"], bus)
        ord_7003 = await order_db["orders"].find_one({"order_id": 7003})
        assert ord_7003 is not None
        f7003 = int(ord_7003["fence_token"])

        pay_res = await asyncio.gather(
            *[
                celery_mod.execute_payment_step(
                    order_id=7003,
                    user_id="chaos-u",
                    tier="premium",
                    fence_token=f7003,
                    item="Laptop",
                    quantity=1,
                    attempt=1,
                    simulate_failures=0,
                    orders_coll=order_db["orders"],
                    payments_coll=order_db["payments"],
                    outbox_coll=order_db["outbox"],
                )
                for _ in range(150)
            ]
        )
        assert sum(1 for p in pay_res if p["charged"]) == 1
        assert await order_db["payments"].count_documents({"order_id": 7003}) == 1
        await flush_outbox_once(order_db["outbox"], bus)

        # Duplicate event replays into product/order consumers (all ignored cleanly)
        replay_evs = [ev for _topic, _key, ev in bus.published if ev["order_id"] == 7003]
        for _ in range(10):
            for ev in replay_evs:
                await _wire_prod(ev)
                await _wire_ord(ev)

        laptop_final = await prod_db["products"].find_one({"name": "Laptop"})
        assert (
            laptop_final is not None
            and laptop_final["stock"] == 49
            and laptop_final["reserved"] == 0
        )
        assert queue_for_tier("free") == "orders.standard"
        assert queue_for_tier("admin") == "orders.priority"
