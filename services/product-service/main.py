import asyncio
import contextlib
import json
import os
from contextlib import asynccontextmanager
from typing import Any

from fastapi import Depends, FastAPI, HTTPException, Request
from fastapi.encoders import jsonable_encoder
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from motor.motor_asyncio import AsyncIOMotorClient
from pydantic import BaseModel, ConfigDict, Field
from pymongo import ReturnDocument
from pymongo.errors import DuplicateKeyError

from shared.internal_auth import require_internal_auth
from shared.log_utils import configure_logging
from shared.mongo_utils import check_mongo_ready, retry_mongo_startup
from shared.saga_events import (
    DEFAULT_ORDERS_TOPIC,
    KafkaEventBus,
    make_saga_event,
    queue_outbox_event,
    run_outbox_relay_loop,
)
from shared.security_config import get_mongo_uri

MONGO_URI = get_mongo_uri()
DOCS_ENABLED = os.getenv("DOCS_ENABLED", "false").strip().lower() == "true"
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092").strip()
KAFKA_ORDERS_TOPIC = os.getenv("KAFKA_ORDERS_TOPIC", DEFAULT_ORDERS_TOPIC).strip()
SAGA_WORKERS_ENABLED = os.getenv("SAGA_WORKERS_ENABLED", "false").strip().lower() == "true"
SAGA_OUTBOX_POLL_INTERVAL_SEC = float(os.getenv("SAGA_OUTBOX_POLL_INTERVAL_SEC", "0.25"))
SAGA_OUTBOX_MAX_BACKOFF_SEC = float(os.getenv("SAGA_OUTBOX_MAX_BACKOFF_SEC", "10.0"))

logger = configure_logging("product-service")

client = AsyncIOMotorClient(MONGO_URI)
db = client.get_default_database()
products_collection = db["products"]


class ProductCreate(BaseModel):
    model_config = ConfigDict(extra="forbid")
    name: str = Field(min_length=1, max_length=120)
    stock: int = Field(default=50, ge=0, le=1_000_000)


class ProductStockUpdate(BaseModel):
    model_config = ConfigDict(extra="forbid")
    stock: int = Field(ge=0, le=1_000_000)


async def handle_product_saga_event(
    event: dict[str, Any],
    *,
    products_coll: Any,
    reservations_coll: Any,
    counters_coll: Any,
    processed_coll: Any,
    outbox_coll: Any,
    outbox_wakeup: asyncio.Event | None = None,
) -> dict[str, Any] | None:
    """
    Idempotently handle Order/Inventory Saga events for product-service.

    - `order.created`: atomically decrements catalog stock (`stock >= qty`), mints a monotonic
      `fence_token`, records reservation state, and queues `inventory.reserved` or
      `inventory.rejected` in the transactional outbox.
    - `inventory.release_requested`: atomically compensates only if `status == "RESERVED"` and the
      fencing token matches, preventing stale-worker preemption races or double refunds.
    - `payment.succeeded`: finalizes active reservation as `CONSUMED` and deducts `reserved`.
    """
    event_id = str(event.get("event_id") or "")
    event_type = str(event.get("event_type") or "")
    if event_type not in {"order.created", "inventory.release_requested", "payment.succeeded"}:
        return None

    if event_id:
        try:
            await processed_coll.insert_one({"event_id": event_id, "event_type": event_type})
        except DuplicateKeyError:
            return None

    order_id = int(event["order_id"])
    user_id = str(event.get("user_id") or "")
    tier = str(event.get("tier") or "free")
    request_id = event.get("request_id")
    traceparent = event.get("traceparent")
    payload = event.get("payload") or {}

    if event_type == "order.created":
        item = str(payload.get("item") or "")
        qty = max(1, int(payload.get("quantity", 1)))
        catalog_item = await products_coll.find_one({"name": item})
        tracked = catalog_item is not None

        if tracked:
            updated = await products_coll.find_one_and_update(
                {"name": item, "stock": {"$gte": qty}},
                {"$inc": {"stock": -qty, "reserved": qty}},
                return_document=ReturnDocument.AFTER,
            )
            if updated is None:
                rej_event = make_saga_event(
                    "inventory.rejected",
                    order_id=order_id,
                    user_id=user_id,
                    tier=tier,
                    request_id=request_id,
                    traceparent=traceparent,
                    payload={"item": item, "quantity": qty, "reason": "out_of_stock"},
                )
                await queue_outbox_event(outbox_coll, rej_event, topic=KAFKA_ORDERS_TOPIC)
                if outbox_wakeup is not None:
                    outbox_wakeup.set()
                return rej_event

        counter_doc = await counters_coll.find_one_and_update(
            {"_id": "inventory_fence"},
            {"$inc": {"seq": 1}},
            upsert=True,
            return_document=ReturnDocument.AFTER,
        )
        fence_token = int(counter_doc["seq"])

        await reservations_coll.update_one(
            {"order_id": order_id},
            {
                "$set": {
                    "order_id": order_id,
                    "item": item,
                    "quantity": qty,
                    "fence_token": fence_token,
                    "tracked": tracked,
                    "status": "RESERVED",
                }
            },
            upsert=True,
        )
        res_event = make_saga_event(
            "inventory.reserved",
            order_id=order_id,
            user_id=user_id,
            tier=tier,
            fence_token=fence_token,
            request_id=request_id,
            traceparent=traceparent,
            payload={
                "item": item,
                "quantity": qty,
                "tracked": tracked,
                "simulate_payment_failures": int(payload.get("simulate_payment_failures", 0)),
            },
        )
        await queue_outbox_event(outbox_coll, res_event, topic=KAFKA_ORDERS_TOPIC)
        if outbox_wakeup is not None:
            outbox_wakeup.set()
        return res_event

    if event_type == "inventory.release_requested":
        fence_token = event.get("fence_token")
        query: dict[str, Any] = {"order_id": order_id, "status": "RESERVED"}
        if fence_token is not None:
            query["fence_token"] = int(fence_token)

        released_res = await reservations_coll.find_one_and_update(
            query,
            {"$set": {"status": "RELEASED"}},
            return_document=ReturnDocument.AFTER,
        )
        if released_res is None:
            return None

        if released_res.get("tracked"):
            await products_coll.update_one(
                {"name": released_res["item"]},
                {
                    "$inc": {
                        "stock": int(released_res["quantity"]),
                        "reserved": -int(released_res["quantity"]),
                    }
                },
            )

        rel_event = make_saga_event(
            "inventory.released",
            order_id=order_id,
            user_id=user_id,
            tier=tier,
            fence_token=int(released_res["fence_token"]),
            request_id=request_id,
            traceparent=traceparent,
            payload={
                "item": released_res["item"],
                "quantity": int(released_res["quantity"]),
                "reason": payload.get("reason", "reservation_expired"),
            },
        )
        await queue_outbox_event(outbox_coll, rel_event, topic=KAFKA_ORDERS_TOPIC)
        if outbox_wakeup is not None:
            outbox_wakeup.set()
        return rel_event

    if event_type == "payment.succeeded":
        fence_token = event.get("fence_token")
        query = {"order_id": order_id, "status": "RESERVED"}
        if fence_token is not None:
            query["fence_token"] = int(fence_token)
        consumed_res = await reservations_coll.find_one_and_update(
            query,
            {"$set": {"status": "CONSUMED"}},
            return_document=ReturnDocument.AFTER,
        )
        if consumed_res is not None and consumed_res.get("tracked"):
            await products_coll.update_one(
                {"name": consumed_res["item"], "reserved": {"$gte": int(consumed_res["quantity"])}},
                {"$inc": {"reserved": -int(consumed_res["quantity"])}},
            )
    return None


def create_app(
    *,
    mongo_db: Any = None,
    docs_enabled: bool | None = None,
    seed_on_startup: bool = True,
    event_bus_override: Any = None,
    run_saga_workers: bool | None = None,
) -> FastAPI:
    """Create a configured product-service FastAPI app with inventory Saga & outbox support."""
    owns_client = mongo_db is None
    active_db = db if owns_client else mongo_db
    active_products = products_collection if owns_client else active_db["products"]
    active_reservations = active_db["reservations"]
    active_counters = active_db["counters"]
    active_processed = active_db["processed_events"]
    active_outbox = active_db["outbox"]
    active_docs = DOCS_ENABLED if docs_enabled is None else docs_enabled
    workers_enabled = SAGA_WORKERS_ENABLED if run_saga_workers is None else run_saga_workers

    stop_event = asyncio.Event()
    outbox_wakeup = asyncio.Event()

    async def _seed_initial_products() -> None:
        await active_processed.create_index("event_id", unique=True)
        await active_reservations.create_index("order_id", unique=True)
        await active_outbox.create_index("event_id", unique=True)

        count = await active_products.count_documents({})
        if count == 0:
            await active_products.insert_many(
                [
                    {"name": "Laptop", "stock": 50, "reserved": 0},
                    {"name": "Phone", "stock": 50, "reserved": 0},
                ]
            )
        else:
            # Backfill legacy seeded items that lack explicit stock counts
            await active_products.update_many(
                {"stock": {"$exists": False}},
                {"$set": {"stock": 50, "reserved": 0}},
            )

    async def _consume_kafka_loop() -> None:
        from aiokafka import AIOKafkaConsumer

        consumer = AIOKafkaConsumer(
            KAFKA_ORDERS_TOPIC,
            bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
            group_id="product-service-inventory",
            auto_offset_reset="earliest",
            value_deserializer=lambda b: json.loads(b.decode("utf-8")),
        )
        while not stop_event.is_set():
            try:
                await consumer.start()
                break
            except Exception as exc:
                logger.warning(f"Kafka consumer connect retry: {type(exc).__name__}")
                await asyncio.sleep(1.0)
        try:
            async for msg in consumer:
                if stop_event.is_set():
                    break
                if isinstance(msg.value, dict):
                    await handle_product_saga_event(
                        msg.value,
                        products_coll=active_products,
                        reservations_coll=active_reservations,
                        counters_coll=active_counters,
                        processed_coll=active_processed,
                        outbox_coll=active_outbox,
                        outbox_wakeup=outbox_wakeup,
                    )
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.error(f"Product Kafka consumer error: {type(exc).__name__}")
        finally:
            with contextlib.suppress(Exception):
                await consumer.stop()

    @asynccontextmanager
    async def lifespan(app_inst: FastAPI):
        if seed_on_startup:
            await retry_mongo_startup(_seed_initial_products, service_name="product-service")

        active_bus = event_bus_override
        owns_bus = active_bus is None and workers_enabled
        bg_tasks: list[asyncio.Task[Any]] = []

        if owns_bus:
            bus = KafkaEventBus(KAFKA_BOOTSTRAP_SERVERS)
            with contextlib.suppress(Exception):
                await bus.start()
            active_bus = bus

        if active_bus is not None:
            bg_tasks.append(
                asyncio.create_task(
                    run_outbox_relay_loop(
                        active_outbox,
                        active_bus,
                        stop_event=stop_event,
                        wakeup_event=outbox_wakeup,
                        poll_interval_sec=SAGA_OUTBOX_POLL_INTERVAL_SEC,
                        max_backoff_sec=SAGA_OUTBOX_MAX_BACKOFF_SEC,
                        logger=logger,
                    )
                )
            )
        if workers_enabled and event_bus_override is None:
            bg_tasks.append(asyncio.create_task(_consume_kafka_loop()))

        app_inst.state.outbox_wakeup = outbox_wakeup
        app_inst.state.active_bus = active_bus

        try:
            yield
        finally:
            stop_event.set()
            outbox_wakeup.set()
            for task in bg_tasks:
                task.cancel()
            await asyncio.gather(*bg_tasks, return_exceptions=True)
            if owns_bus and active_bus is not None:
                with contextlib.suppress(Exception):
                    await active_bus.stop()
            if owns_client:
                client.close()

    app_inst = FastAPI(
        docs_url="/docs" if active_docs else None,
        redoc_url="/redoc" if active_docs else None,
        openapi_url="/openapi.json" if active_docs else None,
        lifespan=lifespan,
    )

    @app_inst.exception_handler(RequestValidationError)
    async def validation_exception_handler(_request: Request, exc: RequestValidationError):
        sanitized = [{k: v for k, v in err.items() if k != "input"} for err in exc.errors()]
        return JSONResponse(status_code=422, content={"detail": jsonable_encoder(sanitized)})

    @app_inst.get("/health")
    @app_inst.get("/health/live")
    async def health():
        return {"status": "ok", "service": "product-service"}

    @app_inst.get("/health/ready")
    async def health_ready():
        if owns_client:
            mongo_ok = await check_mongo_ready(client)
        else:
            try:
                await active_db.command("ping")
                mongo_ok = True
            except Exception:
                mongo_ok = False
        if not mongo_ok:
            return JSONResponse(
                status_code=503,
                content={
                    "status": "not_ready",
                    "service": "product-service",
                    "mongodb": "unavailable",
                },
            )
        return {"status": "ready", "service": "product-service", "mongodb": "ok"}

    @app_inst.get("/")
    async def get_products(_internal=Depends(require_internal_auth)):
        cursor = active_products.find({}, {"_id": 0, "name": 1, "stock": 1, "reserved": 1})
        products_list: list[str] = []
        inventory: list[dict[str, Any]] = []
        async for document in cursor:
            products_list.append(document["name"])
            inventory.append(
                {
                    "name": document["name"],
                    "stock": int(document.get("stock", 0)),
                    "reserved": int(document.get("reserved", 0)),
                }
            )

        return {
            "service": "Product Service",
            "products": products_list,
            "inventory": inventory,
        }

    @app_inst.post("/")
    async def create_product(product: ProductCreate, _internal=Depends(require_internal_auth)):
        existing_product = await active_products.find_one({"name": product.name})
        if existing_product:
            raise HTTPException(status_code=400, detail="Product already exists")

        await active_products.insert_one(
            {"name": product.name, "stock": product.stock, "reserved": 0}
        )
        return {
            "message": "Product created successfully",
            "name": product.name,
            "stock": product.stock,
        }

    @app_inst.put("/{product_name}")
    async def update_product_stock(
        product_name: str,
        body: ProductStockUpdate,
        _internal=Depends(require_internal_auth),
    ):
        updated = await active_products.find_one_and_update(
            {"name": product_name},
            {"$set": {"stock": body.stock}},
            return_document=ReturnDocument.AFTER,
        )
        if not updated:
            raise HTTPException(status_code=404, detail="Product not found")
        return {
            "message": "Product stock updated",
            "name": updated["name"],
            "stock": int(updated.get("stock", 0)),
            "reserved": int(updated.get("reserved", 0)),
        }

    return app_inst


app = create_app()
