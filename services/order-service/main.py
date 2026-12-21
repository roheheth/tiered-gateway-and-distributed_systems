import asyncio
import contextlib
import json
import os
from collections.abc import Awaitable, Callable
from contextlib import asynccontextmanager
from typing import Any

from bson import ObjectId
from celery_worker import expire_unpaid_reservation, process_order_payment
from fastapi import Depends, FastAPI, HTTPException, Request, status
from fastapi.encoders import jsonable_encoder
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from motor.motor_asyncio import AsyncIOMotorClient
from pydantic import BaseModel, ConfigDict, Field
from pymongo.errors import DuplicateKeyError

from shared.internal_auth import require_internal_auth
from shared.log_utils import configure_logging
from shared.mongo_utils import check_mongo_ready, retry_mongo_startup
from shared.saga_events import (
    DEFAULT_ORDERS_TOPIC,
    KafkaEventBus,
    make_saga_event,
    queue_for_tier,
    queue_outbox_event,
    run_outbox_relay_loop,
    utc_iso_now,
)
from shared.security_config import get_mongo_uri

MONGO_URI = get_mongo_uri()
DOCS_ENABLED = os.getenv("DOCS_ENABLED", "false").strip().lower() == "true"
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092").strip()
KAFKA_ORDERS_TOPIC = os.getenv("KAFKA_ORDERS_TOPIC", DEFAULT_ORDERS_TOPIC).strip()
SAGA_WORKERS_ENABLED = os.getenv("SAGA_WORKERS_ENABLED", "false").strip().lower() == "true"
SAGA_OUTBOX_POLL_INTERVAL_SEC = float(os.getenv("SAGA_OUTBOX_POLL_INTERVAL_SEC", "0.25"))
SAGA_OUTBOX_MAX_BACKOFF_SEC = float(os.getenv("SAGA_OUTBOX_MAX_BACKOFF_SEC", "10.0"))
ORDER_RESERVATION_TTL_SEC = int(os.getenv("ORDER_RESERVATION_TTL_SEC", "60"))

logger = configure_logging("order-service")

client = AsyncIOMotorClient(MONGO_URI)
db = client.get_default_database()
orders_collection = db["orders"]

TaskDispatcher = Callable[[dict[str, Any]], Awaitable[None]]


class OrderCreate(BaseModel):
    model_config = ConfigDict(extra="forbid")
    order_id: int
    item: str | None = None
    quantity: int = Field(default=1, ge=1, le=100)
    simulate_payment_failures: int = Field(default=0, ge=0, le=5)


class OrderUpdate(BaseModel):
    model_config = ConfigDict(extra="forbid")
    item: str


def _get_caller_identity(request: Request) -> tuple[str, str]:
    user_id = request.headers.get("x-user-id", "").strip()
    user_role = request.headers.get("x-user-role", "").strip()
    if not user_id or not user_role:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Missing gateway identity headers",
        )
    return user_id, user_role


def _order_query(order_ref: str) -> dict:
    if order_ref.isdigit():
        return {"order_id": int(order_ref)}
    if ObjectId.is_valid(order_ref):
        return {"_id": ObjectId(order_ref)}
    return {"order_id": -1}


def _serialize_order(doc: dict) -> dict:
    return {
        "id": str(doc["_id"]),
        "order_id": doc["order_id"],
        "owner_id": doc.get("owner_id"),
        "item": doc.get("item"),
        "quantity": int(doc.get("quantity", 1)),
        "saga_status": doc.get("saga_status", "PENDING"),
        "fence_token": doc.get("fence_token"),
        "payment_status": doc.get("payment_status", "PENDING"),
        "payment_attempts": int(doc.get("payment_attempts", 0)),
    }


async def _default_celery_dispatcher(task_spec: dict[str, Any]) -> None:
    """Dispatch Celery payment & delayed compensating expiry tasks on the tier queue."""
    queue_name = queue_for_tier(task_spec.get("tier"))
    kwargs = {
        "order_id": int(task_spec["order_id"]),
        "user_id": str(task_spec["user_id"]),
        "tier": str(task_spec["tier"]),
        "fence_token": int(task_spec["fence_token"]),
        "item": str(task_spec["item"]),
        "quantity": int(task_spec["quantity"]),
    }
    await asyncio.to_thread(
        process_order_payment.apply_async,
        kwargs={
            **kwargs,
            "simulate_failures": int(task_spec.get("simulate_payment_failures", 0)),
        },
        queue=queue_name,
    )
    await asyncio.to_thread(
        expire_unpaid_reservation.apply_async,
        kwargs=kwargs,
        queue=queue_name,
        countdown=ORDER_RESERVATION_TTL_SEC,
    )


async def handle_order_saga_event(
    event: dict[str, Any],
    *,
    orders_coll: Any,
    processed_coll: Any,
    task_dispatcher: TaskDispatcher | None = None,
) -> bool:
    """Idempotently project Saga events onto order documents & trigger Celery payment workers."""
    event_id = str(event.get("event_id") or "")
    event_type = str(event.get("event_type") or "")
    if event_type not in {
        "inventory.reserved",
        "inventory.rejected",
        "payment.succeeded",
        "payment.failed",
        "inventory.released",
    }:
        return False

    if event_id:
        try:
            await processed_coll.insert_one({"event_id": event_id, "event_type": event_type})
        except DuplicateKeyError:
            return False

    order_id = int(event["order_id"])
    order_doc = await orders_coll.find_one({"order_id": order_id})
    if not order_doc:
        return False

    payload = event.get("payload") or {}
    event_fence = event.get("fence_token")
    current_fence = order_doc.get("fence_token")
    if (
        event_fence is not None
        and current_fence is not None
        and int(event_fence) < int(current_fence)
    ):
        return False

    audit_entry = {
        "event_id": event_id,
        "event_type": event_type,
        "fence_token": event_fence,
        "occurred_at": event.get("occurred_at") or utc_iso_now(),
        "payload": payload,
    }
    updates: dict[str, Any] = {}

    if event_type == "inventory.reserved":
        if order_doc.get("saga_status") == "PENDING":
            updates["saga_status"] = "RESERVED"
            updates["fence_token"] = int(event_fence) if event_fence is not None else current_fence
            updates["reserved_queue"] = queue_for_tier(event.get("tier"))
    elif event_type == "inventory.rejected":
        updates["saga_status"] = "CANCELLED_OUT_OF_STOCK"
        updates["payment_status"] = "CANCELLED"
    elif event_type == "payment.succeeded":
        if order_doc.get("saga_status") in {"PENDING", "RESERVED"}:
            updates["saga_status"] = "PAID"
            updates["payment_status"] = "CHARGED"
    elif event_type == "payment.failed":
        if order_doc.get("saga_status") in {"PENDING", "RESERVED"}:
            updates["saga_status"] = "PAYMENT_FAILED"
            updates["payment_status"] = "FAILED"
    elif event_type == "inventory.released" and order_doc.get("saga_status") in {
        "PENDING",
        "RESERVED",
        "EXPIRED",
    }:
        updates["saga_status"] = "EXPIRED"
        updates["payment_status"] = "EXPIRED"

    update_ops: dict[str, Any] = {"$push": {"events": audit_entry}}
    if updates:
        update_ops["$set"] = updates
    await orders_coll.update_one({"order_id": order_id}, update_ops)

    if event_type == "inventory.reserved" and task_dispatcher is not None:
        await task_dispatcher(
            {
                "order_id": order_id,
                "user_id": str(event.get("user_id") or order_doc.get("owner_id") or ""),
                "tier": str(event.get("tier") or order_doc.get("tier") or "free"),
                "fence_token": int(event_fence or 1),
                "item": str(payload.get("item") or order_doc.get("item") or ""),
                "quantity": int(payload.get("quantity") or order_doc.get("quantity") or 1),
                "simulate_payment_failures": int(
                    payload.get("simulate_payment_failures")
                    or order_doc.get("simulate_payment_failures")
                    or 0
                ),
            }
        )
    return True


def create_app(
    *,
    mongo_db: Any = None,
    docs_enabled: bool | None = None,
    seed_on_startup: bool = True,
    event_bus_override: Any = None,
    task_dispatcher_override: TaskDispatcher | None = None,
    run_saga_workers: bool | None = None,
) -> FastAPI:
    """Create a configured order-service FastAPI app with Outbox + Kafka/Celery Saga support."""
    owns_client = mongo_db is None
    active_db = db if owns_client else mongo_db
    active_orders = orders_collection if owns_client else active_db["orders"]
    active_outbox = active_db["outbox"]
    active_processed = active_db["processed_events"]
    active_payments = active_db["payments"]
    active_docs = DOCS_ENABLED if docs_enabled is None else docs_enabled
    workers_enabled = SAGA_WORKERS_ENABLED if run_saga_workers is None else run_saga_workers
    dispatcher = (
        task_dispatcher_override
        if task_dispatcher_override is not None
        else (_default_celery_dispatcher if workers_enabled else None)
    )

    stop_event = asyncio.Event()
    outbox_wakeup = asyncio.Event()

    async def _seed_initial_orders() -> None:
        await active_outbox.create_index("event_id", unique=True)
        await active_processed.create_index("event_id", unique=True)
        await active_payments.create_index("order_id", unique=True)

        count = await active_orders.count_documents({})
        if count == 0:
            # Legacy seed records have no owner_id; only admins may access ownerless orders
            await active_orders.insert_many(
                [
                    {"order_id": 101},
                    {"order_id": 102},
                ]
            )
            logger.info("Seeded initial legacy orders (admin-only until owned).")

        ownerless_count = await active_orders.count_documents({"owner_id": {"$exists": False}})
        if ownerless_count > 0:
            logger.warning(
                f"Found {ownerless_count} legacy orders without owner_id; restricted to admin access only."
            )

    async def _consume_kafka_loop() -> None:
        from aiokafka import AIOKafkaConsumer

        consumer = AIOKafkaConsumer(
            KAFKA_ORDERS_TOPIC,
            bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
            group_id="order-service-saga",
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
                    await handle_order_saga_event(
                        msg.value,
                        orders_coll=active_orders,
                        processed_coll=active_processed,
                        task_dispatcher=dispatcher,
                    )
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.error(f"Order Kafka consumer error: {type(exc).__name__}")
        finally:
            with contextlib.suppress(Exception):
                await consumer.stop()

    @asynccontextmanager
    async def lifespan(app_inst: FastAPI):
        if seed_on_startup:
            await retry_mongo_startup(_seed_initial_orders, service_name="order-service")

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
        return {"status": "ok", "service": "order-service"}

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
                    "service": "order-service",
                    "mongodb": "unavailable",
                },
            )
        return {"status": "ready", "service": "order-service", "mongodb": "ok"}

    @app_inst.get("/")
    async def get_orders(request: Request, _internal=Depends(require_internal_auth)):
        user_id, user_role = _get_caller_identity(request)
        query = {} if user_role == "admin" else {"owner_id": user_id}
        cursor = active_orders.find(query)
        items = []
        order_ids = []
        async for doc in cursor:
            items.append(_serialize_order(doc))
            order_ids.append(doc["order_id"])

        return {
            "service": "Order Service",
            "orders": order_ids,
            "items": items,
        }

    @app_inst.post("/")
    async def create_order(
        request: Request, order: OrderCreate, _internal=Depends(require_internal_auth)
    ):
        user_id, user_role = _get_caller_identity(request)
        existing = await active_orders.find_one({"order_id": order.order_id})
        if existing:
            raise HTTPException(status_code=400, detail="Order already exists")

        created_event = make_saga_event(
            "order.created",
            order_id=order.order_id,
            user_id=user_id,
            tier=user_role,
            request_id=request.headers.get("x-request-id"),
            traceparent=request.headers.get("traceparent"),
            payload={
                "item": order.item or "",
                "quantity": order.quantity,
                "simulate_payment_failures": order.simulate_payment_failures,
            },
        )
        doc = {
            "order_id": order.order_id,
            "owner_id": user_id,
            "tier": user_role,
            "item": order.item,
            "quantity": order.quantity,
            "simulate_payment_failures": order.simulate_payment_failures,
            "saga_status": "PENDING",
            "fence_token": None,
            "payment_status": "PENDING",
            "payment_attempts": 0,
            "events": [
                {
                    "event_id": created_event["event_id"],
                    "event_type": "order.created",
                    "fence_token": None,
                    "occurred_at": created_event["occurred_at"],
                    "payload": created_event["payload"],
                }
            ],
        }
        res = await active_orders.insert_one(doc)
        await queue_outbox_event(active_outbox, created_event, topic=KAFKA_ORDERS_TOPIC)
        outbox_wakeup.set()

        return {
            "message": "Order created successfully",
            "id": str(res.inserted_id),
            "order_id": order.order_id,
            "owner_id": user_id,
            "item": order.item,
            "quantity": order.quantity,
            "saga_status": "PENDING",
        }

    @app_inst.get("/{order_ref}/events")
    async def get_order_events(
        order_ref: str, request: Request, _internal=Depends(require_internal_auth)
    ):
        user_id, user_role = _get_caller_identity(request)
        doc = await active_orders.find_one(_order_query(order_ref))
        if not doc or (user_role != "admin" and doc.get("owner_id") != user_id):
            raise HTTPException(status_code=404, detail="Order not found")

        return {
            "order_id": doc["order_id"],
            "saga_status": doc.get("saga_status", "PENDING"),
            "fence_token": doc.get("fence_token"),
            "payment_status": doc.get("payment_status", "PENDING"),
            "events": doc.get("events", []),
        }

    @app_inst.get("/{order_ref}")
    async def get_order(order_ref: str, request: Request, _internal=Depends(require_internal_auth)):
        user_id, user_role = _get_caller_identity(request)
        doc = await active_orders.find_one(_order_query(order_ref))
        if not doc:
            raise HTTPException(status_code=404, detail="Order not found")

        if user_role != "admin" and doc.get("owner_id") != user_id:
            # Return 404 (not 403) so non-owners cannot enumerate order IDs
            raise HTTPException(status_code=404, detail="Order not found")

        return _serialize_order(doc)

    @app_inst.put("/{order_ref}")
    async def update_order(
        order_ref: str,
        body: OrderUpdate,
        request: Request,
        _internal=Depends(require_internal_auth),
    ):
        user_id, user_role = _get_caller_identity(request)
        doc = await active_orders.find_one(_order_query(order_ref))
        if not doc or (user_role != "admin" and doc.get("owner_id") != user_id):
            raise HTTPException(status_code=404, detail="Order not found")

        await active_orders.update_one(
            {"_id": doc["_id"]},
            {"$set": {"item": body.item}},
        )
        doc["item"] = body.item
        return {"message": "Order updated successfully", **_serialize_order(doc)}

    @app_inst.delete("/{order_ref}")
    async def delete_order(
        order_ref: str, request: Request, _internal=Depends(require_internal_auth)
    ):
        user_id, user_role = _get_caller_identity(request)
        doc = await active_orders.find_one(_order_query(order_ref))
        if not doc or (user_role != "admin" and doc.get("owner_id") != user_id):
            raise HTTPException(status_code=404, detail="Order not found")

        await active_orders.delete_one({"_id": doc["_id"]})
        return {"message": "Order deleted successfully", "order_id": doc["order_id"]}

    return app_inst


app = create_app()
