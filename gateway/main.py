import os
from contextlib import asynccontextmanager
from typing import Any

import httpx
from fastapi import FastAPI, Request
from fastapi.encoders import jsonable_encoder
from fastapi.exceptions import RequestValidationError
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from fastapi.security import HTTPBearer

# Load .env only in local/dev mode without overriding real env vars or hiding missing prod secrets
if os.getenv("APP_ENV", "prod").strip().lower() == "dev" or not os.path.exists("/.dockerenv"):
    try:
        from dotenv import load_dotenv

        load_dotenv(override=False)
    except ImportError:
        pass

from config.redis_config import redis_client
from config.settings import GatewayDeps, GatewaySettings
from logger import logger
from middleware.asgi import (
    AuthenticationMiddleware,
    AuthorizationMiddleware,
    IPRateLimiterMiddleware,
    PathValidationMiddleware,
    ProxyDispatchMiddleware,
    RequestContextAndErrorBoundaryMiddleware,
    SecurityHeadersMiddleware,
    UserRateLimiterMiddleware,
)
from middleware.idempotency import IdempotencyMiddleware
from middleware.rate_limiter import LUA_TOKEN_BUCKET, circuit_breaker, rate_limit_script
from proxy.resilience import UpstreamRegistry, upstream_registry
from routes.openapi_spec import build_openapi_schema
from routes.routes_config import ROUTES_CONFIG, UPSTREAM_CONFIGS

from shared.log_utils import sanitize_for_log

security_scheme = HTTPBearer(auto_error=False, scheme_name="bearerAuth")


def create_app(
    settings: GatewaySettings | None = None,
    *,
    redis_client_override: Any = None,
    circuit_breaker_override: Any = None,
    routes_config: dict[str, Any] | None = None,
    upstream_configs: dict[str, Any] | None = None,
    upstream_registry_override: UpstreamRegistry | None = None,
    http_client_override: httpx.AsyncClient | None = None,
    http_transport_override: Any = None,
) -> FastAPI:
    """Create a configured API Gateway FastAPI instance (isolated when overrides are provided)."""
    cfg = settings or GatewaySettings.from_env()
    active_redis = redis_client if redis_client_override is None else redis_client_override
    active_script = (
        rate_limit_script
        if redis_client_override is None
        else redis_client_override.register_script(LUA_TOKEN_BUCKET)
    )
    active_breaker = (
        circuit_breaker if circuit_breaker_override is None else circuit_breaker_override
    )
    active_registry = (
        upstream_registry if upstream_registry_override is None else upstream_registry_override
    )
    active_routes = ROUTES_CONFIG if routes_config is None else routes_config
    active_upstreams = UPSTREAM_CONFIGS if upstream_configs is None else upstream_configs

    deps = GatewayDeps(
        settings=cfg,
        redis_client=active_redis,
        rate_limit_script=active_script,
        circuit_breaker=active_breaker,
        upstream_registry=active_registry,
        routes_config=active_routes,
        upstream_configs=active_upstreams,
        manage_redis_lifecycle=(redis_client_override is None),
    )

    @asynccontextmanager
    async def lifespan(app_inst: FastAPI):
        try:
            await deps.redis_client.ping()
            logger.info("Connected to Redis successfully.")
        except Exception as exc:
            logger.error(f"Redis Connection Error: {sanitize_for_log(exc)}")

        owns_http_client = http_client_override is None
        if http_client_override is not None:
            app_inst.state.http_client = http_client_override
        else:
            client_kwargs: dict[str, Any] = {
                "limits": httpx.Limits(
                    max_connections=cfg.httpx_max_connections,
                    max_keepalive_connections=cfg.httpx_max_keepalive_connections,
                    keepalive_expiry=cfg.httpx_keepalive_expiry_sec,
                ),
                "follow_redirects": False,
            }
            if http_transport_override is not None:
                client_kwargs["transport"] = http_transport_override
            app_inst.state.http_client = httpx.AsyncClient(**client_kwargs)

        try:
            yield
        finally:
            if deps.manage_redis_lifecycle:
                await deps.redis_client.aclose()
            if owns_http_client:
                await app_inst.state.http_client.aclose()

    app_inst = FastAPI(
        title="Tiered Rate-Limiting API Gateway",
        description=(
            "Pure-ASGI FastAPI gateway forwarding requests to microservices with HS256 JWT validation, "
            "Redis Lua token-bucket rate limiting, and per-upstream circuit breakers. See README.md."
        ),
        version="1.0.0",
        redirect_slashes=False,
        docs_url="/docs" if cfg.docs_enabled else None,
        redoc_url="/redoc" if cfg.docs_enabled else None,
        openapi_url="/openapi.json" if cfg.docs_enabled else None,
        lifespan=lifespan,
    )
    app_inst.state.gateway_deps = deps

    def custom_openapi():
        if app_inst.openapi_schema:
            return app_inst.openapi_schema
        schema = build_openapi_schema(app_inst, active_routes)
        app_inst.openapi_schema = schema
        return schema

    app_inst.openapi = custom_openapi  # type: ignore[method-assign]

    @app_inst.exception_handler(RequestValidationError)
    async def validation_exception_handler(request: Request, exc: RequestValidationError):
        req_id = getattr(request.state, "request_id", None)
        sanitized = [{k: v for k, v in err.items() if k != "input"} for err in exc.errors()]
        return JSONResponse(
            status_code=422,
            content={"detail": jsonable_encoder(sanitized), "request_id": req_id},
        )

    # Pure ASGI Middleware Pipeline (added inner -> outer; runtime order is 1 -> 10):
    # 1. RequestContextAndErrorBoundaryMiddleware (Request ID, Trace Context, JSON Logging, 500 Boundary)
    # 2. CORSMiddleware
    # 3. SecurityHeadersMiddleware
    # 4. PathValidationMiddleware
    # 5. IPRateLimiterMiddleware
    # 6. AuthenticationMiddleware
    # 7. AuthorizationMiddleware
    # 8. UserRateLimiterMiddleware
    # 9. IdempotencyMiddleware (edge Idempotency-Key deduplication for mutating routes)
    # 10. ProxyDispatchMiddleware (built-ins -> FastAPI; proxy routes -> streaming forwarder)
    app_inst.add_middleware(ProxyDispatchMiddleware)
    app_inst.add_middleware(IdempotencyMiddleware)
    app_inst.add_middleware(UserRateLimiterMiddleware)
    app_inst.add_middleware(AuthorizationMiddleware)
    app_inst.add_middleware(AuthenticationMiddleware)
    app_inst.add_middleware(IPRateLimiterMiddleware)
    app_inst.add_middleware(PathValidationMiddleware)
    app_inst.add_middleware(SecurityHeadersMiddleware)
    app_inst.add_middleware(
        CORSMiddleware,
        allow_origins=cfg.cors_allowed_origins,
        allow_credentials=cfg.cors_allow_credentials,
        allow_methods=cfg.cors_allowed_methods,
        allow_headers=cfg.cors_allowed_headers,
        max_age=cfg.cors_max_age,
    )
    app_inst.add_middleware(RequestContextAndErrorBoundaryMiddleware)

    @app_inst.get("/")
    @app_inst.get("/health")
    async def health_check():
        return JSONResponse(
            content={
                "message": "Custom API Gateway Running",
                "rate_limiter": deps.circuit_breaker.status(),
                "upstreams": deps.upstream_registry.all_metrics(),
            }
        )

    @app_inst.get("/health/live")
    async def health_live():
        return JSONResponse(content={"status": "ok", "service": "gateway"})

    @app_inst.get("/health/ready")
    async def health_ready():
        if not hasattr(app_inst.state, "http_client") or app_inst.state.http_client is None:
            return JSONResponse(
                status_code=503,
                content={"status": "not_ready", "service": "gateway", "redis": "unknown"},
            )
        try:
            await deps.redis_client.ping()
            redis_ok = True
        except Exception:
            redis_ok = False
        if not redis_ok:
            return JSONResponse(
                status_code=503,
                content={"status": "not_ready", "service": "gateway", "redis": "unavailable"},
            )
        return JSONResponse(content={"status": "ready", "service": "gateway", "redis": "ok"})

    # Keep OpenAPI route metadata when DOCS_ENABLED=true (requests are dispatched by ProxyDispatchMiddleware)
    async def _openapi_proxy_stub():
        return JSONResponse(status_code=501, content={"detail": "Dispatched by proxy middleware"})

    for route_prefix, route_cfg in active_routes.items():
        slug = route_prefix.strip("/").replace("/", "_") or "root"
        for method in route_cfg["methods"]:
            app_inst.api_route(
                route_prefix,
                methods=[method],
                operation_id=f"proxy_{slug}_{method.lower()}",
            )(_openapi_proxy_stub)
            if not route_cfg.get("exact"):
                app_inst.api_route(
                    route_prefix + "/{path:path}",
                    methods=[method],
                    operation_id=f"proxy_{slug}_sub_{method.lower()}",
                )(_openapi_proxy_stub)

    return app_inst


app = create_app()
