# Tiered Rate-Limiting API Gateway

[![CI](https://github.com/roheheth/Tiered-Rate-Limiting-API-Gateway/actions/workflows/ci.yml/badge.svg)](https://github.com/roheheth/Tiered-Rate-Limiting-API-Gateway/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)
[![Python 3.11.18](https://img.shields.io/badge/python-3.11.18-blue.svg)](.python-version)

A pure-ASGI microservices API Gateway built with **FastAPI**, **HTTPX**, **Redis (atomic Lua token-bucket rate limiter, JWT revocation, edge Idempotency-Key)**, **Apache Kafka (KRaft event bus)**, **Celery priority workers**, **MongoDB**, and **Docker**. Tiered rate limiting uses static configured per-tier and per-IP quotas; single-worker proxy overhead measured `+44.2 ms` (p50) / `+0.4 ms` (p95) on public routes and `+82.5 ms` (p50) / `+110.9 ms` (p95) on JWT+revocation+dual-limiter protected routes over direct upstream calls on the baseline host (see [`load/BASELINE.md`](load/BASELINE.md)).

---

## 🏗️ Architecture & Directory Layout

```
Client (Web / Mobile / Locust)
              │
              ▼ :5050  (Public Docker Network — ONLY exposed port by default)
     ┌────────────────────────────────────────────────────────────────┐
     │                  PURE ASGI GATEWAY PIPELINE                    │
     │  1. Request ID + W3C Trace Context + Sanitized JSON Logging +  │
     │     Global 500 Error Boundary                                  │
     │  2. CORS (explicit allowlist; answers OPTIONS preflight first) │
     │  3. Security Headers (CSP, Referrer, nosniff, HSTS*)           │
     │  4. Strict Raw Path & Header Validation               ──► 400  │
     │  5. IP / Auth Rate Limiter (Redis Lua + Breaker)      ──► 429  │
     │  6. JWT Validation + Denylist & Cutoff Check          ──► 401  │
     │  7. Per-Method RBAC Policy Check (default-deny)       ──► 403  │
     │  8. Per-User Tier Rate Limiter                        ──► 429  │
     │  9. Edge Idempotency-Key Deduplication (POST/PUT/PATCH) ──► 409│
     │ 10. Streaming Proxy (Breaker + Bulkhead + Retries + Limits;    │
     │     strip hop-by-hop & inbound identity; inject forwarding,    │
     │     trace, X-User-Id/Role, X-Internal-Auth; stream raw bytes)  │
     └──────────────────────────────┬─────────────────────────────────┘
                                    │ (Internal Docker Network, isolated)
   ┌────────────────┬───────────────┴───────┬─────────────────┐
   ▼                ▼                       ▼                 ▼
┌──────────┐  ┌──────────┐           ┌───────────┐     ┌───────────┐
│  Auth    │  │  User    │           │ Product   │     │   Order   │
│ Service  │  │ Service  │           │ Service   │     │   Service │
│  :5054   │  │  :5051   │           │  :5052    │     │   :5053   │
└────┬─────┘  └────┬─────┘           └─────┬─────┘     └─────┬─────┘
     │             │                       │                 │
     │             │                       │  ▲  Outbox /    │
     │             │                       ▼  │  Kafka       ▼
     │             │                 ┌────────┴──────────────────┐
     │             │                 │   Apache Kafka (:9092)    │
     │             │                 │   + Celery order-worker   │
     │             │                 │   (orders.priority/.std)  │
     │             │                 └────────┬──────────────────┘
     └─────────────┴─────────────┬────────────┘
                                 ▼
                       ┌──────────────────┐
                       │     MONGODB      │
                       │  (:27017, auth)  │
                       └──────────────────┘
```

All custom gateway middlewares are pure ASGI (`__init__(app)` / `async def __call__(scope, receive, send)`), avoiding `BaseHTTPMiddleware` task/buffering overhead and preserving repeated headers via `raw_headers`.

### Directory Layout
```
├── Dockerfile                 # Single multi-stage parameterized Dockerfile (runtime default + dev)
├── docker-compose.yml         # Production-safe base stack (no reload, no bind mounts, healthchecks, named volumes)
├── docker-compose.dev.yml     # Explicit local dev overlay (--reload, source mounts, 127.0.0.1 debug ports)
├── docker-compose.e2e.yml     # Explicit E2E test overlay (loopback Redis/Mongo ports + trusted proxy config)
├── docker-compose.load.yml    # Explicit load-test overlay (per-VU XFF proxy trust + raised IP cap)
├── docker-compose.prod.yml    # Production overlay (no local build, resource caps, log rotation, read-only)
├── pyproject.toml             # PEP 621 deps + service extras + dev/test/load groups + ruff/mypy/pytest config
├── uv.lock                    # Exact cross-platform lockfile with SHA-256 package hashes
├── .python-version            # Pinned Python 3.11.18
├── .env.example               # Authoritative documented template for every env var
├── Makefile                   # Common developer, test, coverage, and load-test targets
├── gateway/                   # Pure-ASGI gateway, settings/factory, proxy forwarder, rate limiter, routes
├── services/                  # Parameterized create_app() microservices (auth, user, product, order)
│   ├── auth-service/          # User registration, login lockout, JWT & refresh rotation
│   ├── user-service/          # User service
│   ├── product-service/       # Product catalog, atomic stock reservation & fencing Kafka consumer
│   └── order-service/         # Order Saga API, transactional outbox & Celery priority workers
├── shared/                    # Shared JWT, secrets, logging, Mongo retry, Saga events & Outbox relay
├── mongo-init/                # Least-privilege MongoDB application user creation
├── load/                      # Locust SLA-gated load scenarios, docs, and hardware baseline
└── tests/                     # Layered unit (default), integration (Redis+Mongo), and Compose e2e suites
```

---

## 📋 Prerequisites

- **Docker Engine / Docker Desktop** with Compose v2 (`docker compose`)
- **GNU Make** *(optional on Linux/macOS; PowerShell equivalents are shown below for Windows)*
- **`uv`** *(required only if running tests/linting locally outside Docker or updating `uv.lock`)*

---

## 🚀 First-Time Setup

### 1. Create `.env` from `.env.example`
Docker Compose fails fast if `.env` or any required secret is missing or still uses a placeholder:
```bash
cp .env.example .env
```

Generate distinct random values for `JWT_SECRET`, `INTERNAL_AUTH_SECRET`, `PASSWORD_PEPPER`, `REDIS_PASSWORD`, `MONGO_INITDB_ROOT_PASSWORD`, and `MONGO_APP_PASSWORD`:
```bash
python -c "import secrets; print(secrets.token_urlsafe(48))"
```
> **Note:** `BOOTSTRAP_ADMIN_USERNAME` and `BOOTSTRAP_ADMIN_PASSWORD` are optional; set both before first boot if you want `auth-service` to seed an initial `admin` user automatically.

### What a Failed Startup Looks Like
If a secret is missing or left as a placeholder (e.g. `JWT_SECRET=replace-with-...`), Compose or the service stops immediately with a clear error:
```text
ERROR: RuntimeError: JWT_SECRET must not use a placeholder value; generate a real random secret
```
Or at the Compose layer if `.env` is missing required credentials:
```text
required variable JWT_SECRET is missing a value: JWT_SECRET must be set
```

### 2. Start the Stack

#### Production / Base Stack (default — safe, non-root, read-only, no `--reload`)
```bash
make up
# or without make:
docker compose up -d --build --wait
```
With the optional hardened production overlay (requires pre-built images, sets CPU/memory limits and log rotation):
```bash
docker compose -f docker-compose.yml -f docker-compose.prod.yml up -d --no-build
```

#### Local Development Mode (explicit only — bind mounts + `--reload` + loopback ports)
> **WARNING:** Never use `docker-compose.dev.yml` with production `.env` secrets. It exposes internal service ports on `127.0.0.1` and enables hot reload. Always keep development and production `.env` files separate.

```bash
make dev
# or without make (bash / PowerShell):
docker compose -f docker-compose.yml -f docker-compose.dev.yml up --build
```
*(Optional convenience for local dev laptops only: you can uncomment/export `COMPOSE_FILE=docker-compose.yml:docker-compose.dev.yml` in your local `.env`, but leave it unset by default so production never activates dev settings by accident.)*

### Windows PowerShell Equivalents (when `make` is unavailable)
| Task | `Makefile` target | PowerShell command |
|---|---|---|
| Setup `.env` + local venv | `make setup` | `Copy-Item .env.example .env; uv sync --group dev --group test` |
| Start production base stack | `make up` | `docker compose up -d --build --wait` |
| Start dev mode (`--reload`) | `make dev` | `docker compose -f docker-compose.yml -f docker-compose.dev.yml up --build` |
| Stop stack (preserve DB) | `make down` | `docker compose down` |
| Run unit test suite (default, in-memory) | `make test` | `uv run pytest -v` |
| Generate endpoint & rate-limit doc tables | `make docs-endpoints` | `uv run python scripts/generate_docs.py --print` |
| Verify generated doc tables match config | `make docs-check` | `uv run python scripts/generate_docs.py --check` |
| Run direct vs gateway overhead benchmark | `make bench` | `uv run python scripts/bench_gateway.py` |
| Run integration suite (Redis DB 15 + Mongo) | `make test-integration` | `uv run pytest -m integration -v` |
| Run E2E Compose suite | `make test-e2e` | `$env:E2E_TRUSTED_PROXY="true"; uv run pytest -m e2e -v` |
| Run parallel coverage gate | `make cov` | `uv run pytest -n 4 --cov --cov-report=term-missing --cov-fail-under=75` |
| Lint & format check | `make lint` | `uv run ruff check .; uv run ruff format --check .` |
| Type check | `make typecheck` | `uv run mypy shared gateway tests load` |
| Dependency audit | `make audit` | `uv export --frozen --no-emit-project --all-extras --no-hashes -o $env:TEMP\reqs.txt; uv run pip-audit -r $env:TEMP\reqs.txt` |
| Locust headless load smoke | `make load-smoke` | `uv run --isolated --group load locust -f load/locustfile.py --host http://127.0.0.1:5050 --headless -u 10 -r 5 -t 20s` |

---

## 🌐 Ports & Network Isolation

| Service | Container Port | Published in Base/Prod | Published in Dev (`127.0.0.1` only) |
|---|---|---|---|
| `gateway` | `5050` | `0.0.0.0:${PORT:-5050}:5050` | `0.0.0.0:${PORT:-5050}:5050` |
| `user-service` | `5051` | Internal network only | `127.0.0.1:5051:5051` |
| `product-service` | `5052` | Internal network only | `127.0.0.1:5052:5052` |
| `order-service` | `5053` | Internal network only | `127.0.0.1:5053:5053` |
| `auth-service` | `5054` | Internal network only | `127.0.0.1:5054:5054` |
| `redis` | `6379` | Internal network only | `127.0.0.1:6380:6379` |
| `mongodb` | `27017` | Internal network only | `127.0.0.1:27018:27017` |

All Python services expose:
- `GET /health/live` — lightweight liveness check
- `GET /health/ready` — dependency readiness check (`503` if MongoDB/Redis is unreachable; leaks zero hostnames/secrets)
- `GET /health` and `GET /` — detailed gateway/service status

---

## 💾 Persistence, Redis Policy & MongoDB Upgrade Notice

### Named Volumes
- `mongo_data` → `/data/db`
- `mongo_config` → `/data/configdb`
- `redis_data` → `/data` (AOF enabled via `--appendonly yes --appendfsync everysec`)

> ⚠️ **Data Loss Warning:** `docker compose down` stops containers safely while keeping `mongo_data`, `mongo_config`, and `redis_data`. Running **`docker compose down -v`** permanently deletes all database and Redis volumes!

### What Lives in Redis & Why Persistence Is Enabled
Redis stores short-lived token-bucket rate-limit state (`rate_limit:*`, `auth_limit:*`), brute-force lockout counters (`login_*`), **and active JWT revocation state (`jwt:deny:{jti}` and `user:tokens_valid_after:{user_id}`)**. (Refresh tokens reside in MongoDB `auth_db.refresh_tokens`.) Enabling Redis AOF ensures logged-out or role-changed access tokens remain revoked across Redis restarts.

### MongoDB 6.0 End-of-Life Notice
`mongodb` is pinned to `mongo:6.0.28@sha256:8b6d8f5bbedb25cb73517b65cf99f13aeb75ad5b157a56c479287a840bbad3ac` to remain compatible with existing `mongo_data` volumes created in earlier passes. **MongoDB 6.0 reached End of Life on July 31, 2025.** Plan a staged upgrade to **MongoDB 7.0** (EOL Aug 2027) and **MongoDB 8.0** (EOL Oct 2029):
1. Back up data with `make backup`.
2. Verify `featureCompatibilityVersion` (`db.adminCommand({ setFeatureCompatibilityVersion: "6.0" })`), upgrade image to `mongo:7.0.x`, bump FCV to `"7.0"`, then upgrade to `mongo:8.0.x` (or initialize cleanly if no prior data exists).

### Backup & Restore
Backups are stored in the git-ignored `backups/` directory:
```bash
# Backup MongoDB (compressed archive)
make backup

# Restore from archive
make restore FILE=backups/mongo-20261207-120000.archive.gz
```
PowerShell backup equivalent:
```powershell
New-Item -ItemType Directory -Force backups | Out-Null
docker compose exec -T mongodb sh -c 'mongodump --username "$MONGO_INITDB_ROOT_USERNAME" --password "$MONGO_INITDB_ROOT_PASSWORD" --authenticationDatabase admin --archive --gzip' | Out-File -Encoding oem "backups\mongo-$(Get-Date -Format yyyyMMdd-HHmmss).archive.gz"
```
*(In PowerShell, prefer using `cmd /c "docker compose exec -T mongodb ... > backups\dump.archive.gz"` or WSL/Git Bash so binary stdout is not re-encoded.)*

---

## 🚦 Endpoints, Auth & Rate-Limit Policies

> Generated directly from `gateway/routes/routes_config.py` (`make docs-endpoints`) and verified against OpenAPI & live requests by `tests/unit/test_docs_and_route_contracts.py`. Proxied routes return generic JSON schema metadata (`x-upstream` uses logical service names only); downstream schemas are not merged into gateway `/openapi.json`.

<!-- BEGIN GENERATED:ENDPOINTS -->
| Method | Path | Access | Roles | Rate-Limit Class | Upstream |
|---|---|---|---|---|---|
| `GET` | `/`, `/health`, `/health/live`, `/health/ready` | Public | — | `general` (IP) | `gateway` (built-in) |
| `GET` | `/docs`, `/redoc`, `/openapi.json` | Public (`DOCS_ENABLED=true`, default off) | — | `general` (IP) | `gateway` (built-in) |
| `GET` | `/api/orders`, `/api/orders/{path}` | Access-token-authenticated | `free`, `premium`, `admin` | `general` | `order-service` |
| `POST` | `/api/orders`, `/api/orders/{path}` | Access-token-authenticated | `free`, `premium`, `admin` | `general` | `order-service` |
| `PUT` | `/api/orders`, `/api/orders/{path}` | Access-token-authenticated | `free`, `premium`, `admin` | `general` | `order-service` |
| `DELETE` | `/api/orders`, `/api/orders/{path}` | Access-token-authenticated | `free`, `premium`, `admin` | `general` | `order-service` |
| `GET` | `/api/products`, `/api/products/{path}` | Public | — | `general` | `product-service` |
| `POST` | `/api/products`, `/api/products/{path}` | Admin-only | `admin` | `general` | `product-service` |
| `PUT` | `/api/products`, `/api/products/{path}` | Admin-only | `admin` | `general` | `product-service` |
| `DELETE` | `/api/products`, `/api/products/{path}` | Admin-only | `admin` | `general` | `product-service` |
| `GET` | `/api/users`, `/api/users/{path}` | Public | — | `general` | `user-service` |
| `POST` | `/api/users`, `/api/users/{path}` | Admin-only | `admin` | `general` | `user-service` |
| `PUT` | `/api/users`, `/api/users/{path}` | Admin-only | `admin` | `general` | `user-service` |
| `DELETE` | `/api/users`, `/api/users/{path}` | Admin-only | `admin` | `general` | `user-service` |
| `POST` | `/auth/login` | Public | — | `auth_login` | `auth-service` |
| `POST` | `/auth/logout` | Access-token-authenticated (upstream JWT) | — | `auth` | `auth-service` |
| `POST` | `/auth/logout-all` | Access-token-authenticated (upstream JWT) | — | `auth` | `auth-service` |
| `POST` | `/auth/refresh` | Refresh-token-authenticated | — | `auth` | `auth-service` |
| `POST` | `/auth/register` | Public | — | `auth` | `auth-service` |
| `GET` | `/auth/users`, `/auth/users/{path}` | Admin-only | `admin` | `general` | `auth-service` |
| `PATCH` | `/auth/users`, `/auth/users/{path}` | Admin-only | `admin` | `general` | `auth-service` |

*Default-deny: any unlisted path returns `404 Route not found`, and any unlisted HTTP method returns `405 Method not allowed`.*
<!-- END GENERATED:ENDPOINTS -->

### Rate-Limit Tiers & Redis Failure Policies

<!-- BEGIN GENERATED:RATE_LIMITS -->
| Scope / Tier | Key Pattern | Default Capacity | Window | Header Reported |
|---|---|---|---|---|
| IP General (`rate_limit_profile=general`) | `rate_limit:ip:<client_ip>` | `50` | `60s` | Most restrictive of IP vs user |
| IP Auth (`/auth/*`) | `auth_limit:ip:<client_ip>` | `10` | `60s` | `X-RateLimit-*` + `Retry-After` |
| User Tier `free` (protected routes) | `rate_limit:user:<user_id>` | `5` | `60s` | Most restrictive of IP vs user |
| User Tier `premium` (protected routes) | `rate_limit:user:<user_id>` | `20` | `60s` | Most restrictive of IP vs user |
| User Tier `admin` (protected routes) | `rate_limit:user:<user_id>` | `60` | `60s` | Most restrictive of IP vs user |

| Subsystem When Redis Is Unavailable | Setting | Default Mode | Behavior |
|---|---|---|---|
| General routes (`IP` & `User` buckets) | `RATE_LIMIT_FAIL_MODE_GENERAL` | `open` | `Fail-open: admit requests while logging throttled warnings` |
| Auth endpoints (`/auth/*`) | `RATE_LIMIT_FAIL_MODE_AUTH` | `closed` | `Fail-closed: HTTP 503 + Retry-After` |
| JWT revocation check (`jwt:deny` / cutoff) | `REVOCATION_FAIL_MODE` | `closed` | `Fail-closed: HTTP 503 + Retry-After` |
<!-- END GENERATED:RATE_LIMITS -->

> **When a user's tier changes:** `PATCH /auth/users/{id}/role` advances `tokens_valid_after` in Redis and MongoDB, invalidating prior tokens (`401`) so the user must re-authenticate to carry the updated `role` claim. On the next request with the new tier, the Lua script reconciles the existing bucket via `tokens + (new_capacity - stored_capacity)` clamped to `[0, new_capacity]`.

---

## 📊 Structured JSON Logging Schema

All five services (`gateway`, `auth-service`, `user-service`, `product-service`, `order-service`) and `uvicorn`/`uvicorn.error` route through `shared/log_utils.py:configure_logging()` (`--no-access-log`), emitting one JSON object per line with secret/token redaction (`Bearer`, `Basic`, `Authorization`, `Cookie`, passwords, URI credentials, and runtime secret env values) and single-line escaped exceptions:

- **Core fields (every line):** `timestamp` (UTC ISO-8601), `level`, `logger`, `service`, `message`, plus optional escaped `exception`.
- **Gateway request-log fields:** `request_id`, `trace_id`, `method`, `route` (template, e.g. `/api/orders/{path}`), `path` (sanitized), `status`, `duration_ms`, `client_ip`, `user_id` (authenticated only), `upstream`, `upstream_status`, `bytes_in`, `bytes_out`, `error_type`, `retry_count`, `breaker_state`.
- **Log levels:** `4xx` client rejections log at `INFO`/`WARNING` (never `ERROR`); `5xx`, Redis outages, and upstream failures log at `WARNING`/`ERROR`.

---

## 📦 Dependency Management (`uv`)

Dependencies are managed in [pyproject.toml](pyproject.toml) and locked cross-platform with SHA-256 hashes in [uv.lock](uv.lock):
- Core + service runtime extras: `gateway`, `auth-service`, `user-service`, `product-service`, `order-service`
- Separated groups: `dev` (ruff, mypy, pip-audit, pre-commit, python-dotenv), `test` (pytest, httpx, coverage), `load` (locust only)

To add or update a dependency:
1. Edit [pyproject.toml](pyproject.toml).
2. Re-lock:
   ```bash
   uv lock
   ```
3. Verify lock parity and vulnerabilities:
   ```bash
   uv lock --check
   make audit
   ```
4. Rebuild affected containers: `docker compose build`.

---

## 🛡️ Edge & Proxy Hardening

### Strict Path & Header Validation (Step 4)
Path validation inspects `scope["raw_path"]` **before** policy lookup and forwarding, **rejecting with `400`** rather than silently rewriting so policy and upstream never disagree:
- Dot-segments (`.`, `..`) including single- and double-encoded forms (`%2e`, `%2E`, `%252e`)
- Encoded slashes/backslashes (`%2f`, `%2F`, `%5c`, `%5C`) and literal `\`
- Empty segments (`//`) and `;` path parameters (none of the gateway routes use them)
- Raw or encoded NUL/control characters (`< 0x20`, `0x7F`), invalid `%` encodings, paths exceeding `MAX_PATH_LENGTH` (`2048`)
- Absolute-form targets, duplicate/malformed `Host` headers, header count `> MAX_HEADER_COUNT` (`100`) or bytes `> MAX_HEADER_BYTES` (`16384`, enforced alongside Uvicorn `--h11-max-incomplete-event-size`)
- Conflicting `Content-Length` + `Transfer-Encoding` or multiple `Content-Length` headers (`400`)

Legitimate percent-encoded characters (e.g., `%20`, `%2B`, UTF-8) and repeated ordered query parameters are forwarded **unchanged byte-for-byte**.

### Header Handling, Gzip & Repeated Headers
- **Hop-by-hop stripping (both directions):** Strips `Connection`, `Keep-Alive`, `Proxy-Authenticate`, `Proxy-Authorization`, `Proxy-Connection`, `TE`, `Trailer`, `Transfer-Encoding`, `Upgrade`, plus every header named inside `Connection`.
- **`Upgrade` / WebSockets:** Unsupported over HTTP; returns **`426 Upgrade Required`** (`Connection: close`).
- **Repeated headers:** Request headers are read from `scope["headers"]` and response headers from `resp.headers.multi_items()` as `(name, value)` lists, preserving multiple `Set-Cookie`, `Cookie`, `Vary`, and `Via` headers.
- **`Content-Encoding` strategy (pass-through):** Responses stream raw wire bytes via `resp.aiter_raw()`, forwarding `Accept-Encoding` as-is (or `identity` when omitted) and keeping upstream `Content-Encoding`/`Content-Length` intact.
- **Redirects & Info Leaks:** `follow_redirects=False`; upstream `Location` headers targeting internal hostnames/ports are rewritten to safe relative paths. `Server` is stripped and `--no-server-header` is enabled.

### Streaming & Body Size Limits
- Shared `httpx.AsyncClient` created in lifespan with explicit `httpx.Limits` (`HTTPX_MAX_CONNECTIONS=200`, `HTTPX_MAX_KEEPALIVE_CONNECTIONS=50`, `HTTPX_KEEPALIVE_EXPIRY_SEC=30.0`).
- Requests with bodies stream cleanly and enforce `MAX_REQUEST_BODY_BYTES` (`1048576` = 1 MiB, configurable globally or per-route) both via early `Content-Length` check and live byte counting (`413 Payload Too Large`).
- Optional `MAX_RESPONSE_BODY_BYTES` guard defaults to `0` (disabled).
- Upstream `httpx.Response` objects are always closed in `finally` (including on `http.disconnect`).

### Upstream Error Mapping
All proxy exceptions pass through a single mapper (`gateway/proxy/resilience.py`), returning generic JSON + `X-Request-ID` with real errors logged sanitized:

| Condition | Status | Notes |
|---|---|---|
| Connection refused / DNS failure / no route | `503` | Includes `Retry-After` |
| Connect timeout | `504` | Chosen over 503; logged server-side |
| Read / write timeout, total deadline exceeded | `504` | |
| Pool exhausted (`PoolTimeout`) / bulkhead full | `503` | Includes `Retry-After` |
| Upstream circuit breaker open | `503` | Includes `Retry-After` = remaining cooldown |
| Protocol error / dropped connection / malformed upstream response | `502` | |
| Upstream `5xx` (when non-retryable or retries exhausted) | Upstream status | Passed through unchanged |
| Request body too large | `413` | |
| Client disconnected | — | Aborts stream, cleans up connection, logged at debug |

### Per-Route Timeouts, Retries, Bulkheads & Circuit Breakers
- **Bulkhead:** Per-upstream `asyncio.Semaphore(UPSTREAM_MAX_CONCURRENCY)` with bounded wait (`UPSTREAM_QUEUE_TIMEOUT_SEC`), returning `503` + `Retry-After` on saturation.
- **Conservative Retries:** Only idempotent methods without streamed bodies (`GET`, `HEAD`, `OPTIONS`; `PUT`/`DELETE` only if opted in via `retry_methods`) on connect errors or upstream `502`/`503`/`504` before any bytes are sent to the client. Full-jitter exponential backoff, capped by `total_deadline` and a token-bucket **retry budget** (`UPSTREAM_RETRY_BUDGET_RATIO=0.2`).
- **Per-Upstream Circuit Breaker:** In-process `closed` → `open` → `half_open` (single probe), counting connect errors, timeouts, and `5xx` (never `4xx`). Exposed alongside `in_flight` and retry/error counters on `GET /` and `GET /health` using logical upstream names only.

### Forwarding & W3C Trace Context
- **`X-Forwarded-For`:** Untrusted peers have any client-supplied header replaced with the socket peer IP; trusted proxies (`TRUSTED_PROXIES`) have the validated chain extended with the peer IP.
- **`X-Forwarded-Proto`, `X-Forwarded-Host`, `X-Forwarded-Port`:** Derived from the actual connection unless the peer is a trusted proxy. (RFC 7239 `Forwarded` is not emitted alongside `X-Forwarded-*` to avoid conflicting values.)
- **`X-Request-ID` & W3C `traceparent`/`tracestate`:** Valid `traceparent` headers preserve `trace_id` with a fresh 16-hex `span_id` per hop/retry attempt; invalid or absent headers start a fresh trace and drop `tracestate`. `trace_id` is included in structured JSON logs alongside `request_id`.
- **Identity Contract:** Inbound `X-User-*`, `X-Gateway-*`, `X-Real-IP`, `X-Internal-Auth` are stripped on every route; gateway injects `X-Request-ID`, `X-Real-IP`, `X-Internal-Auth` everywhere and `X-User-Id` / `X-User-Role` only on authenticated protected routes.

---

## 🔐 Token Lifecycle & Auth Service
- Shared HS256 JWT validation/issuance (`shared/jwt_utils.py`): requires `exp`, `sub`, `iat`, `iss`, `aud`, `jti`; 15-min default access TTL (`900s`).
- `POST /auth/refresh` rotates SHA-256 hashed 384-bit refresh tokens atomically and revokes the entire family on token reuse.
- `POST /auth/logout` denylists `jwt:deny:{jti}` in Redis (`REVOCATION_FAIL_MODE=closed`); `POST /auth/logout-all` and `PATCH /auth/users/{id}/role` advance `user:tokens_valid_after:{user_id}`.
- Non-blocking bounded bcrypt (`asyncio.to_thread` + `Semaphore`), NFKC/lowercased unique index (`409` on race), `HMAC-SHA256`+pepper pre-hash (`hash_version=2`) with transparent legacy migration, timing-equalized login, and exponential `(IP + username)` lockout.

---

## 🔄 Edge Idempotency & Distributed Order Saga (Kafka + Celery)

- **Edge `Idempotency-Key` Middleware ([`gateway/middleware/idempotency.py`](gateway/middleware/idempotency.py)):** Mutating requests (`POST`, `PUT`, `PATCH`) carrying `Idempotency-Key` use an atomic Redis state machine scoped per actor + method + route: concurrent duplicates return `409 Conflict`, mismatched request body digests return `422 Unprocessable Entity`, transient `5xx` errors release the lock for safe retries, and completed deterministic responses replay cached status/headers/body with `X-Idempotency-Replayed: true`. Requests without `Idempotency-Key` pass through with zero body buffering.
- **Transactional Outbox & Event Bus ([`shared/saga_events.py`](shared/saga_events.py)):** Domain mutations in `order-service` and `product-service` persist outbox records alongside state updates (`outbox` collection) and flush asynchronously to Apache Kafka (`orders.events`, keyed by `order_id`) with exponential retry backoff across broker outages.
- **Atomic Inventory & Monotonic Fencing Tokens ([`services/product-service/main.py`](services/product-service/main.py)):** Consumes `order.created`, decrements product `stock` atomically (`stock >= quantity`) via `find_one_and_update`, mints a monotonic `fence_token`, and prevents duplicate event processing via `processed_events` unique index (`0` over-allocations).
- **Tier-Routed Celery Payment & Compensating Expiry ([`services/order-service/celery_worker.py`](services/order-service/celery_worker.py)):** `inventory.reserved` triggers payment and delayed TTL expiry (`countdown=ORDER_RESERVATION_TTL_SEC`) tasks routed by gateway-verified `X-User-Role` onto **`orders.priority`** (`premium`/`admin`) vs. **`orders.standard`** (`free`). Unique charge ledger (`payments.order_id`) guarantees `0` double charges, stale `fence_token` workers abort safely, and expiry/exhausted retries emit `inventory.release_requested` to restore stock atomically. Inspect live Saga progression via `GET /api/orders/{order_ref}/events`.

---

## 🧪 Linting, Testing, Load Testing & CI

Tests are split into three isolated layers (see [`tests/README.md`](tests/README.md)) plus a separate Locust package in [`load/README.md`](load/README.md):

```bash
# Lint, format check, typecheck, doc-drift check, and pre-commit
make lint
make typecheck
make docs-check
uv run pre-commit run --all-files

# Layer 1 (default pytest): isolated in-memory unit tests (fakeredis[lua], freezegun, no Docker)
make test
uv run pytest -n 4 --randomly-seed=12345

# Layer 2: in-process gateway + downstream apps against real Redis (DB 15) & gw_test_* MongoDB
make test-integration

# Layer 3: live Docker Compose E2E checks
docker compose -f docker-compose.yml -f docker-compose.e2e.yml up -d --wait
make test-e2e

# Benchmarks & SLA-gated load tests (details and hardware caveat in load/BASELINE.md)
docker compose -f docker-compose.yml -f docker-compose.load.yml up -d --wait
make bench
make load-smoke
```

GitHub Actions (`.github/workflows/ci.yml`) enforces:
1. `lint`: `uv lock --check`, `ruff check`, `ruff format --check`, `mypy shared gateway tests load`, `pre-commit`
2. `test`: parallel unit runs across two random seeds (`--randomly-seed=12345` + `67890`) + Redis/Mongo integration suite with `--cov-fail-under=75` line+branch gate
3. `security`: `gitleaks` secret scan, `pip-audit`, and Trivy container image scan (`HIGH`/`CRITICAL` fixables)
4. `build`: `docker compose config` validation across base, dev, prod, E2E, and load overlays + BuildKit matrix image builds
5. `smoke`: live Compose startup with `docker-compose.e2e.yml` and `pytest -m e2e` validation
6. `load-smoke` (`workflow_dispatch` / weekly `schedule`): headless Locust steady-state SLA check with CSV/HTML artifacts

Dependabot (`.github/dependabot.yml`) tracks weekly updates across `github-actions`, `uv`, and `docker` digests.

---

## 🔧 Troubleshooting

- **Missing or placeholder `.env` error:** Run `cp .env.example .env` and replace every `replace-with-*` secret with generated random strings.
- **Unhealthy container at startup:** Run `docker compose ps` and `docker compose logs <service>`. If `mongodb` is unhealthy on a stale volume from before Pass 1 auth was added, reset volumes once (`docker compose down -v && docker compose up -d --build`).
- **Permission errors on bind mounts or `/app/logs`:** Production containers run as fixed UID/GID `10001` with `read_only: true` and an explicit `/app/logs` `tmpfs`. In dev mode (`make dev`), if local files on Linux fail writes, verify host directory permissions or rely on console JSON logs.
- **CRLF line ending issues on Windows:** `.gitattributes` enforces `LF` on all Python files, Compose YAML, scripts, `Dockerfile`, and `Makefile`. Run `git add --renormalize .` if Windows converted line endings locally.

---

## 📋 Status and Limitations

- **Verified test counts & coverage:** 113 unit tests (including chaos fault-injection) / 5 integration tests / 4 Compose E2E tests (`81.15%` combined line+branch coverage across `gateway`, `shared`, and `services`; passes in parallel `-n 4`, reversed order, and multiple `--randomly-seed` orders; 7/7 manual mutation checks caught). See [`tests/README.md`](tests/README.md) for per-module coverage and known gaps.
- **Measured performance:** Single-worker benchmarks & Locust scenarios are documented in [`load/BASELINE.md`](load/BASELINE.md) (Windows Docker Desktop numbers are indicative only; steady-state load runs `14.28` req/s, `81.0 ms` API p95, `0%` errors).
- **Single-node / single-worker assumptions:** Base `docker-compose.yml` runs 1 worker per service without edge TLS termination, horizontal auto-scaling, or sentinel/cluster failover; multi-worker gateway deployments share Redis rate-limit/revocation state while upstream circuit breakers remain per-process.
- **Known gaps & deliberate exclusions:** HTTP `Upgrade` / WebSockets are rejected (`426`); downstream request/response payload schemas are not merged into gateway OpenAPI; rate limiting uses static configured per-tier/IP token-bucket capacities (`RATE_LIMIT_FAIL_MODE_GENERAL=open` by default, while auth & revocation fail `closed`).
- **Root `/` route:** Retained as an explicit public status alias (`security: []`) alongside `/health`.

---

## ⚙️ Environment Variables Reference

See [.env.example](.env.example) for the complete, commented, CI-checked variable reference (tested automatically by [`tests/unit/test_env_example.py`](tests/unit/test_env_example.py)).

---

## 📄 License

Licensed under the [MIT License](LICENSE).
