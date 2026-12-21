# Test Suite Architecture

The tests are organized into three isolated layers plus a separate load-testing package in `../load/`:

| Layer | Directory | Marker | Dependencies | Default `pytest`? |
|---|---|---|---|---|
| **Unit** | `tests/unit/` | `unit` | In-memory only (`fakeredis[lua]`, `freezegun`, `ASGITransport`, `FakeUpstreamTransport`) | **Yes** (`-m unit` in `pyproject.toml`) |
| **Integration** | `tests/integration/` | `integration` | In-process gateway + service FastAPI apps wired to real Redis (DB `15`) and ephemeral `gw_test_<rand>` MongoDB | Opt-in (`pytest -m integration`) |
| **End-to-End** | `tests/e2e/` | `e2e` | Live Docker Compose stack reached over HTTP (`GATEWAY_URL`) | Opt-in (`pytest -m e2e`) |

## Measured Inventory, Coverage & Repeatability

- **Test counts:** `113` unit (including edge Idempotency & Saga chaos/fault-injection suites) / `5` integration / `4` Compose E2E (`122` total).
- **Combined line + branch coverage** (`gateway` + `shared` + `services` under `unit` via `pytest --cov` with `branch = true`): **`81.15%`** overall across `2838` statements and `924` branches (key modules: `gateway/config/settings.py` `100%`, `gateway/middleware/asgi.py` `96%`, `gateway/proxy/resilience.py` `95%`, `gateway/routes/openapi_spec.py` `94%`, `shared/log_utils.py` `92%`, `gateway/proxy/headers.py` `90%`, `gateway/routes/routes_config.py` `90%`, `gateway/middleware/idempotency.py` `88%`, `gateway/proxy/forwarder.py` `87%`, `gateway/main.py` `86%`, `gateway/middleware/rate_limiter.py` `81%`, `shared/jwt_utils.py` `73%`, `gateway/middleware/auth.py` `71%`, `services/product-service/main.py` `70%`, `shared/saga_events.py` `70%`, `services/order-service/main.py` `66%`).
- **Repeatability:** Unit suite passes across default random order, multiple fixed seeds (`--randomly-seed=12345`, `--randomly-seed=67890`), reversed file order, parallel workers (`-n 4`), and with Compose containers stopped (`docker compose down`).
- **Mutation spot-checks:** 7/7 intentional regressions (Lua no-decrement, segment boundary mismatch, auth bypass, header-spoofing leak, IP-keyed user bucket, timeout->500, Redis-closed->500) failed the suite as expected.
- **Known gaps:** WebSockets/`Upgrade` only test rejection (`426`, by design); `shared/uvicorn_runner.py` (`0%` in pytest because it uses `os.execvp`) and `shared/mongo_utils.py` retry loops (`39%` in integration) are exercised at container boot rather than unit tests; multi-replica circuit-breaker behavior is not tested (`1` worker default).

## Safety Guards

`tests/helpers/guards.py` strictly forbids cleanup against production infrastructure:
- `assert_safe_test_redis()` requires an allowlisted test hostname (`127.0.0.1`, `localhost`, `::1`, `redis`, `test-redis`, or `TEST_REDIS_HOST_ALLOWLIST`) **and** a non-zero DB index (`db >= 1`, default `/15`). Cleanup deletes only keys matching a test-run prefix via `SCAN` + `DEL` (never `FLUSHDB`/`FLUSHALL`).
- `assert_safe_test_mongo()` allows `drop_database()` **only** when the database name starts with `gw_test_` and is never `auth_db`, `user_db`, `product_db`, `order_db`, `admin`, `local`, or `config`.

## Running Tests

```powershell
# Default: isolated in-memory unit tests (no Docker/network required)
uv run pytest

# Parallel + random seed verification
uv run pytest -n 4 --randomly-seed=12345

# Coverage report (line + branch, fails under 75%)
uv run pytest -n 4 --cov --cov-report=term-missing --cov-fail-under=75

# Integration tests (auto-skips cleanly if Redis/Mongo are unreachable)
uv run pytest -m integration -v

# Live Docker Compose E2E tests (auto-skips cleanly if GATEWAY_URL is unreachable)
docker compose -f docker-compose.yml -f docker-compose.e2e.yml up -d --wait
$env:E2E_TRUSTED_PROXY="true"; uv run pytest -m e2e -v
```
