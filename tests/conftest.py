"""Root pytest configuration: sys.path setup, safe ephemeral test secrets, unique test identities."""

from __future__ import annotations

import ipaddress
import os
import secrets
import sys
import uuid
from pathlib import Path

import pytest

PROJECT_ROOT = Path(__file__).resolve().parent.parent
GATEWAY_DIR = str(PROJECT_ROOT / "gateway")

for _path in (str(PROJECT_ROOT), GATEWAY_DIR):
    if _path not in sys.path:
        sys.path.insert(0, _path)

# Unit tests run cleanly without a .env file; generate ephemeral non-static test secrets if unset.
os.environ.setdefault("JWT_SECRET", secrets.token_urlsafe(48))
os.environ.setdefault("INTERNAL_AUTH_SECRET", secrets.token_urlsafe(48))
os.environ.setdefault("PASSWORD_PEPPER", secrets.token_urlsafe(32))
os.environ.setdefault("BCRYPT_COST_FACTOR", "4")
os.environ.setdefault("REDIS_URL", f"redis://:{secrets.token_urlsafe(16)}@127.0.0.1:6379/15")
os.environ.setdefault(
    "MONGO_URI",
    f"mongodb://root:{secrets.token_urlsafe(16)}@127.0.0.1:27017/gw_test_default?authSource=admin",
)


def _worker_ip_base(worker_id: str) -> int:
    if not worker_id or worker_id == "master" or not worker_id.startswith("gw"):
        return 0
    try:
        idx = int(worker_id[2:])
    except ValueError:
        idx = abs(hash(worker_id)) % 16
    return (idx % 60) * 1000


_TEST_NET_INT = int(ipaddress.IPv4Address("198.51.100.1"))
_ip_counter = 0


def next_unique_test_ip(worker_id: str = "master") -> str:
    """Allocate a globally unique public-syntax TEST-NET-2 IP for test isolation."""
    global _ip_counter
    _ip_counter += 1
    offset = (_worker_ip_base(worker_id) + _ip_counter) % 60000
    # Encode into 203.0.113.0/24 or 198.51.100.0/24 avoiding .0/.255 network/broadcast feel
    octet_3 = (offset // 250) % 254
    octet_4 = (offset % 250) + 1
    return f"100.64.{octet_3}.{octet_4}"


@pytest.fixture
def unique_ip(request: pytest.FixtureRequest) -> str:
    worker_id = getattr(request.config, "workerinput", {}).get("workerid", "master")
    return next_unique_test_ip(worker_id)


@pytest.fixture
def unique_user() -> tuple[str, str]:
    suffix = uuid.uuid4().hex[:12]
    return f"usr_{suffix}", f"P@ssw0rd!_{suffix}"
