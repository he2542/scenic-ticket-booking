import asyncio
from dataclasses import replace
from datetime import date, datetime

import pytest
from fastapi.testclient import TestClient

from app.core.config import Settings
from app.core.exceptions import AppError
from app.main import create_app
from app.repositories.session_cache_repo import SessionCacheRepository
from app.repositories.session_repo import TicketSessionRecord
from app.services.session_cache_service import SessionCacheService

RECORD = TicketSessionRecord(
    session_id=42,
    spot_id=7,
    spot_code="LAKE",
    spot_name="湖畔公园",
    session_date=date(2027, 1, 2),
    time_slot="上午",
    ticket_name="成人票",
    price_cents=5000,
    total_stock=100,
    available_stock=23,
    per_user_limit=2,
    sale_start_at=datetime(2027, 1, 1, 8, 0, 0, 123000),
    sale_end_at=datetime(2027, 1, 2, 10),
    status=1,
)


class FakeSessionRepository:
    def __init__(self, delay=0):
        self.calls = 0
        self.delay = delay

    async def get_session_with_spot(self, session_id):
        self.calls += 1
        if self.delay:
            await asyncio.sleep(self.delay)
        return replace(RECORD, session_id=session_id) if session_id > 0 else None


class FakeCacheGateway:
    def __init__(self):
        self.data = {}
        self.reads = 0
        self.closed = False

    async def ping(self):
        return True

    async def get(self, key):
        self.reads += 1
        return self.data.get(key, (None, None))[0]

    async def set(self, key, value, ex):
        self.data[key] = (value, ex)

    async def delete(self, *keys):
        for key in keys:
            self.data.pop(key, None)

    async def aclose(self):
        self.closed = True


def make_service(mode, delay=0, **options):
    db = FakeSessionRepository(delay)
    cache = FakeCacheGateway()
    settings = Settings(_env_file=None, session_cache_mode=mode, **options)
    return SessionCacheService(db, SessionCacheRepository(cache), settings), db, cache


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("mode", "fetches", "hits"), [("cache_aside", 10, 0), ("null_cache", 1, 9)]
)
async def test_missing(mode, fetches, hits):
    service, db, cache = make_service(mode, session_null_cache_ttl_seconds=15)
    for _ in range(10):
        with pytest.raises(AppError) as error:
            await service.get_session(0)
        assert (error.value.status_code, error.value.code) == (404, "SESSION_NOT_FOUND")
    metrics = service.get_metrics()
    assert db.calls == metrics.db_fetches == fetches
    assert metrics.null_hits == hits
    assert metrics.cache_hit_rate == hits / 10
    assert cache.data == ({"ticket:session:0": ("__NULL__", 15)} if hits else {})


@pytest.mark.asyncio
async def test_singleflight():
    service, db, cache = make_service(
        "singleflight", delay=0.02, session_cache_ttl_seconds=60, session_cache_jitter_seconds=10
    )
    await service.cache_repo.set_session(RECORD, 60)
    await service.cache_repo.invalidate(42)
    results = await asyncio.gather(*(service.get_session(42) for _ in range(50)))
    assert all(r.available_stock == 23 for r in results)
    metrics = service.get_metrics()
    assert metrics.db_fetches == db.calls == 1
    assert metrics.singleflight_coalesced == 49
    assert not service._inflight
    assert 60 <= cache.data["ticket:session:42"][1] <= 70
    assert await service.cache_repo.get_session(42) == ("hit", RECORD)


@pytest.mark.asyncio
async def test_failed_flight_can_retry():
    service, db, _ = make_service("singleflight", delay=0.02)
    results = await asyncio.gather(
        *(service.get_session(0) for _ in range(3)), return_exceptions=True
    )
    assert all(isinstance(e, AppError) and e.status_code == 404 for e in results)
    assert db.calls == 1
    assert not service._inflight
    await service.cache_repo.invalidate(0)
    with pytest.raises(AppError):
        await service.get_session(0)
    assert db.calls == 2


@pytest.mark.asyncio
async def test_local_ttl_and_lru(monkeypatch):
    now = 0.0
    monkeypatch.setattr("app.services.session_cache_service.monotonic", lambda: now)
    service, db, cache = make_service(
        "local_hot", session_local_cache_max_size=2, session_local_cache_ttl_seconds=1.0
    )
    first = await service.get_session(42)
    await service.get_session(43)
    assert await service.get_session(42) == first
    assert cache.reads == db.calls == 2
    assert service.get_metrics().local_hits == 1
    await service.get_session(44)
    await service.get_session(43)
    assert service.get_metrics().redis_hits == 1
    now = 1.1
    await service.get_session(43)
    assert service.get_metrics().redis_hits == 2
    assert cache.reads == 5
    assert db.calls == 3


@pytest.mark.asyncio
async def test_missing_gateways():
    settings = Settings(_env_file=None)
    db = FakeSessionRepository()
    service = SessionCacheService(db, None, settings)
    await service.get_session(42)
    await service.get_session(42)
    assert db.calls == 2
    with pytest.raises(AppError) as error:
        await SessionCacheService(None, None, settings).get_session(42)
    assert (error.value.status_code, error.value.code) == (503, "DB_UNAVAILABLE")


def test_v2_metrics():
    cache = FakeCacheGateway()
    settings = Settings(database_url=None, session_cache_mode="cache_aside")
    app = create_app(settings, cache_gateway=cache)
    with TestClient(app) as client:
        app.state.session_cache_service.session_repo = FakeSessionRepository()
        assert client.get("/api/v2/cache/metrics").json()["cache_hit_rate"] == 0.0
        for _ in range(2):
            response = client.get("/api/v2/sessions/42")
            assert response.status_code == 200
            assert response.json()["available_stock"] == 23
        assert client.get("/api/v2/cache/metrics").json() == {
            "mode": "cache_aside",
            "requests": 2,
            "local_hits": 0,
            "redis_hits": 1,
            "null_hits": 0,
            "db_fetches": 1,
            "singleflight_coalesced": 0,
            "cache_hit_rate": 0.5,
        }
    assert cache.closed
