import asyncio
import os
from datetime import date, datetime
from uuid import uuid4

import pytest
from httpx import ASGITransport, AsyncClient
from sqlalchemy import delete, text

from app.core.config import Settings
from app.db.models import ScenicSpot, TicketSession
from app.main import create_app
from app.repositories.session_cache_repo import SessionCacheRepository

pytestmark = [
    pytest.mark.skipif(os.getenv("RUN_DB_TESTS") != "1", reason="需设置 RUN_DB_TESTS=1"),
    pytest.mark.asyncio,
]


@pytest.mark.parametrize("mode", ["null_cache", "singleflight", "local_hot"])
async def test_session_cache_redis_db(mode, monkeypatch):
    settings = Settings(
        order_sweep_enabled=False,
        session_cache_mode=mode,
        session_local_cache_ttl_seconds=10,
    )
    app = create_app(settings)
    async with app.router.lifespan_context(app):
        gateway = app.state.db_gateway
        redis = app.state.cache_gateway
        assert gateway is not None, "请配置测试库 DATABASE_URL"
        assert redis is not None, "请配置测试库 REDIS_URL"
        assert await redis.ping()
        info = await redis.client.info("server")
        assert info["redis_version"].startswith("7.4.")
        cache = SessionCacheRepository(redis)
        async with gateway.session() as db, db.begin():
            version = await db.scalar(text("SELECT VERSION()"))
            assert version.startswith("8.4.")
            spot = ScenicSpot(code=f"test-{uuid4().hex}", name="缓存测试景区")
            db.add(spot)
            await db.flush()
            ticket = TicketSession(
                spot_id=spot.id,
                session_date=date(2027, 1, 2),
                time_slot="上午",
                ticket_name="成人票",
                price_cents=5000,
                total_stock=100,
                available_stock=37,
                sale_start_at=datetime(2027, 1, 1, 8),
                sale_end_at=datetime(2027, 1, 2, 10),
            )
            db.add(ticket)
            await db.flush()
            spot_id, session_id = spot.id, ticket.id
            if mode == "null_cache":
                # 使用本次分配后删除的场次编号，避免碰到已有数据。
                await db.delete(ticket)

        try:
            if mode == "singleflight":
                record = await app.state.session_repo.get_session_with_spot(session_id)
                assert record is not None
                await cache.set_session(record, 60)
                assert await cache.get_session(session_id) == ("hit", record)
                # 同步真实读取的返回时点，确保所有请求都处于同一轮未命中。
                barrier = asyncio.Barrier(50)
                original_get = redis.get

                async def concurrent_get(key):
                    value = await original_get(key)
                    await asyncio.wait_for(barrier.wait(), timeout=10)
                    return value

                monkeypatch.setattr(redis, "get", concurrent_get)

            await cache.invalidate(session_id)
            path = f"/api/v2/sessions/{session_id}"
            transport = ASGITransport(app=app)
            async with AsyncClient(transport=transport, base_url="http://test") as client:
                if mode == "local_hot":
                    responses = [await client.get(path), await client.get(path)]
                elif mode == "null_cache":
                    first = await client.get(path)
                    rest = await asyncio.gather(*(client.get(path) for _ in range(29)))
                    responses = [first, *rest]
                else:
                    responses = await asyncio.gather(*(client.get(path) for _ in range(50)))
                metrics = (await client.get("/api/v2/cache/metrics")).json()
                assert metrics["requests"] == len(responses)
                assert metrics["db_fetches"] == 1
                if mode == "null_cache":
                    assert all(r.status_code == 404 for r in responses)
                    assert all(r.json()["code"] == "SESSION_NOT_FOUND" for r in responses)
                    assert metrics["null_hits"] == 29
                    assert await cache.get_session(session_id) == ("null", None)
                else:
                    assert all(r.status_code == 200 for r in responses)
                    assert all(r.json()["available_stock"] == 37 for r in responses)
                    if mode == "singleflight":
                        assert metrics["singleflight_coalesced"] == 49
                    else:
                        assert metrics["local_hits"] == 1
                        assert metrics["redis_hits"] == 0
        finally:
            try:
                await cache.invalidate(session_id)
            finally:
                async with gateway.session() as db, db.begin():
                    await db.execute(delete(TicketSession).where(TicketSession.id == session_id))
                    await db.execute(delete(ScenicSpot).where(ScenicSpot.id == spot_id))
