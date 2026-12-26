"""实测余票缓存从 Cache Aside 到空值缓存、Singleflight 的穿透与击穿对照指标。"""

import asyncio
import json
import sys
from datetime import date, datetime
from pathlib import Path
from uuid import uuid4

from httpx import ASGITransport, AsyncClient
from sqlalchemy import delete

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from app.core.config import Settings
from app.db.models import ScenicSpot, TicketSession
from app.main import create_app
from app.repositories.session_cache_repo import SessionCacheRepository


async def run_penetration(mode: str, missing_id: int, total: int = 200) -> dict:
    settings = Settings(order_sweep_enabled=False, session_cache_mode=mode)
    app = create_app(settings)
    async with app.router.lifespan_context(app):
        cache = SessionCacheRepository(app.state.cache_gateway)
        await cache.invalidate(missing_id)
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            # 首次触发查询并落入空值缓存（若启用），随后并发穿透压测。
            first = await client.get(f"/api/v2/sessions/{missing_id}")
            assert first.status_code == 404
            rest = await asyncio.gather(
                *(client.get(f"/api/v2/sessions/{missing_id}") for _ in range(total - 1))
            )
            assert all(r.status_code == 404 for r in rest)
            metrics = (await client.get("/api/v2/cache/metrics")).json()
        await cache.invalidate(missing_id)
        return metrics


async def run_breakdown(mode: str, session_id: int, concurrency: int = 50) -> dict:
    settings = Settings(order_sweep_enabled=False, session_cache_mode=mode)
    app = create_app(settings)
    async with app.router.lifespan_context(app):
        redis = app.state.cache_gateway
        cache = SessionCacheRepository(redis)
        await cache.invalidate(session_id)

        # 对齐全部并发请求的 Redis 未命中返回时点，准确复现热 Key 过期瞬间惊群。
        barrier = asyncio.Barrier(concurrency)
        original_get = redis.get

        async def synced_get(key: str):
            val = await original_get(key)
            await asyncio.wait_for(barrier.wait(), timeout=10)
            return val

        redis.get = synced_get  # type: ignore[method-assign]
        try:
            async with AsyncClient(
                transport=ASGITransport(app=app), base_url="http://test"
            ) as client:
                responses = await asyncio.gather(
                    *(client.get(f"/api/v2/sessions/{session_id}") for _ in range(concurrency))
                )
                assert all(r.status_code == 200 for r in responses)
                metrics = (await client.get("/api/v2/cache/metrics")).json()
        finally:
            redis.get = original_get  # type: ignore[method-assign]
            await cache.invalidate(session_id)
        return metrics


async def main() -> None:
    setup_app = create_app(Settings(order_sweep_enabled=False))
    async with setup_app.router.lifespan_context(setup_app):
        gateway = setup_app.state.db_gateway
        assert gateway is not None
        async with gateway.session() as db, db.begin():
            spot = ScenicSpot(code=f"cache-bench-{uuid4().hex[:8]}", name="缓存演进对照景区")
            db.add(spot)
            await db.flush()
            ticket = TicketSession(
                spot_id=spot.id,
                session_date=date(2099, 3, 1),
                time_slot="09:00-12:00",
                ticket_name="缓存演进票",
                price_cents=8800,
                total_stock=1000,
                available_stock=1000,
                sale_start_at=datetime(2099, 1, 1, 0, 0),
                sale_end_at=datetime(2099, 12, 31, 23, 59),
            )
            db.add(ticket)
            await db.flush()
            spot_id, session_id = spot.id, ticket.id
            missing_id = session_id + 999999

    try:
        report = {
            "penetration_200": {
                "cache_aside": await run_penetration("cache_aside", missing_id, 200),
                "null_cache": await run_penetration("null_cache", missing_id, 200),
            },
            "breakdown_50_concurrent": {
                "null_cache_no_singleflight": await run_breakdown("null_cache", session_id, 50),
                "singleflight": await run_breakdown("singleflight", session_id, 50),
            },
        }
        print(json.dumps(report, ensure_ascii=False, indent=2))
    finally:
        cleanup_app = create_app(Settings(order_sweep_enabled=False))
        async with cleanup_app.router.lifespan_context(cleanup_app):
            async with cleanup_app.state.db_gateway.session() as db, db.begin():
                await db.execute(delete(TicketSession).where(TicketSession.id == session_id))
                await db.execute(delete(ScenicSpot).where(ScenicSpot.id == spot_id))


if __name__ == "__main__":
    asyncio.run(main())
