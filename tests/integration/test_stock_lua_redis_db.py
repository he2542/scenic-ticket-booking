import asyncio
import os
from collections import Counter
from contextlib import AsyncExitStack
from datetime import UTC, date, datetime
from uuid import uuid4

import pytest
import pytest_asyncio
from sqlalchemy import delete, text

from app.core.config import Settings
from app.db.models import ScenicSpot, TicketSession, UserSessionQuota
from app.db.redis import RedisManager
from app.db.session import DatabaseManager
from app.repositories.session_repo import SessionRepository
from app.repositories.stock_lua_repo import StockLuaRepository

pytestmark = [
    pytest.mark.skipif(os.getenv("RUN_DB_TESTS") != "1", reason="需设置 RUN_DB_TESTS=1"),
    pytest.mark.asyncio,
]

NOW_MS = int(datetime(2027, 1, 1, 12, tzinfo=UTC).timestamp() * 1000)


async def concurrent(*calls):
    # 确保异常时所有任务也在清理前结束。
    async with asyncio.TaskGroup() as group:
        tasks = [group.create_task(call) for call in calls]
    return [task.result() for task in tasks]


@pytest_asyncio.fixture
async def stock():
    settings = Settings()
    async with AsyncExitStack() as stack:
        gateway = DatabaseManager(settings)
        stack.push_async_callback(gateway.dispose)
        redis = RedisManager(settings)
        stack.push_async_callback(redis.aclose)
        info = await redis.client.info("server")
        assert info["redis_version"].startswith("7.")
        token = uuid4().hex
        repo = StockLuaRepository(redis, prefix=f"test:{token}:ticket")
        sessions = SessionRepository(gateway)
        requests = []
        orders = []
        async with gateway.session() as db, db.begin():
            version = await db.scalar(text("SELECT VERSION()"))
            assert version.startswith("8.4.")
            spot = ScenicSpot(code=f"test-{token}", name="预扣测试景区")
            db.add(spot)
            await db.flush()
            ticket = TicketSession(
                spot_id=spot.id,
                session_date=date(2027, 1, 2),
                time_slot="上午",
                ticket_name="成人票",
                price_cents=5000,
                total_stock=50,
                available_stock=50,
                per_user_limit=2,
                sale_start_at=datetime(2027, 1, 1, 8),
                sale_end_at=datetime(2027, 1, 2, 10),
            )
            db.add(ticket)
            await db.flush()
            spot_id, sid = spot.id, ticket.id

        try:
            record = await sessions.get_session_with_spot(sid)
            assert record is not None
            await repo.warm_session(record, await sessions.get_session_quotas(sid))

            async def reserve(request_id, uid=1, quantity=1):
                order_no = uuid4().hex
                requests.append(request_id)
                orders.append(order_no)
                return await repo.reserve_atomic(
                    request_id,
                    uid,
                    sid,
                    quantity,
                    NOW_MS,
                    order_no,
                    idem_ttl_seconds=settings.booking_idem_ttl_seconds,
                )

            yield repo, sid, reserve
        finally:
            try:
                await repo.clear_session(sid, requests, orders)
            finally:
                async with gateway.session() as db, db.begin():
                    await db.execute(
                        delete(UserSessionQuota).where(UserSessionQuota.session_id == sid)
                    )
                    await db.execute(delete(TicketSession).where(TicketSession.id == sid))
                    await db.execute(delete(ScenicSpot).where(ScenicSpot.id == spot_id))


async def test_cleanup_preserves_idem_reused_by_another_session(stock, monkeypatch):
    repo, sid, reserve = stock
    assert (await reserve("reused")).code == "OK"
    assert (await reserve("orphan", uid=2)).code == "OK"
    cache = repo.cache
    reused = f"{repo.prefix}:booking:idem:reused"
    orphan = f"{repo.prefix}:booking:idem:orphan"
    replacement = f"BK-new|3|{sid + 1}|1"
    mget = cache.mget

    async def replace_after_read(keys):
        values = await mget(keys)
        # 保留读取时的旧值，在执行清理脚本前模拟其他场次复用该键。
        await cache.set(reused, replacement, ex=60)
        return values

    monkeypatch.setattr(cache, "mget", replace_after_read)
    assert await repo.cleanup_orphan_idems(sid, set()) == 1
    assert await cache.get(reused) == replacement
    assert await cache.get(orphan) is None


async def test_500_users_compete_for_50_tickets(stock):
    repo, sid, reserve = stock
    results = await concurrent(*(reserve(f"req-{uid}", uid) for uid in range(1, 501)))
    assert Counter(r.code for r in results) == {"OK": 50, "OUT_OF_STOCK": 450}
    snapshot = await repo.get_snapshot(sid)
    assert snapshot is not None
    assert snapshot.available_stock == 0
    assert sum(snapshot.quotas.values()) == 50
    assert max(snapshot.quotas.values()) == 1


async def test_20_requests_for_one_user(stock):
    repo, sid, reserve = stock
    results = await concurrent(*(reserve(f"req-{i}") for i in range(20)))
    assert Counter(r.code for r in results) == {"OK": 2, "LIMIT_EXCEEDED": 18}
    snapshot = await repo.get_snapshot(sid)
    assert snapshot is not None
    assert snapshot.available_stock == 48
    assert snapshot.quotas == {1: 2}


async def test_replay_conflict_and_case_sensitive_ids(stock):
    repo, sid, reserve = stock
    results = await concurrent(*(reserve("same") for _ in range(20)))
    assert Counter(r.code for r in results) == {"OK": 1, "REPLAY": 19}
    original = next(r for r in results if r.code == "OK")
    assert original.order_no
    assert {r.order_no for r in results} == {original.order_no}
    assert (await reserve("same", quantity=2)).code == "IDEMPOTENCY_CONFLICT"
    assert (await reserve("same", uid=2)).code == "IDEMPOTENCY_CONFLICT"

    # 使用额度完整的用户，避免限购干扰大小写校验。
    first = await reserve("Req-Case", uid=2)
    second = await reserve("req-case", uid=2)
    assert first.code == second.code == "OK"
    assert first.order_no != second.order_no
    snapshot = await repo.get_snapshot(sid)
    assert snapshot is not None
    assert snapshot.available_stock == 47
    assert snapshot.quotas == {1: 1, 2: 2}


async def test_10_concurrent_releases_restore_once(stock):
    repo, sid, reserve = stock
    order = await reserve("release")
    assert order.code == "OK"
    before = await repo.get_snapshot(sid)
    assert before is not None
    assert before.available_stock == 49
    assert before.quotas == {1: 1}

    released = await concurrent(
        *(repo.release_atomic(order.order_no, 1, sid, 1) for _ in range(10))
    )
    assert released.count(True) == 1
    assert released.count(False) == 9
    after = await repo.get_snapshot(sid)
    assert after is not None
    assert after.available_stock == before.available_stock + 1 == after.total_stock
    assert after.quotas == {1: 0}
