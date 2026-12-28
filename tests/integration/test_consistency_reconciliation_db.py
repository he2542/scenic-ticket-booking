"""在独立的 MySQL 8.4 和 Redis 7.4 上验证超时回补、漏入队和消费者崩溃补偿。"""

import asyncio
import os
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from time import time_ns
from unittest.mock import AsyncMock

import pytest
from httpx import ASGITransport, AsyncClient

from app.core.order_status import OrderStatus
from app.repositories.stock_lua_repo import StockLuaRepository
from app.services.booking_consumer_service import BookingConsumerService
from app.services.booking_service import cancel_order, close_expired_orders
from app.services.reconciliation_service import ReconciliationService
from tests.integration.booking_cases import booking_case, check_sweep_scope

pytestmark = [
    pytest.mark.skipif(os.getenv("RUN_DB_TESTS") != "1", reason="需设置 RUN_DB_TESTS=1"),
    pytest.mark.asyncio,
]


@asynccontextmanager
async def _scenario(stock=3, expire_seconds=300):
    async with booking_case(claim_idle_ms=0, stock=stock, expire_seconds=expire_seconds) as case:
        app, tag, _, sid, request_ids, order_nos = case
        state = app.state
        mysql_version = state.db_gateway.engine.dialect.server_version_info
        redis_version = (await state.cache_gateway.client.info("server"))["redis_version"]
        assert mysql_version[:2] == (8, 4), mysql_version
        assert redis_version.startswith("7."), redis_version
        consumer = BookingConsumerService(state.booking_repo, state.booking_stream_repo)
        service = ReconciliationService(
            state.session_repo,
            state.booking_repo,
            state.stock_lua_repo,
            consumer,
            state.session_cache_repo,
        )
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as http:

            async def submit(uid, request_id=None):
                rid = request_id or f"check-{tag}-{uid}"
                request_ids.append(rid)
                response = await http.post(
                    "/api/v2/bookings",
                    json={"request_id": rid, "user_id": uid, "session_id": sid, "quantity": 1},
                )
                assert response.status_code == 202, response.text
                order_no = response.json()["order_no"]
                order_nos.append(order_no)
                return order_no

            yield state, sid, submit, consumer, service, request_ids


async def _drain(consumer, expected):
    stats = await consumer.drain_until_empty("worker-live")
    assert stats["created"] == expected
    assert stats["retried"] == stats["dlq"] == 0


async def _pay(repo, orders):
    for order_no in orders:
        assert (await repo.pay_order(order_no)).status == OrderStatus.PAID


async def _assert_final(service, sid, total, paid):
    report = await service.reconcile_session(sid, expect_no_pending=True)
    assert report.ok, report.failures
    assert report.mysql_pending_qty == 0
    assert report.mysql_paid_qty == paid
    assert report.mysql_total_stock == total == report.mysql_available_stock + paid
    assert report.redis_available_stock_after + paid == total
    assert report.redis_quota_mismatch_before == 0


async def test_short_window_timeout_dual_release_and_resale():
    async with _scenario(stock=5, expire_seconds=2) as case:
        state, sid, submit, consumer, service, _ = case
        repo, stock = state.booking_repo, state.stock_lua_repo
        orders = [await submit(uid) for uid in range(1, 6)]
        await _drain(consumer, 5)
        await _pay(repo, orders[:2])
        before = await service.reconcile_session(sid)
        assert before.ok and before.mysql_pending_qty == 3
        assert before.mysql_available_stock == before.redis_available_stock_after == 0

        await asyncio.sleep(2.2)
        cutoff = datetime.now(UTC).replace(tzinfo=None)
        await check_sweep_scope(repo, sid, cutoff)
        closed = await close_expired_orders(
            repo, stock_lua_repo=stock, cache_repo=state.session_cache_repo, now=cutoff
        )
        assert closed == 3
        saved = await repo.get_session_reconcile_state(sid)
        assert saved.orders["CLOSED_TIMEOUT"] == {"count": 3, "qty": 3}
        assert saved.active_by_user == saved.quota_by_user == {1: 1, 2: 1}
        released = await service.reconcile_session(sid, expect_no_pending=True)
        assert released.ok and released.mysql_paid_qty == 2
        assert released.mysql_available_stock == released.redis_available_stock_after == 3

        resale = [await submit(uid) for uid in range(6, 9)]
        await _drain(consumer, 3)
        await _pay(repo, resale)
        await _assert_final(service, sid, total=5, paid=5)


async def test_fault_injection_redis_reserved_without_enqueue():
    async with _scenario() as case:
        state, sid, submit, consumer, service, request_ids = case
        repo, stock = state.booking_repo, state.stock_lua_repo
        first = await submit(1)
        await _drain(consumer, 1)
        await _pay(repo, [first])

        # 跳过入队，让两次预扣只在 Redis 留下库存、配额和幂等键。
        requests = {uid: f"orphan-{first}-{uid}" for uid in (2, 3)}
        keys = []
        for uid, rid in requests.items():
            request_ids.append(rid)
            order_no = f"ghost-{sid}-{uid}"
            result = await stock.reserve_atomic(
                rid, uid, sid, 1, time_ns() // 1_000_000, order_no, stream_key=None
            )
            assert result.code == "OK" and result.stream_entry_id is None
            assert await repo.get_order_by_request_id(rid) is None
            key = f"{stock.prefix}:booking:idem:{rid}"
            keys.append(key)
            assert await state.cache_gateway.get(key) == f"{order_no}|{uid}|{sid}|1"
        assert (await state.booking_stream_repo.get_stats()).stream_len == 1

        before = await service.reconcile_session(sid, repair=False)
        assert before.mysql_ok and not before.ok and before.failures
        assert before.redis_stock_diff_before == -2
        assert before.redis_quota_mismatch_before == 2
        fixed = await service.reconcile_session(sid, repair=True)
        assert fixed.repaired and fixed.ok and fixed.orphan_idems_cleaned == 2
        assert fixed.mysql_available_stock == fixed.redis_available_stock_after == 2
        assert (await stock.get_snapshot(sid)).quotas == {1: 1}
        assert await state.cache_gateway.mget(keys) == [None, None]

        retried = [await submit(uid, rid) for uid, rid in requests.items()]
        await _drain(consumer, 2)
        await _pay(repo, retried)
        await _assert_final(service, sid, total=3, paid=3)


async def test_repair_preserves_undelivered_reservation_without_drain():
    async with _scenario() as case:
        state, sid, submit, consumer, service, request_ids = case
        order = await submit(1)
        stock = state.stock_lua_repo
        key = f"{stock.prefix}:booking:idem:{request_ids[0]}"
        before = await stock.get_snapshot(sid)
        assert before.available_stock == 2 and before.quotas == {1: 1}
        assert await state.cache_gateway.get(key) == f"{order}|1|{sid}|1"
        stats = await state.booking_stream_repo.get_stats()
        assert stats.pending_count == 0 and stats.lag == 1

        report = await service.reconcile_session(sid, repair=True, drain_first=False)

        assert report.mysql_ok and not report.ok and not report.repaired
        assert any("pending=0" in msg and "lag=1" in msg for msg in report.failures)
        assert report.orphan_idems_cleaned == 0
        assert await stock.get_snapshot(sid) == before
        assert await state.cache_gateway.get(key) == f"{order}|1|{sid}|1"
        await _drain(consumer, 1)
        assert (await service.reconcile_session(sid)).ok


async def test_fault_injection_consumer_crash_and_cancel_redis_miss():
    async with _scenario() as case:
        state, sid, submit, consumer, service, _ = case
        repo, stream = state.booking_repo, state.booking_stream_repo
        first = await submit(1)
        await _drain(consumer, 1)

        # 消费者拉取两笔后退出，既未落库也未确认。
        pending = [await submit(uid) for uid in (2, 3)]
        entries = await stream.read_batch("worker-dead", count=2, block_ms=None)
        assert [entry.message.order_no for entry in entries] == pending
        assert (await stream.get_stats()).pending_count == 2
        broken = AsyncMock(spec=StockLuaRepository)
        broken.release_atomic.side_effect = ConnectionError("模拟取消时 Redis 断连")
        cancelled = await cancel_order(
            repo, first, stock_lua_repo=broken, cache_repo=state.session_cache_repo
        )
        assert cancelled.status == "CANCELLED"
        broken.release_atomic.assert_awaited_once_with(first, 1, sid, 1)
        saved = await repo.get_session_reconcile_state(sid)
        assert saved.existing_order_nos == {first}
        assert saved.orders == {"CANCELLED": {"count": 1, "qty": 1}}
        assert (await state.session_repo.get_session_with_spot(sid)).available_stock == 3
        assert (await state.stock_lua_repo.get_snapshot(sid)).available_stock == 0

        fixed = await service.reconcile_session(sid, drain_first=True, repair=True)
        assert fixed.ok and fixed.repaired and fixed.drained_orders == 2
        assert fixed.redis_stock_diff_before == -1 and fixed.redis_quota_mismatch_before == 1
        assert fixed.orphan_idems_cleaned == 0
        assert fixed.mysql_available_stock == fixed.redis_available_stock_after == 1
        stats = await stream.get_stats()
        assert stats.pending_count == stats.lag == stats.dlq_len == 0
        assert (await state.stock_lua_repo.get_snapshot(sid)).quotas == {2: 1, 3: 1}

        # 用户 1 用新请求买走最后一张票，再重放旧订单的取消请求。
        second = await submit(1, f"rebuy-{first}")
        assert second != first
        await _drain(consumer, 1)
        before = await state.stock_lua_repo.get_snapshot(sid)
        assert before.available_stock == 0 and before.quotas == {1: 1, 2: 1, 3: 1}
        replay = await cancel_order(repo, first, stock_lua_repo=state.stock_lua_repo)
        assert replay == cancelled
        assert await state.stock_lua_repo.get_snapshot(sid) == before
        await _pay(repo, [*pending, second])
        await _assert_final(service, sid, total=3, paid=3)
