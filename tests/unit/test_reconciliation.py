from dataclasses import asdict, replace
from datetime import datetime
from unittest.mock import ANY, AsyncMock, call

import pytest

from app.core.exceptions import AppError
from app.core.order_status import OrderStatus
from app.repositories.booking_repo import (
    BookingOrderRecord,
    BookingRepository,
    ClosedOrderInfo,
    SessionReconcileState,
)
from app.repositories.booking_stream_repo import BookingStreamRepository, StreamStats
from app.repositories.cache_gateway import CacheGateway
from app.repositories.session_cache_repo import SessionCacheRepository
from app.repositories.session_repo import SessionRepository, TicketSessionRecord
from app.repositories.stock_lua_repo import RedisStockSnapshot, StockLuaRepository
from app.services.booking_consumer_service import BookingConsumerService
from app.services.booking_service import cancel_order, close_expired_orders
from app.services.reconciliation_service import ReconciliationService

pytestmark = pytest.mark.asyncio
NOW = datetime(2027, 1, 1, 10)
SESSION = TicketSessionRecord(
    session_id=42,
    spot_id=7,
    spot_code="spot",
    spot_name="测试景区",
    session_date=NOW.date(),
    time_slot="上午",
    ticket_name="成人票",
    price_cents=5000,
    total_stock=5,
    available_stock=3,
    per_user_limit=2,
    sale_start_at=NOW,
    sale_end_at=NOW,
    status=1,
)
STATE = SessionReconcileState(
    orders={"PAID": {"count": 1, "qty": 2}},
    active_by_user={8: 2},
    quota_by_user={8: 2},
    existing_order_nos={"BK1"},
)
HEALTHY = RedisStockSnapshot(42, 5, 3, {8: 2, 9: 0})


@pytest.fixture
def service():
    sessions = AsyncMock(spec=SessionRepository)
    sessions.get_session_with_spot.return_value = SESSION
    bookings = AsyncMock(spec=BookingRepository)
    bookings.get_session_reconcile_state.return_value = STATE
    stock = AsyncMock(spec=StockLuaRepository)
    stock.get_snapshot.return_value = HEALTHY
    stock.cleanup_orphan_idems.return_value = 0
    consumer = AsyncMock(spec=BookingConsumerService)
    consumer.stream_repo = AsyncMock(spec=BookingStreamRepository)
    consumer.stream_repo.get_stats.return_value = StreamStats(1, 0, 0, lag=0)
    return ReconciliationService(
        sessions,
        bookings,
        stock,
        consumer,
        AsyncMock(spec=SessionCacheRepository),
    )


@pytest.fixture
def cancelled_order():
    return BookingOrderRecord(
        order_no="BK1",
        request_id="request-1",
        user_id=8,
        spot_id=7,
        session_id=42,
        quantity=2,
        amount_cents=10000,
        status=OrderStatus.CANCELLED,
        expire_at=NOW,
        paid_at=None,
        closed_at=NOW,
        created_at=NOW,
    )


async def test_cancel_keeps_committed_result_when_redis_fails(service, cancelled_order, caplog):
    repo, stock, cache = service.booking_repo, service.stock_lua_repo, service.cache_repo
    repo.cancel_order_with_status.return_value = cancelled_order, True
    stock.release_atomic.side_effect = ConnectionError
    cache.invalidate.side_effect = ConnectionError

    result = await cancel_order(repo, "BK1", stock_lua_repo=stock, cache_repo=cache)

    assert result.status == "CANCELLED" and result.closed_at == NOW
    repo.cancel_order_with_status.assert_awaited_once_with("BK1")
    stock.release_atomic.assert_awaited_once_with("BK1", 8, 42, 2)
    cache.invalidate.assert_awaited_once_with(42)
    assert "库存回补失败" in caplog.text and "缓存失效失败" in caplog.text


async def test_cancel_replay_skips_release_and_invalidation(service, cancelled_order):
    repo, stock, cache = service.booking_repo, service.stock_lua_repo, service.cache_repo
    repo.cancel_order_with_status.return_value = cancelled_order, False

    result = await cancel_order(repo, "BK1", stock_lua_repo=stock, cache_repo=cache)

    assert result.status == "CANCELLED" and result.closed_at == NOW
    stock.release_atomic.assert_not_called()
    cache.invalidate.assert_not_called()


async def test_close_isolates_failures_and_invalidates_once_per_session(service, caplog):
    repo, stock, cache = service.booking_repo, service.stock_lua_repo, service.cache_repo
    repo.close_expired_orders_with_details.return_value = [
        ClosedOrderInfo("BK1", 42, 8, 2),
        ClosedOrderInfo("BK2", 42, 9, 1),
        ClosedOrderInfo("BK3", 43, 8, 1),
    ]
    stock.release_atomic.side_effect = [ConnectionError, True, True]
    cache.invalidate.side_effect = [ConnectionError, None]

    closed = await close_expired_orders(
        repo, limit=5, stock_lua_repo=stock, cache_repo=cache, now=NOW
    )

    assert closed == 3
    repo.close_expired_orders_with_details.assert_awaited_once_with(
        limit=5, now=NOW, session_id=None
    )
    assert stock.release_atomic.await_args_list == [
        call("BK1", 8, 42, 2), call("BK2", 9, 42, 1), call("BK3", 8, 43, 1)
    ]
    assert cache.invalidate.await_count == 2
    cache.invalidate.assert_has_awaits([call(42), call(43)], any_order=True)
    assert "BK1" in caplog.text and "缓存失效失败" in caplog.text


async def test_cleanup_only_deletes_orphans_in_target_session():
    cache = AsyncMock(spec=CacheGateway)
    stock = StockLuaRepository(cache, prefix="test")
    keys = [f"test:booking:idem:{i}" for i in range(6)]
    cache.scan_keys.return_value = keys
    cache.mget.return_value = [
        "BK1|8|42|1", "BK2|9|42|1", "BK3|8|43|1", None, "损坏的值", "BK4|7|42|1"
    ]
    cache.eval.return_value = 1

    assert await stock.cleanup_orphan_idems(42, {"BK1"}) == 1
    cache.scan_keys.assert_awaited_once_with("test:booking:idem:*")
    cache.mget.assert_awaited_once_with(keys)
    cache.eval.assert_awaited_once_with(
        ANY, 2, keys[1], keys[5], "BK2|9|42|1", "BK4|7|42|1"
    )
    cache.delete.assert_not_called()


async def test_cleanup_batches_at_most_500_keys_and_sums_deletions():
    cache = AsyncMock(spec=CacheGateway)
    keys = [f"test:booking:idem:{i}" for i in range(501)]
    values = [f"BK{i}|8|42|1" for i in range(501)]
    cache.scan_keys.return_value = keys
    cache.mget.return_value = values
    cache.eval.side_effect = [499, 1]

    assert await StockLuaRepository(cache, prefix="test").cleanup_orphan_idems(42, set()) == 500
    assert cache.eval.await_args_list == [
        call(ANY, 500, *keys[:500], *values[:500]),
        call(ANY, 1, keys[500], values[500]),
    ]


@pytest.mark.parametrize(
    ("length", "lag", "expected"), [(5, 2, 2), (5, 0, 0), (5, None, 5), (0, None, 0)]
)
async def test_stream_stats_uses_target_group_and_falls_back_to_length(length, lag, expected):
    cache = AsyncMock(spec=CacheGateway)
    cache.xinfo_groups.return_value = [
        {"name": "other", "pending": 9, "lag": 9},
        {"name": "bookings", "pending": 0, "lag": lag},
    ]
    cache.xlen.side_effect = [length, 0]
    stream = BookingStreamRepository(cache, "stream", "dlq", "bookings")

    assert await stream.get_stats() == StreamStats(length, 0, 0, lag=expected)
    cache.xinfo_groups.assert_awaited_once_with("stream")


@pytest.mark.parametrize(
    ("pending", "lag", "drift"), [(1, 0, True), (0, 2, True), (1, 0, False)]
)
async def test_repair_requires_drained_group(service, pending, lag, drift):
    service.consumer_service.stream_repo.get_stats.return_value = StreamStats(3, pending, 0, lag)
    stock = service.stock_lua_repo
    if drift:
        stock.get_snapshot.return_value = RedisStockSnapshot(42, 5, 2, {8: 2, 9: 1})

    report = await service.reconcile_session(42, repair=True)

    assert report.mysql_ok and not report.ok and not report.repaired
    assert any(f"pending={pending}" in msg and f"lag={lag}" in msg for msg in report.failures)
    assert report.orphan_idems_cleaned == 0
    stock.warm_session.assert_not_awaited()
    stock.cleanup_orphan_idems.assert_not_awaited()
    service.cache_repo.invalidate.assert_not_awaited()


async def test_detect_drift_then_repair_and_read_back(service):
    stock = service.stock_lua_repo
    drift = RedisStockSnapshot(42, 5, 1, {8: 1, 9: 3})
    stock.get_snapshot.side_effect = [drift, drift, HEALTHY]
    stock.cleanup_orphan_idems.return_value = 2

    before = await service.reconcile_session(42)
    assert not before.ok and before.mysql_ok and not before.repaired
    assert before.redis_stock_diff_before == -2 and before.redis_quota_mismatch_before == 2
    assert any("余票" in reason for reason in before.failures)
    assert any("配额" in reason for reason in before.failures)
    stock.warm_session.assert_not_awaited()
    stock.cleanup_orphan_idems.assert_not_awaited()
    service.cache_repo.invalidate.assert_not_awaited()

    after = await service.reconcile_session(42, repair=True, expect_no_pending=True)
    assert after.ok and after.repaired and not after.failures
    assert after.redis_stock_diff_before == -2 and after.redis_quota_mismatch_before == 2
    assert after.redis_available_stock_after == 3
    assert asdict(after)["orphan_idems_cleaned"] == 2
    stock.warm_session.assert_awaited_once_with(SESSION, {8: 2}, only_if_missing=False)
    stock.cleanup_orphan_idems.assert_awaited_once_with(42, {"BK1"})
    service.cache_repo.invalidate.assert_awaited_once_with(42)


async def test_cleanup_without_stock_drift(service):
    stock = service.stock_lua_repo
    stock.cleanup_orphan_idems.return_value = 1
    report = await service.reconcile_session(42, repair=True)
    assert report.ok and report.repaired and report.orphan_idems_cleaned == 1
    stock.warm_session.assert_not_awaited()
    service.cache_repo.invalidate.assert_awaited_once_with(42)


async def test_repair_requires_consistent_mysql_even_if_quota_totals_match(service):
    service.booking_repo.get_session_reconcile_state.return_value = replace(
        STATE, quota_by_user={9: 2}
    )
    report = await service.reconcile_session(42, repair=True)
    assert not report.mysql_ok and not report.ok and not report.repaired
    service.stock_lua_repo.warm_session.assert_not_awaited()
    service.stock_lua_repo.cleanup_orphan_idems.assert_not_awaited()


async def test_repair_does_not_hide_failed_readback(service):
    stock = service.stock_lua_repo
    stock.get_snapshot.side_effect = [None, RedisStockSnapshot(42, 5, 3, {9: 2})]
    report = await service.reconcile_session(42, repair=True)
    assert not report.redis_present_before and report.redis_stock_diff_before is None
    assert report.repaired and not report.ok and report.failures
    stock.warm_session.assert_awaited_once_with(SESSION, {8: 2}, only_if_missing=False)


async def test_drain_and_close_multiple_batches_before_checking(service):
    service.consumer_service.drain_until_empty.return_value = {"created": 3, "processed": 4}
    batch = [ClosedOrderInfo(f"BK{i}", 42, i, 1) for i in range(1, 102)]
    close = service.booking_repo.close_expired_orders_with_details
    close.side_effect = [batch[:100], batch[100:]]
    report = await service.reconcile_session(
        42, drain_first=True, close_expired=True, consumer_name="worker", now=NOW
    )
    service.consumer_service.drain_until_empty.assert_awaited_once_with("worker")
    assert close.await_args_list == [call(limit=100, now=NOW, session_id=42)] * 2
    assert report.ok and report.drained_orders == 3 and report.expired_closed == 101


async def test_mysql_only_and_pending_check(service):
    service.stock_lua_repo = None
    service.booking_repo.get_session_reconcile_state.return_value = replace(
        STATE, orders={"PENDING_PAY": {"count": 1, "qty": 2}}
    )
    report = await service.reconcile_session(42)
    assert report.ok and report.redis_available_stock_after is None
    strict = await service.reconcile_session(42, expect_no_pending=True)
    assert not strict.ok and not strict.mysql_ok and strict.mysql_pending_qty == 2


async def test_missing_session(service):
    service.session_repo.get_session_with_spot.return_value = None
    with pytest.raises(AppError) as error:
        await service.reconcile_session(42)
    assert error.value.status_code == 404 and error.value.code == "SESSION_NOT_FOUND"
