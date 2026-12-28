from datetime import datetime, timedelta, timezone
from unittest.mock import AsyncMock

import pytest
from httpx import ASGITransport, AsyncClient

from app.core.config import Settings
from app.main import create_app
from app.repositories.booking_stream_repo import (
    BookingStreamMessage,
    BookingStreamRepository,
    StreamEntry,
)
from app.repositories.stock_lua_repo import LuaReserveResult, StockLuaRepository
from app.services.booking_consumer_service import BookingConsumerService
from app.services.booking_v2_service import BookingV2Service

pytestmark = pytest.mark.asyncio
PAYLOAD = {"request_id": "req", "user_id": 1, "session_id": 2, "quantity": 2}


@pytest.fixture
def api():
    settings = Settings(_env_file=None, order_expire_seconds=90)
    app = create_app(settings)
    stock, stream = AsyncMock(), AsyncMock()
    stream.stream_key = "orders-test"
    app.state.booking_v2_service = BookingV2Service(None, stock, stream, None, settings)
    return AsyncClient(transport=ASGITransport(app=app), base_url="http://test"), stock, stream


async def test_accepted_and_replayed(api):
    client, stock, stream = api
    stock.reserve_atomic.return_value = LuaReserveResult("OK", "BK", 8, 3, 500, "12-0")
    async with client:
        first = await client.post("/api/v2/bookings", json=PAYLOAD)
        assert first.status_code == 202
        order_no = first.json()["order_no"]
        assert first.json() == {**PAYLOAD, "status": "QUEUED", "order_no": order_no}
        stock.reserve_atomic.return_value = LuaReserveResult("REPLAY", order_no)
        replay = await client.post("/api/v2/bookings", json=PAYLOAD)
        assert replay.status_code == 200
        assert replay.json() == first.json()
    stream.publish.assert_not_called()
    kwargs = stock.reserve_atomic.await_args_list[0].kwargs
    assert kwargs["order_no"] == order_no
    assert kwargs["stream_key"] == stream.stream_key
    created = kwargs["created_at"]
    assert created.tzinfo is None and created.microsecond % 1000 == 0
    assert created == datetime(1970, 1, 1) + timedelta(milliseconds=kwargs["now_ms"])
    assert kwargs["expire_at"] == created + timedelta(seconds=90)


@pytest.mark.parametrize("code", ["OUT_OF_STOCK", "LIMIT_EXCEEDED"])
async def test_booking_rejected(api, code):
    client, stock, stream = api
    stock.reserve_atomic.return_value = LuaReserveResult(code, "")
    async with client:
        response = await client.post("/api/v2/bookings", json=PAYLOAD)
    assert response.status_code == 409
    assert response.json()["code"] == code
    stream.publish.assert_not_awaited()


async def test_reserve_failure_returns_503_without_release(api):
    client, stock, stream = api
    stock.reserve_atomic.side_effect = ConnectionError()
    async with client:
        response = await client.post("/api/v2/bookings", json=PAYLOAD)
    assert response.status_code == 503
    assert response.json()["code"] == "QUEUE_UNAVAILABLE"
    stream.publish.assert_not_called()
    stock.release_atomic.assert_not_called()


async def test_atomic_stream_arguments_and_result():
    cache = AsyncMock()
    stock = StockLuaRepository(cache)
    params = {**PAYLOAD, "now_ms": 123, "order_no": "BK", "stream_key": "orders"}
    created = datetime(2027, 1, 1, 8, 0, 0, 123456, tzinfo=timezone(timedelta(hours=8)))
    with pytest.raises(ValueError):
        await stock.reserve_atomic(**params, created_at=created)
    with pytest.raises(ValueError):
        await stock.reserve_atomic(**params, expire_at=created)
    cache.eval.assert_not_called()
    cache.eval.return_value = ["OK", "BK", "8", "3", "500", "12-0"]
    result = await stock.reserve_atomic(
        **params, created_at=created, expire_at=created + timedelta(minutes=5)
    )
    assert result == LuaReserveResult("OK", "BK", 8, 3, 500, "12-0")
    args = cache.eval.await_args.args
    assert args[1] == 4 and args[5] == "orders"
    assert args[-3:] == ("req", "2027-01-01T00:00:00.123", "2027-01-01T00:05:00.123")


async def test_read_batch_claims_idle_entries_before_new_messages():
    cache = AsyncMock()
    stream = BookingStreamRepository(cache, "orders", "dlq", "workers", claim_idle_ms=700)
    cache.xreadgroup.return_value = [("orders", [])]
    fields = {
        **{key: str(value) for key, value in PAYLOAD.items()},
        "order_no": "BK", "spot_id": "3", "amount_cents": "1000",
        "created_at": "2027-01-01T00:00:00.000", "expire_at": "2027-01-01T00:05:00.000",
        "attempt": "0",
    }
    cache.xautoclaim.return_value = [("1-0", None), ("2-0", {}), ("3-0", fields)]
    entries = await stream.read_batch("worker-live", count=3)
    cache.xreadgroup.assert_awaited_once_with(
        "workers", "worker-live", {"orders": "0"}, count=3, block=None
    )
    cache.xautoclaim.assert_awaited_once_with(
        "orders", "workers", "worker-live", 700, start_id="0-0", count=3
    )
    assert [entry.entry_id for entry in entries] == ["3-0"]
    assert entries[0].message.amount_cents == 1000
    cache.xack.assert_any_await("orders", "workers", "1-0")
    cache.xack.assert_any_await("orders", "workers", "2-0")
    cache.xadd.assert_awaited_once()
    assert cache.xadd.await_args.args[1]["origin_entry_id"] == "2-0"


async def test_consumer_retries_then_dead_letters():
    db, stream = AsyncMock(), AsyncMock()
    db.persist_async_order.side_effect = ValueError("坏消息")
    entries = [
        StreamEntry(
            f"{i}-0",
            BookingStreamMessage(
                **PAYLOAD, order_no="BK", spot_id=3, amount_cents=1000,
                expire_at=datetime(2027, 1, 2), created_at=datetime(2027, 1, 1), attempt=i,
            ),
        )
        for i in range(3)
    ]
    stream.read_batch.side_effect = [[entry] for entry in entries] + [[]]
    stats = await BookingConsumerService(db, stream).drain_until_empty("worker")
    assert stats == {"processed": 3, "created": 0, "deduplicated": 0, "retried": 2, "dlq": 1}
    assert stream.republish_retry.await_count == 2
    stream.send_to_dlq.assert_awaited_once_with(entries[-1], "坏消息")
    stream.ack.assert_not_awaited()
