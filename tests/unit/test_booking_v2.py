from datetime import datetime
from unittest.mock import AsyncMock

import pytest
from httpx import ASGITransport, AsyncClient

from app.core.config import Settings
from app.main import create_app
from app.repositories.booking_stream_repo import BookingStreamMessage, StreamEntry
from app.repositories.stock_lua_repo import LuaReserveResult
from app.services.booking_consumer_service import BookingConsumerService
from app.services.booking_v2_service import BookingV2Service

pytestmark = pytest.mark.asyncio
PAYLOAD = {"request_id": "req", "user_id": 1, "session_id": 2, "quantity": 2}


@pytest.fixture
def api():
    settings = Settings(_env_file=None)
    app = create_app(settings)
    stock, stream = AsyncMock(), AsyncMock()
    app.state.booking_v2_service = BookingV2Service(None, stock, stream, None, settings)
    return AsyncClient(transport=ASGITransport(app=app), base_url="http://test"), stock, stream


async def test_accepted_and_replayed(api):
    client, stock, stream = api
    stock.reserve_atomic.return_value = LuaReserveResult("OK", "BK", 8, 3, 500)
    async with client:
        first = await client.post("/api/v2/bookings", json=PAYLOAD)
        assert first.status_code == 202
        order_no = first.json()["order_no"]
        assert first.json() == {**PAYLOAD, "status": "QUEUED", "order_no": order_no}
        stock.reserve_atomic.return_value = LuaReserveResult("REPLAY", order_no)
        replay = await client.post("/api/v2/bookings", json=PAYLOAD)
        assert replay.status_code == 200
        assert replay.json() == first.json()
    stream.publish.assert_awaited_once()
    message = stream.publish.await_args.args[0]
    assert message.order_no == order_no
    assert message.amount_cents == 1000


@pytest.mark.parametrize("code", ["OUT_OF_STOCK", "LIMIT_EXCEEDED"])
async def test_booking_rejected(api, code):
    client, stock, stream = api
    stock.reserve_atomic.return_value = LuaReserveResult(code, "")
    async with client:
        response = await client.post("/api/v2/bookings", json=PAYLOAD)
    assert response.status_code == 409
    assert response.json()["code"] == code
    stream.publish.assert_not_awaited()


async def test_publish_failure_releases_reservation(api):
    client, stock, stream = api
    stock.reserve_atomic.return_value = LuaReserveResult("OK", "BK", 8, 3, 500)
    stream.publish.side_effect = ConnectionError()
    async with client:
        response = await client.post("/api/v2/bookings", json=PAYLOAD)
    assert response.status_code == 503
    assert response.json()["code"] == "QUEUE_UNAVAILABLE"
    order_no = stock.reserve_atomic.await_args.kwargs["order_no"]
    stock.release_atomic.assert_awaited_once_with(order_no=order_no, **PAYLOAD)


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
