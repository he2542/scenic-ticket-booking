"""在已完成迁移的 MySQL 8.4 测试库中验证并发下单。"""

import asyncio
import os
from collections import Counter
from datetime import UTC, datetime, timedelta
from uuid import uuid4

import pytest
from httpx import ASGITransport, AsyncClient
from sqlalchemy import delete, func, select, text

from app.core.config import Settings
from app.db.models import BookingOrder, ScenicSpot, TicketSession, UserSessionQuota
from app.main import create_app

pytestmark = [
    pytest.mark.skipif(os.getenv("RUN_DB_TESTS") != "1", reason="需设置 RUN_DB_TESTS=1"),
    pytest.mark.asyncio,
]


@pytest.mark.parametrize(
    ("users", "stock", "limit", "key_mode", "expected", "error"),
    [
        (range(1, 101), 20, 1, "unique", {201: 20, 409: 80}, "OUT_OF_STOCK"),
        ([1] * 10, 20, 2, "unique", {201: 2, 409: 8}, "LIMIT_EXCEEDED"),
        ([1] * 10, 20, 10, "replay", {201: 1, 200: 9}, None),
        ([1, 1], 20, 2, "case", {201: 2}, None),
    ],
    ids=["stock", "quota", "idempotency", "request-id-case-sensitive"],
)
async def test_concurrent_bookings(users, stock, limit, key_mode, expected, error):
    app = create_app(Settings(order_sweep_enabled=False))
    async with app.router.lifespan_context(app):
        gateway = app.state.db_gateway
        assert gateway is not None, "请配置测试库 DATABASE_URL"
        now = datetime.now(UTC).replace(tzinfo=None)
        async with gateway.session() as db, db.begin():
            version = await db.scalar(text("SELECT VERSION()"))
            assert version.startswith("8.4."), version
            spot = ScenicSpot(code=f"test-{uuid4().hex}", name="并发测试景区")
            db.add(spot)
            await db.flush()
            ticket = TicketSession(
                spot_id=spot.id,
                session_date=now.date(),
                time_slot="全天",
                ticket_name="成人票",
                price_cents=5000,
                total_stock=stock,
                available_stock=stock,
                per_user_limit=limit,
                sale_start_at=now - timedelta(hours=1),
                sale_end_at=now + timedelta(hours=1),
            )
            db.add(ticket)
            await db.flush()
            spot_id, session_id = spot.id, ticket.id

        try:
            key = uuid4().hex
            if key_mode == "case":
                keys = [f"Req-Case-{key}", f"req-case-{key}"]
            elif key_mode == "replay":
                keys = [key] * len(users)
            else:
                keys = [uuid4().hex for _ in users]
            payloads = [
                {
                    "request_id": request_id,
                    "user_id": user_id,
                    "session_id": session_id,
                    "quantity": 1,
                }
                for user_id, request_id in zip(users, keys, strict=True)
            ]
            transport = ASGITransport(app=app, raise_app_exceptions=False)
            async with AsyncClient(transport=transport, base_url="http://test") as client:
                responses = await asyncio.gather(
                    *(client.post("/api/v1/bookings", json=body) for body in payloads)
                )
                assert Counter(r.status_code for r in responses) == expected
                for response in responses:
                    if response.status_code == 409:
                        assert response.json()["code"] == error
                if key_mode == "case":
                    assert len({r.json()["order_no"] for r in responses}) == 2
                if key_mode == "replay":
                    numbers = {r.json()["order_no"] for r in responses}
                    assert len(numbers) == 1
                    conflict = await client.post(
                        "/api/v1/bookings", json={**payloads[0], "quantity": 2}
                    )
                    assert conflict.status_code == 409
                    assert conflict.json()["code"] == "IDEMPOTENCY_CONFLICT"

            async with gateway.session() as db:
                saved = await db.get(TicketSession, session_id)
                count, sold = (
                    await db.execute(
                        select(func.count(), func.sum(BookingOrder.quantity)).where(
                            BookingOrder.session_id == session_id
                        )
                    )
                ).one()
                assert count == sold == expected[201]
                assert saved.available_stock == stock - expected[201]
                assert saved.total_stock == saved.available_stock + sold
                quotas = await db.execute(
                    select(UserSessionQuota.user_id, UserSessionQuota.booked_qty).where(
                        UserSessionQuota.session_id == session_id
                    )
                )
                booked = dict(quotas.all())
                assert sum(booked.values()) == sold
                if len(set(users)) == 1:
                    assert booked == {1: expected[201]}
                if key_mode == "replay":
                    order = await db.scalar(
                        select(BookingOrder).where(BookingOrder.session_id == session_id)
                    )
                    assert order.order_no in numbers
                    assert order.request_id == key
        finally:
            async with gateway.session() as db, db.begin():
                for model in (BookingOrder, UserSessionQuota):
                    await db.execute(delete(model).where(model.session_id == session_id))
                await db.execute(delete(TicketSession).where(TicketSession.id == session_id))
                await db.execute(delete(ScenicSpot).where(ScenicSpot.id == spot_id))
