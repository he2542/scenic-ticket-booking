"""在已完成迁移的独立 MySQL 8.4 测试库中验证订单状态和库存。"""

import asyncio
import os
from datetime import UTC, datetime, timedelta
from uuid import uuid4

import pytest
import pytest_asyncio
from httpx import ASGITransport, AsyncClient
from sqlalchemy import delete, select, text

from app.core.config import Settings
from app.core.exceptions import AppError
from app.core.order_status import OrderStatus
from app.db.models import BookingOrder, ScenicSpot, TicketSession, UserSessionQuota
from app.main import create_app

pytestmark = [
    pytest.mark.skipif(os.getenv("RUN_DB_TESTS") != "1", reason="需设置 RUN_DB_TESTS=1"),
    pytest.mark.asyncio,
]


@pytest_asyncio.fixture
async def booking():
    app = create_app(Settings(order_sweep_enabled=False))
    async with app.router.lifespan_context(app):
        gateway = app.state.db_gateway
        assert gateway is not None, "请配置测试库 DATABASE_URL"
        now = datetime.now(UTC).replace(tzinfo=None)
        async with gateway.session() as db, db.begin():
            version = await db.scalar(text("SELECT VERSION()"))
            assert version.startswith("8.4."), version
            spot = ScenicSpot(code=f"test-{uuid4().hex}", name="订单测试景区")
            db.add(spot)
            await db.flush()
            ticket = TicketSession(
                spot_id=spot.id,
                session_date=now.date(),
                time_slot="全天",
                ticket_name="成人票",
                price_cents=5000,
                total_stock=20,
                available_stock=20,
                per_user_limit=10,
                sale_start_at=now - timedelta(hours=1),
                sale_end_at=now + timedelta(hours=1),
            )
            db.add(ticket)
            await db.flush()
            spot_id, session_id = spot.id, ticket.id

        try:
            transport = ASGITransport(app=app)
            async with AsyncClient(transport=transport, base_url="http://test") as http:
                yield app.state.booking_repo, session_id, uuid4().int % 10**15 + 1, http
        finally:
            async with gateway.session() as db, db.begin():
                for model in (BookingOrder, UserSessionQuota):
                    await db.execute(delete(model).where(model.session_id == session_id))
                await db.execute(delete(TicketSession).where(TicketSession.id == session_id))
                await db.execute(delete(ScenicSpot).where(ScenicSpot.id == spot_id))


async def _book(repo, session_id, user_id, quantity=1, expire_seconds=300):
    order, created = await repo.create_booking_sync(
        uuid4().hex, user_id, session_id, quantity, expire_seconds
    )
    assert created
    return order


async def _check_sweep_scope(repo, session_id, cutoff):
    # 扫描覆盖全库，避免回补其他用例的订单。
    async with repo.gateway.session() as db:
        other = await db.scalar(
            select(BookingOrder.id)
            .where(
                BookingOrder.session_id != session_id,
                BookingOrder.status == OrderStatus.PENDING_PAY,
                BookingOrder.expire_at <= cutoff,
            )
            .limit(1)
        )
        assert other is None, "测试库中存在其他到期订单，请使用独立测试库"


async def _assert_balance(repo, session_id, expected_quotas):
    async with repo.gateway.session() as db:
        ticket = await db.get(TicketSession, session_id)
        orders = (
            await db.scalars(select(BookingOrder).where(BookingOrder.session_id == session_id))
        ).all()
        assert all(order.status != OrderStatus.PENDING_PAY for order in orders)
        paid_qty = sum(order.quantity for order in orders if order.status == OrderStatus.PAID)
        assert ticket.total_stock == 20 == ticket.available_stock + paid_qty
        quotas = await db.execute(
            select(UserSessionQuota.user_id, UserSessionQuota.booked_qty).where(
                UserSessionQuota.session_id == session_id
            )
        )
        assert dict(quotas.all()) == expected_quotas
        assert sum(expected_quotas.values()) == paid_qty


async def test_cancel_and_pay_idempotency(booking):
    repo, sid, uid, http = booking
    first = await _book(repo, sid, uid, 2)
    path = f"/api/v1/orders/{first.order_no}"
    cancelled = await http.post(f"{path}/cancel")
    assert cancelled.status_code == 200
    assert cancelled.json()["status"] == "CANCELLED"
    assert cancelled.json()["closed_at"] is not None
    assert (await http.post(f"{path}/cancel")).json() == cancelled.json()
    assert (await http.post(f"{path}/pay")).json()["code"] == "INVALID_ORDER_STATE"
    await _assert_balance(repo, sid, {uid: 0})

    second = await _book(repo, sid, uid, 3)
    path = f"/api/v1/orders/{second.order_no}"
    paid = await http.post(f"{path}/pay")
    assert paid.status_code == 200
    assert paid.json()["status"] == "PAID"
    assert paid.json()["paid_at"] is not None
    assert (await http.post(f"{path}/pay")).json() == paid.json()
    conflict = await http.post(f"{path}/cancel")
    assert conflict.status_code == 409
    assert conflict.json()["code"] == "INVALID_ORDER_STATE"
    await _assert_balance(repo, sid, {uid: 3})


async def test_concurrent_sweeps(booking):
    repo, sid, uid, _ = booking
    orders = [await _book(repo, sid, uid + i, i + 1, 1) for i in range(5)]
    for order in orders[:2]:
        await repo.pay_order(order.order_no, now=order.created_at)
    cutoff = max(order.expire_at for order in orders)
    await _check_sweep_scope(repo, sid, cutoff)
    with pytest.raises(AppError) as error:
        await repo.pay_order(orders[-1].order_no, now=cutoff)
    assert error.value.code == "ORDER_EXPIRED"
    counts = await asyncio.gather(*(repo.close_expired_orders(now=cutoff) for _ in range(5)))
    assert sum(counts) == 3
    for order in orders[2:]:
        saved = await repo.get_order_by_order_no(order.order_no)
        assert saved.status == OrderStatus.CLOSED_TIMEOUT
        assert saved.closed_at == cutoff
    await _assert_balance(repo, sid, {uid: 1, uid + 1: 2, uid + 2: 0, uid + 3: 0, uid + 4: 0})


async def test_pay_vs_timeout(booking):
    repo, sid, uid, _ = booking
    order = await _book(repo, sid, uid, 2, 1)
    cutoff = order.expire_at
    await _check_sweep_scope(repo, sid, cutoff)
    # 支付请求在到期前一毫秒发起，关单请求恰好在到期时发起。
    pay_at = cutoff - timedelta(milliseconds=1)

    async def pay():
        try:
            return (await repo.pay_order(order.order_no, now=pay_at)).status
        except AppError as exc:
            assert exc.status_code == 409 and exc.code == "ORDER_EXPIRED"
            return OrderStatus.CLOSED_TIMEOUT

    results = await asyncio.gather(
        *(repo.close_expired_orders(now=cutoff) for _ in range(5)),
        *(pay() for _ in range(5)),
    )
    saved = await repo.get_order_by_order_no(order.order_no)
    assert saved.status in (OrderStatus.PAID, OrderStatus.CLOSED_TIMEOUT)
    assert results[5:] == [saved.status] * 5
    paid = saved.status == OrderStatus.PAID
    assert sum(results[:5]) == (0 if paid else 1)
    assert saved.paid_at == (pay_at if paid else None)
    assert saved.closed_at == (None if paid else cutoff)
    await _assert_balance(repo, sid, {uid: 2 if paid else 0})


async def test_order_cursor_pagination(booking):
    repo, sid, uid, http = booking
    orders = []
    for i in range(5):
        orders.append(await _book(repo, sid, uid))
        # 穿插其他用户订单，验证连续游标翻页严格按 user_id 隔离。
        if i % 2 == 0:
            other = await _book(repo, sid, uid + 1)
            await repo.pay_order(other.order_no)
    for order in orders[::2]:
        await repo.pay_order(order.order_no)

    empty = await http.get("/api/v1/orders/cursor", params={"user_id": uid + 999, "limit": 2})
    assert empty.status_code == 200
    assert empty.json() == {"items": [], "limit": 2, "next_cursor_id": None, "has_more": False}

    async with repo.gateway.session() as db:
        result = await db.execute(
            select(BookingOrder.id, BookingOrder.order_no, BookingOrder.status)
            .where(BookingOrder.user_id == uid)
            .order_by(BookingOrder.id.desc())
        )
        rows = result.all()

    for status, count in [(None, 5), (OrderStatus.PAID, 3), (OrderStatus.PENDING_PAY, 2)]:
        expected = [row for row in rows if status is None or row.status == status]
        assert len(expected) == count
        params = {"user_id": uid, "limit": 2}
        if status is not None:
            params["status"] = status.name
        seen = []
        for start in range(0, count, 2):
            response = await http.get("/api/v1/orders/cursor", params=params)
            assert response.status_code == 200
            body = response.json()
            assert body["limit"] == 2
            assert len(body["items"]) == min(2, count - start)
            seen.extend(item["order_no"] for item in body["items"])
            if start + 2 < count:
                assert body["has_more"] is True
                assert body["next_cursor_id"] == expected[start + 1].id
                params["cursor_id"] = body["next_cursor_id"]
            else:
                assert body["has_more"] is False
                assert body["next_cursor_id"] is None
        assert len(set(seen)) == count
        assert seen == [row.order_no for row in expected]


async def test_order_pages_and_status(booking):
    repo, sid, uid, http = booking
    orders = [await _book(repo, sid, uid) for _ in range(5)]
    for order in orders[::2]:
        await repo.pay_order(order.order_no)
    other = await _book(repo, sid, uid + 1)
    await repo.pay_order(other.order_no)
    cases = [(None, [4, 3, 2, 1, 0]), ("PAID", [4, 2, 0]), ("PENDING_PAY", [3, 1])]
    for status, indices in cases:
        for page in range(1, 5):
            params = {"user_id": uid, "page": page, "page_size": 2}
            if status is not None:
                params["status"] = status
            response = await http.get("/api/v1/orders", params=params)
            assert response.status_code == 200
            body = response.json()
            assert body["total"] == len(indices)
            assert body["page"] == page and body["page_size"] == 2
            expected = [orders[i].order_no for i in indices[(page - 1) * 2 : page * 2]]
            assert [item["order_no"] for item in body["items"]] == expected
