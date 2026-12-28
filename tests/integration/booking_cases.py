"""真实预约测试共用的场次、消息流和清理范围。"""

from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from uuid import uuid4

from sqlalchemy import delete, select

from app.core.config import Settings
from app.core.order_status import OrderStatus
from app.db.models import BookingOrder, ScenicSpot, TicketSession, UserSessionQuota
from app.main import create_app


@asynccontextmanager
async def booking_case(
    claim_idle_ms: int = 30000, *, stock: int = 20, expire_seconds: int | None = None
):
    tag = uuid4().hex[:8]
    stream_key = f"stream:test:booking:{tag}"
    dlq_key = f"stream:test:dlq:{tag}"
    group_name = f"group-{tag}"
    settings = Settings(
        order_sweep_enabled=False,
        booking_stream_key=stream_key,
        booking_dlq_stream_key=dlq_key,
        booking_stream_group=group_name,
        booking_stream_max_retries=3,
        booking_stream_claim_idle_ms=claim_idle_ms,
    )
    if expire_seconds is not None:
        settings.order_expire_seconds = expire_seconds
    app = create_app(settings)
    request_ids: list[str] = []
    order_nos: list[str] = []

    async with app.router.lifespan_context(app):
        gateway = app.state.db_gateway
        cache = app.state.cache_gateway
        assert gateway is not None and cache is not None
        now = datetime.now(UTC).replace(tzinfo=None)
        async with gateway.session() as db, db.begin():
            spot = ScenicSpot(code=f"v2-async-{tag}", name="异步削峰测试景区")
            db.add(spot)
            await db.flush()
            ticket = TicketSession(
                spot_id=spot.id,
                session_date=now.date(),
                time_slot="全天",
                ticket_name="异步压测票",
                price_cents=8800,
                total_stock=stock,
                available_stock=stock,
                per_user_limit=1,
                sale_start_at=now - timedelta(hours=1),
                sale_end_at=now + timedelta(hours=1),
            )
            db.add(ticket)
            await db.flush()
            spot_id, session_id = spot.id, ticket.id

        try:
            yield app, tag, spot_id, session_id, request_ids, order_nos
        finally:
            await app.state.stock_lua_repo.clear_session(session_id, request_ids, order_nos)
            await cache.delete(stream_key, dlq_key, f"ticket:session:{session_id}")
            async with gateway.session() as db, db.begin():
                for model in (BookingOrder, UserSessionQuota):
                    await db.execute(delete(model).where(model.session_id == session_id))
                await db.execute(delete(TicketSession).where(TicketSession.id == session_id))
                await db.execute(delete(ScenicSpot).where(ScenicSpot.id == spot_id))


async def check_sweep_scope(repo, session_id, cutoff):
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
