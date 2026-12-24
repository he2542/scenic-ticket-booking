from dataclasses import asdict, dataclass, fields
from datetime import UTC, datetime, timedelta
from uuid import uuid4

from sqlalchemy import insert, select, update
from sqlalchemy.dialects.mysql import insert as mysql_insert
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.sql.elements import ColumnElement

from app.core.exceptions import AppError
from app.core.order_status import OrderStatus
from app.db.models import BookingOrder, TicketSession, UserSessionQuota
from app.repositories.database import DatabaseGateway


@dataclass(frozen=True)
class BookingOrderRecord:
    order_no: str
    request_id: str
    user_id: int
    spot_id: int
    session_id: int
    quantity: int
    amount_cents: int
    status: int
    expire_at: datetime
    paid_at: datetime | None
    closed_at: datetime | None
    created_at: datetime


_ORDER_COLUMNS = [getattr(BookingOrder, field.name) for field in fields(BookingOrderRecord)]


async def _find_order(
    db: AsyncSession, condition: ColumnElement[bool]
) -> BookingOrderRecord | None:
    result = await db.execute(select(*_ORDER_COLUMNS).where(condition))
    row = result.mappings().one_or_none()
    return BookingOrderRecord(**row) if row is not None else None


def _replay(
    order: BookingOrderRecord, user_id: int, session_id: int, quantity: int
) -> tuple[BookingOrderRecord, bool]:
    if (order.user_id, order.session_id, order.quantity) != (user_id, session_id, quantity):
        raise AppError(409, "IDEMPOTENCY_CONFLICT", "幂等键对应请求参数不一致")
    return order, False


async def _reserve(
    db: AsyncSession, user_id: int, session_id: int, quantity: int, limit: int
) -> None:
    # 固定先扣场次库存，再占用用户额度。
    stock = await db.execute(
        update(TicketSession)
        .where(
            TicketSession.id == session_id,
            TicketSession.status == 1,
            TicketSession.available_stock >= quantity,
        )
        .values(available_stock=TicketSession.available_stock - quantity)
    )
    if stock.rowcount != 1:
        raise AppError(409, "OUT_OF_STOCK", "余票不足")

    await db.execute(
        mysql_insert(UserSessionQuota)
        .prefix_with("IGNORE")
        .values(user_id=user_id, session_id=session_id, booked_qty=0)
    )
    quota = await db.execute(
        update(UserSessionQuota)
        .where(
            UserSessionQuota.user_id == user_id,
            UserSessionQuota.session_id == session_id,
            UserSessionQuota.booked_qty + quantity <= limit,
        )
        .values(booked_qty=UserSessionQuota.booked_qty + quantity)
    )
    if quota.rowcount != 1:
        raise AppError(409, "LIMIT_EXCEEDED", "超出单人限购数量")


class BookingRepository:
    def __init__(self, gateway: DatabaseGateway):
        self.gateway = gateway

    async def get_order_by_order_no(self, order_no: str) -> BookingOrderRecord | None:
        async with self.gateway.session() as db:
            return await _find_order(db, BookingOrder.order_no == order_no)

    async def get_order_by_request_id(self, request_id: str) -> BookingOrderRecord | None:
        async with self.gateway.session() as db:
            return await _find_order(db, BookingOrder.request_id == request_id)

    async def create_booking_sync(
        self, request_id: str, user_id: int, session_id: int, quantity: int, expire_seconds: int
    ) -> tuple[BookingOrderRecord, bool]:
        try:
            async with self.gateway.session() as db, db.begin():
                existing = await _find_order(db, BookingOrder.request_id == request_id)
                if existing is not None:
                    return _replay(existing, user_id, session_id, quantity)

                result = await db.execute(
                    select(
                        TicketSession.spot_id,
                        TicketSession.price_cents,
                        TicketSession.per_user_limit,
                        TicketSession.sale_start_at,
                        TicketSession.sale_end_at,
                        TicketSession.status,
                    ).where(TicketSession.id == session_id)
                )
                ticket = result.one_or_none()
                if ticket is None:
                    raise AppError(404, "SESSION_NOT_FOUND", "预约场次不存在")
                if ticket.status != 1:
                    raise AppError(409, "SESSION_NOT_ON_SALE", "该场次暂未开售")
                now = datetime.now(UTC).replace(tzinfo=None)
                now = now.replace(microsecond=now.microsecond // 1000 * 1000)
                if not ticket.sale_start_at <= now <= ticket.sale_end_at:
                    raise AppError(409, "SALE_NOT_ACTIVE", "不在售卖时间窗口内")
                if quantity > ticket.per_user_limit:
                    raise AppError(409, "LIMIT_EXCEEDED", "超出单人限购数量")

                await _reserve(db, user_id, session_id, quantity, ticket.per_user_limit)
                order = BookingOrderRecord(
                    order_no=f"BK{now:%Y%m%d%H%M%S}{uuid4().hex[:10].upper()}",
                    request_id=request_id,
                    user_id=user_id,
                    spot_id=ticket.spot_id,
                    session_id=session_id,
                    quantity=quantity,
                    amount_cents=ticket.price_cents * quantity,
                    status=int(OrderStatus.PENDING_PAY),
                    expire_at=now + timedelta(seconds=expire_seconds),
                    paid_at=None,
                    closed_at=None,
                    created_at=now,
                )
                await db.execute(insert(BookingOrder).values(**asdict(order)))
                return order, True
        except (IntegrityError, AppError) as exc:
            if isinstance(exc, IntegrityError):
                args = exc.orig.args
                if not args or args[0] != 1062:
                    raise
                key = str(args[-1]).rsplit(" ", 1)[-1].split(".")[-1].strip("'`")
                if key not in {"uk_booking_order_request_id", "request_id"}:
                    raise
            elif exc.code not in {"OUT_OF_STOCK", "LIMIT_EXCEEDED"}:
                raise

            # 原单可能已占满库存或额度。回滚后用新会话读取已提交的原单。
            existing = await self.get_order_by_request_id(request_id)
            if existing is None:
                raise
            return _replay(existing, user_id, session_id, quantity)
