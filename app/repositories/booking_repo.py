import logging
from dataclasses import asdict, dataclass, fields
from datetime import UTC, datetime, timedelta
from uuid import uuid4

from sqlalchemy import func, insert, select, update
from sqlalchemy.dialects.mysql import insert as mysql_insert
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.sql.elements import ColumnElement

from app.core.exceptions import AppError
from app.core.order_status import OrderStatus
from app.db.models import BookingOrder, TicketSession, UserSessionQuota
from app.repositories.booking_stream_repo import BookingStreamMessage
from app.repositories.database import DatabaseGateway

logger = logging.getLogger(__name__)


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


@dataclass(frozen=True)
class ClosedOrderInfo:
    order_no: str
    session_id: int
    user_id: int
    quantity: int


@dataclass(frozen=True)
class SessionReconcileState:
    orders: dict[str, dict[str, int]]
    active_by_user: dict[int, int]
    quota_by_user: dict[int, int]
    existing_order_nos: set[str]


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


def _order_time(now: datetime | None = None) -> datetime:
    now = now or datetime.now(UTC)
    if now.tzinfo is not None:
        now = now.astimezone(UTC).replace(tzinfo=None)
    return now.replace(microsecond=now.microsecond // 1000 * 1000)


async def _require_order(db: AsyncSession, order_no: str) -> BookingOrderRecord:
    order = await _find_order(db, BookingOrder.order_no == order_no)
    if order is None:
        raise AppError(404, "ORDER_NOT_FOUND", "订单不存在")
    return order


async def _release(db: AsyncSession, session_id: int, user_id: int, quantity: int) -> None:
    # 更新订单后依次回补库存和额度，任一步失败都回滚整笔事务。
    stock = await db.execute(
        update(TicketSession)
        .where(
            TicketSession.id == session_id,
            TicketSession.available_stock + quantity <= TicketSession.total_stock,
        )
        .values(available_stock=TicketSession.available_stock + quantity)
    )
    if stock.rowcount != 1:
        raise AppError(500, "INTERNAL_ERROR", "场次库存回补失败")
    quota = await db.execute(
        update(UserSessionQuota)
        .where(
            UserSessionQuota.user_id == user_id,
            UserSessionQuota.session_id == session_id,
            UserSessionQuota.booked_qty >= quantity,
        )
        .values(booked_qty=UserSessionQuota.booked_qty - quantity)
    )
    if quota.rowcount != 1:
        raise AppError(500, "INTERNAL_ERROR", "限购额度回补失败")


async def _find_async_order(
    db: AsyncSession, message: BookingStreamMessage
) -> BookingOrderRecord | None:
    existing = await _find_order(db, BookingOrder.request_id == message.request_id)
    if existing is None:
        existing = await _find_order(db, BookingOrder.order_no == message.order_no)
    if existing is not None:
        keys = ("order_no", "request_id", "user_id", "session_id", "spot_id", "quantity",
                "amount_cents")
        if any(getattr(existing, key) != getattr(message, key) for key in keys):
            raise AppError(409, "IDEMPOTENCY_CONFLICT", "幂等键对应请求参数不一致")
    return existing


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
                now = _order_time()
                if not ticket.sale_start_at <= now <= ticket.sale_end_at:
                    raise AppError(409, "SALE_NOT_ACTIVE", "不在售卖时间窗口内")
                if quantity > ticket.per_user_limit:
                    raise AppError(409, "LIMIT_EXCEEDED", "超出单人限购数量")

                await _reserve(db, user_id, session_id, quantity, ticket.per_user_limit)
                order_now = _order_time()
                order = BookingOrderRecord(
                    order_no=f"BK{order_now:%Y%m%d%H%M%S}{uuid4().hex[:10].upper()}",
                    request_id=request_id,
                    user_id=user_id,
                    spot_id=ticket.spot_id,
                    session_id=session_id,
                    quantity=quantity,
                    amount_cents=ticket.price_cents * quantity,
                    status=int(OrderStatus.PENDING_PAY),
                    expire_at=order_now + timedelta(seconds=expire_seconds),
                    paid_at=None,
                    closed_at=None,
                    created_at=order_now,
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

    async def persist_async_order(
        self, message: BookingStreamMessage
    ) -> tuple[BookingOrderRecord, bool]:
        try:
            async with self.gateway.session() as db, db.begin():
                existing = await _find_async_order(db, message)
                if existing is not None:
                    return existing, False

                limit = await db.scalar(
                    select(TicketSession.per_user_limit).where(
                        TicketSession.id == message.session_id
                    )
                )
                if limit is None:
                    raise AppError(404, "SESSION_NOT_FOUND", "预约场次不存在")
                if message.quantity <= 0:
                    raise ValueError("数量必须是正整数")
                await _reserve(db, message.user_id, message.session_id, message.quantity, limit)
                order = BookingOrderRecord(
                    order_no=message.order_no,
                    request_id=message.request_id,
                    user_id=message.user_id,
                    spot_id=message.spot_id,
                    session_id=message.session_id,
                    quantity=message.quantity,
                    amount_cents=message.amount_cents,
                    status=int(OrderStatus.PENDING_PAY),
                    expire_at=_order_time(message.expire_at),
                    created_at=_order_time(message.created_at),
                    paid_at=None,
                    closed_at=None,
                )
                await db.execute(insert(BookingOrder).values(**asdict(order)))
                return order, True
        except (IntegrityError, AppError) as exc:
            if isinstance(exc, IntegrityError):
                args = exc.orig.args
                if not args or args[0] != 1062:
                    raise
                key = str(args[-1]).rsplit(" ", 1)[-1].split(".")[-1].strip("'`")
                if key not in {"uk_booking_order_request_id", "uk_booking_order_order_no"}:
                    raise
            elif exc.code not in {"OUT_OF_STOCK", "LIMIT_EXCEEDED"}:
                raise
            # 并发原单可能刚好用尽库存或额度，回滚后重新读取已提交订单。
            async with self.gateway.session() as db:
                existing = await _find_async_order(db, message)
                if existing is None:
                    raise
                return existing, False

    async def pay_order(self, order_no: str, now: datetime | None = None) -> BookingOrderRecord:
        now = _order_time(now)
        async with self.gateway.session() as db, db.begin():
            result = await db.execute(
                update(BookingOrder)
                .where(
                    BookingOrder.order_no == order_no,
                    BookingOrder.status == OrderStatus.PENDING_PAY,
                    BookingOrder.expire_at > now,
                )
                .values(status=OrderStatus.PAID, paid_at=now)
            )
            order = await _require_order(db, order_no)
            if result.rowcount == 1 or order.status == OrderStatus.PAID:
                return order
            if order.status == OrderStatus.CLOSED_TIMEOUT or (
                order.status == OrderStatus.PENDING_PAY and order.expire_at <= now
            ):
                raise AppError(409, "ORDER_EXPIRED", "订单已过期")
            raise AppError(409, "INVALID_ORDER_STATE", "当前订单状态不允许支付")

    async def cancel_order(self, order_no: str, now: datetime | None = None) -> BookingOrderRecord:
        return (await self.cancel_order_with_status(order_no, now=now))[0]

    async def cancel_order_with_status(
        self, order_no: str, now: datetime | None = None
    ) -> tuple[BookingOrderRecord, bool]:
        now = _order_time(now)
        async with self.gateway.session() as db, db.begin():
            result = await db.execute(
                update(BookingOrder)
                .where(
                    BookingOrder.order_no == order_no,
                    BookingOrder.status == OrderStatus.PENDING_PAY,
                )
                .values(status=OrderStatus.CANCELLED, closed_at=now)
            )
            order = await _require_order(db, order_no)
            changed = result.rowcount == 1
            if changed:
                await _release(db, order.session_id, order.user_id, order.quantity)
            elif order.status != OrderStatus.CANCELLED:
                raise AppError(409, "INVALID_ORDER_STATE", "当前订单状态不允许取消")
            return order, changed

    async def close_expired_orders(
        self, limit: int = 100, now: datetime | None = None, *, session_id: int | None = None
    ) -> int:
        return len(
            await self.close_expired_orders_with_details(
                limit=limit, now=now, session_id=session_id
            )
        )

    async def close_expired_orders_with_details(
        self, limit: int = 100, now: datetime | None = None, *, session_id: int | None = None
    ) -> list[ClosedOrderInfo]:
        now = _order_time(now)
        expired: tuple[ColumnElement[bool], ...] = (
            BookingOrder.status == OrderStatus.PENDING_PAY,
            BookingOrder.expire_at <= now,
        )
        if session_id is not None:
            expired = (*expired, BookingOrder.session_id == session_id)
        async with self.gateway.session() as db:
            result = await db.execute(
                select(
                    BookingOrder.id,
                    BookingOrder.order_no,
                    BookingOrder.session_id,
                    BookingOrder.user_id,
                    BookingOrder.quantity,
                )
                .where(*expired)
                .order_by(BookingOrder.expire_at.asc(), BookingOrder.id.asc())
                .limit(limit)
            )
            candidates = result.all()

        closed = []
        for order in candidates:
            try:
                async with self.gateway.session() as db, db.begin():
                    changed = await db.execute(
                        update(BookingOrder)
                        .where(BookingOrder.id == order.id, *expired)
                        .values(status=OrderStatus.CLOSED_TIMEOUT, closed_at=now)
                    )
                    if changed.rowcount != 1:
                        continue
                    await _release(db, order.session_id, order.user_id, order.quantity)
            except Exception:
                logger.exception("单笔超时关单失败，跳过继续处理: order_id=%s", order.id)
                continue
            closed.append(
                ClosedOrderInfo(order.order_no, order.session_id, order.user_id, order.quantity)
            )
        return closed

    async def get_session_reconcile_state(self, session_id: int) -> SessionReconcileState:
        scope = BookingOrder.session_id == session_id
        async with self.gateway.session() as db:
            rows = await db.execute(
                select(BookingOrder.status, func.count(), func.sum(BookingOrder.quantity))
                .where(scope)
                .group_by(BookingOrder.status)
            )
            orders = {
                OrderStatus(status).name: {"count": count, "qty": int(qty)}
                for status, count, qty in rows
            }
            active = await db.execute(
                select(BookingOrder.user_id, func.sum(BookingOrder.quantity))
                .where(scope, BookingOrder.status.in_([OrderStatus.PENDING_PAY, OrderStatus.PAID]))
                .group_by(BookingOrder.user_id)
            )
            quotas = await db.execute(
                select(UserSessionQuota.user_id, UserSessionQuota.booked_qty).where(
                    UserSessionQuota.session_id == session_id,
                    UserSessionQuota.booked_qty > 0,
                )
            )
            order_nos = await db.scalars(select(BookingOrder.order_no).where(scope))
            return SessionReconcileState(
                orders=orders,
                active_by_user={uid: int(qty) for uid, qty in active},
                quota_by_user=dict(quotas.all()),
                existing_order_nos=set(order_nos),
            )

    async def list_orders_offset(
        self, user_id: int, status: int | None, page: int, page_size: int
    ) -> tuple[list[BookingOrderRecord], int]:
        filters = [BookingOrder.user_id == user_id]
        if status is not None:
            filters.append(BookingOrder.status == status)
        async with self.gateway.session() as db:
            total = await db.scalar(select(func.count()).select_from(BookingOrder).where(*filters))
            result = await db.execute(
                select(*_ORDER_COLUMNS)
                .where(*filters)
                .order_by(BookingOrder.id.desc())
                .limit(page_size)
                .offset((page - 1) * page_size)
            )
            return [BookingOrderRecord(**row) for row in result.mappings()], total

    async def list_orders_cursor(
        self, user_id: int, status: int | None, cursor_id: int | None, limit: int
    ) -> tuple[list[BookingOrderRecord], int | None, bool]:
        filters = [BookingOrder.user_id == user_id]
        if status is not None:
            filters.append(BookingOrder.status == status)
        if cursor_id is not None:
            filters.append(BookingOrder.id < cursor_id)
        async with self.gateway.session() as db:
            result = await db.execute(
                select(BookingOrder.id, *_ORDER_COLUMNS)
                .where(*filters)
                .order_by(BookingOrder.id.desc())
                .limit(limit + 1)
            )
            rows = result.all()
        has_more = len(rows) > limit
        page = rows[:limit]
        next_cursor_id = page[-1].id if has_more else None
        return [BookingOrderRecord(*row[1:]) for row in page], next_cursor_id, has_more
