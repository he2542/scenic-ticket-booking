import logging
from dataclasses import asdict
from datetime import datetime

from app.core.config import Settings
from app.core.exceptions import AppError
from app.core.order_status import order_status_name, parse_order_status
from app.repositories.booking_repo import BookingOrderRecord, BookingRepository, ClosedOrderInfo
from app.repositories.session_cache_repo import SessionCacheRepository
from app.repositories.stock_lua_repo import StockLuaRepository
from app.schemas.booking import (
    BookingCreateRequest,
    OrderCursorListResponse,
    OrderListResponse,
    OrderResponse,
)

logger = logging.getLogger(__name__)


def _require_repo(repo: BookingRepository | None) -> BookingRepository:
    if repo is None:
        raise AppError(503, "DB_UNAVAILABLE", "数据库连接不可用")
    return repo


def _order_response(record: BookingOrderRecord) -> OrderResponse:
    data = asdict(record)
    data["status"] = order_status_name(record.status)
    return OrderResponse(**data)


async def create_booking(
    repo: BookingRepository | None, settings: Settings, payload: BookingCreateRequest
) -> tuple[OrderResponse, bool]:
    record, created = await _require_repo(repo).create_booking_sync(
        **payload.model_dump(), expire_seconds=settings.order_expire_seconds
    )
    return _order_response(record), created


async def get_order(repo: BookingRepository | None, order_no: str) -> OrderResponse:
    record = await _require_repo(repo).get_order_by_order_no(order_no)
    if record is None:
        raise AppError(404, "ORDER_NOT_FOUND", "订单不存在")
    return _order_response(record)


async def pay_order(repo: BookingRepository | None, order_no: str) -> OrderResponse:
    return _order_response(await _require_repo(repo).pay_order(order_no))


async def _release_stock(
    stock: StockLuaRepository, order: BookingOrderRecord | ClosedOrderInfo
) -> None:
    try:
        await stock.release_atomic(order.order_no, order.user_id, order.session_id, order.quantity)
    except Exception:
        logger.warning("Redis 库存回补失败，订单 %s", order.order_no, exc_info=True)


async def invalidate_session_cache(cache: SessionCacheRepository, session_id: int) -> None:
    try:
        await cache.invalidate(session_id)
    except Exception:
        logger.warning("场次缓存失效失败，场次 %s", session_id, exc_info=True)


async def cancel_order(
    repo: BookingRepository | None,
    order_no: str,
    *,
    stock_lua_repo: StockLuaRepository | None = None,
    cache_repo: SessionCacheRepository | None = None,
) -> OrderResponse:
    record, changed = await _require_repo(repo).cancel_order_with_status(order_no)
    if changed:
        if stock_lua_repo is not None:
            await _release_stock(stock_lua_repo, record)
        if cache_repo is not None:
            await invalidate_session_cache(cache_repo, record.session_id)
    return _order_response(record)


async def list_orders(
    repo: BookingRepository | None,
    user_id: int,
    status: str | None = None,
    page: int = 1,
    page_size: int = 20,
) -> OrderListResponse:
    try:
        code = int(parse_order_status(status)) if status is not None else None
    except ValueError as exc:
        raise AppError(422, "VALIDATION_ERROR", "订单状态无效") from exc
    records, total = await _require_repo(repo).list_orders_offset(user_id, code, page, page_size)
    return OrderListResponse(
        items=[_order_response(record) for record in records],
        total=total,
        page=page,
        page_size=page_size,
    )


async def list_orders_cursor(
    repo: BookingRepository | None,
    user_id: int,
    status: str | None = None,
    cursor_id: int | None = None,
    limit: int = 20,
) -> OrderCursorListResponse:
    try:
        code = int(parse_order_status(status)) if status is not None else None
    except ValueError as exc:
        raise AppError(422, "VALIDATION_ERROR", "订单状态无效") from exc
    records, next_cursor_id, has_more = await _require_repo(repo).list_orders_cursor(
        user_id, code, cursor_id, limit
    )
    return OrderCursorListResponse(
        items=[_order_response(record) for record in records],
        limit=limit,
        next_cursor_id=next_cursor_id,
        has_more=has_more,
    )


async def close_expired_orders(
    repo: BookingRepository | None,
    limit: int = 100,
    *,
    stock_lua_repo: StockLuaRepository | None = None,
    cache_repo: SessionCacheRepository | None = None,
    now: datetime | None = None,
    session_id: int | None = None,
) -> int:
    closed_orders = await _require_repo(repo).close_expired_orders_with_details(
        limit=limit, now=now, session_id=session_id
    )
    if stock_lua_repo is not None:
        for order in closed_orders:
            await _release_stock(stock_lua_repo, order)
    if cache_repo is not None:
        for sid in {order.session_id for order in closed_orders}:
            await invalidate_session_cache(cache_repo, sid)
    return len(closed_orders)
