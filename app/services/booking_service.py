from dataclasses import asdict

from app.core.config import Settings
from app.core.exceptions import AppError
from app.core.order_status import order_status_name, parse_order_status
from app.repositories.booking_repo import BookingOrderRecord, BookingRepository
from app.schemas.booking import (
    BookingCreateRequest,
    OrderCursorListResponse,
    OrderListResponse,
    OrderResponse,
)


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


async def cancel_order(repo: BookingRepository | None, order_no: str) -> OrderResponse:
    return _order_response(await _require_repo(repo).cancel_order(order_no))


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


async def close_expired_orders(repo: BookingRepository | None, limit: int = 100) -> int:
    return await _require_repo(repo).close_expired_orders(limit=limit)
