from dataclasses import asdict

from app.core.config import Settings
from app.core.exceptions import AppError
from app.core.order_status import order_status_name
from app.repositories.booking_repo import BookingOrderRecord, BookingRepository
from app.schemas.booking import BookingCreateRequest, OrderResponse


def _order_response(record: BookingOrderRecord) -> OrderResponse:
    data = asdict(record)
    data["status"] = order_status_name(record.status)
    return OrderResponse(**data)


async def create_booking(
    repo: BookingRepository | None, settings: Settings, payload: BookingCreateRequest
) -> tuple[OrderResponse, bool]:
    if repo is None:
        raise AppError(503, "DB_UNAVAILABLE", "数据库连接不可用")
    record, created = await repo.create_booking_sync(
        **payload.model_dump(), expire_seconds=settings.order_expire_seconds
    )
    return _order_response(record), created


async def get_order(repo: BookingRepository | None, order_no: str) -> OrderResponse:
    if repo is None:
        raise AppError(503, "DB_UNAVAILABLE", "数据库连接不可用")
    record = await repo.get_order_by_order_no(order_no)
    if record is None:
        raise AppError(404, "ORDER_NOT_FOUND", "订单不存在")
    return _order_response(record)
