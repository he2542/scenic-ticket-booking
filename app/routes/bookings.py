from typing import Annotated, Literal

from fastapi import APIRouter, Query, Request, Response

from app.schemas.booking import BookingCreateRequest, OrderListResponse, OrderResponse
from app.services.booking_service import (
    cancel_order,
    create_booking,
    get_order,
    list_orders,
    pay_order,
)

router = APIRouter(prefix="/api/v1", tags=["订单"])


@router.post(
    "/bookings",
    status_code=201,
    responses={200: {"model": OrderResponse, "description": "返回原订单"}},
    summary="预约下单",
)
async def book(
    request: Request, response: Response, payload: BookingCreateRequest
) -> OrderResponse:
    state = request.app.state
    order, created = await create_booking(state.booking_repo, state.settings, payload)
    if not created:
        response.status_code = 200
    return order


@router.get("/orders/{order_no}", summary="查询单笔订单")
async def read_order(request: Request, order_no: str) -> OrderResponse:
    return await get_order(request.app.state.booking_repo, order_no)


@router.post("/orders/{order_no}/pay", summary="确认支付")
async def pay(request: Request, order_no: str) -> OrderResponse:
    return await pay_order(request.app.state.booking_repo, order_no)


@router.post("/orders/{order_no}/cancel", summary="取消订单")
async def cancel(request: Request, order_no: str) -> OrderResponse:
    return await cancel_order(request.app.state.booking_repo, order_no)


@router.get("/orders", summary="分页查询用户订单")
async def read_orders(
    request: Request,
    user_id: Annotated[int, Query(gt=0)],
    status: Literal["PENDING_PAY", "PAID", "CLOSED_TIMEOUT", "CANCELLED"] | None = None,
    page: Annotated[int, Query(ge=1)] = 1,
    page_size: Annotated[int, Query(ge=1, le=100)] = 20,
) -> OrderListResponse:
    return await list_orders(request.app.state.booking_repo, user_id, status, page, page_size)
