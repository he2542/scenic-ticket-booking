from fastapi import APIRouter, Request, Response

from app.schemas.booking import BookingCreateRequest, OrderResponse
from app.services.booking_service import create_booking, get_order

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
