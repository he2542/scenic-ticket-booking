from fastapi import APIRouter, Request, Response

from app.core.exceptions import AppError
from app.schemas.booking import BookingAcceptedResponse, BookingCreateRequest, StreamStatsResponse
from app.services.booking_v2_service import BookingV2Service

router = APIRouter(prefix="/api/v2", tags=["异步下单"])


def _service(request: Request) -> BookingV2Service:
    service = request.app.state.booking_v2_service
    if service is None:
        raise AppError(503, "QUEUE_UNAVAILABLE", "下单队列暂不可用")
    return service


@router.post("/bookings", status_code=202, responses={200: {"model": BookingAcceptedResponse}})
async def submit_booking(
    payload: BookingCreateRequest, request: Request, response: Response
) -> BookingAcceptedResponse:
    accepted, created = await _service(request).submit_booking(payload)
    if not created:
        response.status_code = 200
    return accepted


@router.get("/stream/stats")
async def stream_stats(request: Request) -> StreamStatsResponse:
    return await _service(request).get_stream_stats()
