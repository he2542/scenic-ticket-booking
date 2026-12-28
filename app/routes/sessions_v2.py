from fastapi import APIRouter, Request

from app.schemas.session import CacheMetricsResponse, TicketSessionResponse

router = APIRouter(prefix="/api/v2", tags=["场次 V2"])


@router.get("/sessions/{session_id}", summary="查询场次与余票（缓存演进版）")
async def read_session(request: Request, session_id: int) -> TicketSessionResponse:
    return await request.app.state.session_cache_service.get_session(session_id)


@router.get("/cache/metrics", summary="查看余票缓存命中与回源指标")
async def read_cache_metrics(request: Request) -> CacheMetricsResponse:
    return request.app.state.session_cache_service.get_metrics()
