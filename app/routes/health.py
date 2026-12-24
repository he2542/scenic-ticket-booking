from fastapi import APIRouter, Request

from app.schemas.common import HealthResponse
from app.services.health_service import get_health_status

router = APIRouter()


@router.get("/health", tags=["系统"], summary="健康检查")
async def health(request: Request) -> HealthResponse:
    state = request.app.state
    return await get_health_status(state.settings, state.db_gateway)
