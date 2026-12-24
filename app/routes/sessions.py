from fastapi import APIRouter, Request

from app.schemas.session import TicketSessionResponse
from app.services.session_service import get_ticket_session

router = APIRouter()


@router.get("/api/v1/sessions/{session_id}", tags=["场次"], summary="查询场次与余票")
async def read_session(request: Request, session_id: int) -> TicketSessionResponse:
    return await get_ticket_session(request.app.state.session_repo, session_id)
