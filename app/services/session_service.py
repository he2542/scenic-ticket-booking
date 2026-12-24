from app.core.exceptions import AppError
from app.repositories.session_repo import SessionRepository
from app.schemas.session import TicketSessionResponse


async def get_ticket_session(
    repo: SessionRepository | None, session_id: int
) -> TicketSessionResponse:
    if repo is None:
        raise AppError(503, "DB_UNAVAILABLE", "数据库连接不可用")
    record = await repo.get_session_with_spot(session_id)
    if record is None:
        raise AppError(404, "SESSION_NOT_FOUND", "预约场次不存在")
    return TicketSessionResponse.model_validate(record, from_attributes=True)
