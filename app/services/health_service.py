from app.core.config import Settings
from app.core.exceptions import AppError
from app.repositories.database import DatabaseGateway
from app.schemas.common import HealthResponse


async def get_health_status(
    settings: Settings, db_gateway: DatabaseGateway | None
) -> HealthResponse:
    database = "not_configured"
    if db_gateway is not None:
        try:
            available = await db_gateway.ping()
        except Exception as exc:
            raise AppError(503, "DB_UNAVAILABLE", "数据库连接不可用") from exc
        if not available:
            raise AppError(503, "DB_UNAVAILABLE", "数据库连接不可用")
        database = "ok"
    return HealthResponse(
        status="ok", service=settings.app_name, env=settings.app_env, database=database
    )
