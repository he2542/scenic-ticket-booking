from app.core.config import Settings
from app.schemas.common import HealthResponse


def get_health_status(settings: Settings) -> HealthResponse:
    return HealthResponse(status="ok", service=settings.app_name, env=settings.app_env)
