from contextlib import AbstractAsyncContextManager
from typing import Protocol

from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import Settings
from app.db.session import DatabaseManager


class DatabaseGateway(Protocol):
    async def ping(self) -> bool: ...

    def session(self) -> AbstractAsyncContextManager[AsyncSession]: ...

    async def dispose(self) -> None: ...


def create_database_gateway(settings: Settings) -> DatabaseGateway | None:
    if not settings.database_url:
        return None
    return DatabaseManager(settings)
