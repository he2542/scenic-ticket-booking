from typing import Literal

from pydantic import TypeAdapter, ValidationError

from app.repositories.cache_gateway import CacheGateway
from app.repositories.session_repo import TicketSessionRecord

_NULL = "__NULL__"
_record = TypeAdapter(TicketSessionRecord)


def _key(session_id: int) -> str:
    return f"ticket:session:{session_id}"


class SessionCacheRepository:
    def __init__(self, gateway: CacheGateway):
        self.gateway = gateway

    async def get_session(
        self, session_id: int
    ) -> tuple[Literal["hit", "null", "miss"], TicketSessionRecord | None]:
        value = await self.gateway.get(_key(session_id))
        if value == _NULL:
            return "null", None
        if value is not None:
            try:
                record = _record.validate_json(value)
            except ValidationError:
                return "miss", None
            if record.session_id == session_id:
                return "hit", record
        return "miss", None

    async def set_session(self, record: TicketSessionRecord, ttl_seconds: int) -> None:
        value = _record.dump_json(record).decode()
        await self.gateway.set(_key(record.session_id), value, ex=ttl_seconds)

    async def set_null(self, session_id: int, ttl_seconds: int) -> None:
        await self.gateway.set(_key(session_id), _NULL, ex=ttl_seconds)

    async def invalidate(self, session_id: int) -> None:
        await self.gateway.delete(_key(session_id))
