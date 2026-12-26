from typing import Any, Protocol

from app.core.config import Settings


class CacheGateway(Protocol):
    async def eval(self, script: str, numkeys: int, *keys_and_args: str | int) -> Any: ...

    async def hset(self, key: str, mapping: dict[str, str | int]) -> int: ...

    async def hgetall(self, key: str) -> dict[str, str]: ...

    async def ping(self) -> bool: ...

    async def get(self, key: str) -> str | None: ...

    async def set(self, key: str, value: str, ex: int) -> None: ...

    async def delete(self, *keys: str) -> None: ...

    async def aclose(self) -> None: ...


def create_cache_gateway(settings: Settings) -> CacheGateway | None:
    if not settings.redis_url:
        return None
    from app.db.redis import RedisManager

    return RedisManager(settings)
