from typing import Any

from redis.asyncio import BlockingConnectionPool, Redis

from app.core.config import Settings


class RedisManager:
    def __init__(self, settings: Settings):
        if not settings.redis_url:
            raise ValueError("未配置 REDIS_URL")
        # 瞬时并发超过连接池上限时排队等待，避免直接抛出 Too many connections。
        pool = BlockingConnectionPool.from_url(
            settings.redis_url,
            decode_responses=True,
            max_connections=100,
            timeout=5,
        )
        self.client = Redis.from_pool(pool)

    async def ping(self) -> bool:
        return await self.client.ping()

    async def eval(self, script: str, numkeys: int, *keys_and_args: str | int) -> Any:
        return await self.client.eval(script, numkeys, *keys_and_args)

    async def hset(self, key: str, mapping: dict[str, str | int]) -> int:
        return await self.client.hset(key, mapping=mapping)

    async def hgetall(self, key: str) -> dict[str, str]:
        return await self.client.hgetall(key)

    async def get(self, key: str) -> str | None:
        return await self.client.get(key)

    async def set(self, key: str, value: str, ex: int) -> None:
        await self.client.set(key, value, ex=ex)

    async def delete(self, *keys: str) -> None:
        if keys:
            await self.client.delete(*keys)

    async def aclose(self) -> None:
        await self.client.aclose()
