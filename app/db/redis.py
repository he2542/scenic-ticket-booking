from typing import Any

from redis.asyncio import BlockingConnectionPool, Redis
from redis.exceptions import ResponseError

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

    async def scan_keys(self, pattern: str) -> list[str]:
        return [key async for key in self.client.scan_iter(match=pattern)]

    async def mget(self, keys: list[str]) -> list[str | None]:
        return await self.client.mget(keys) if keys else []

    async def set(self, key: str, value: str, ex: int) -> None:
        await self.client.set(key, value, ex=ex)

    async def delete(self, *keys: str) -> int:
        return await self.client.delete(*keys) if keys else 0

    async def xadd(self, name: str, fields: dict[str, str]) -> str:
        return await self.client.xadd(name, fields)

    async def xgroup_create(
        self, name: str, groupname: str, id: str = "0", mkstream: bool = True
    ) -> None:
        try:
            await self.client.xgroup_create(name, groupname, id=id, mkstream=mkstream)
        except ResponseError as exc:
            if not str(exc).startswith("BUSYGROUP"):
                raise

    async def xreadgroup(
        self, groupname: str, consumername: str, streams: dict[str, str],
        count: int = 50, block: int | None = None,
    ) -> list:
        rows = await self.client.xreadgroup(
            groupname, consumername, streams, count=count, block=block
        )
        # RESP3 将每个流的消息列表再包一层。
        if isinstance(rows, dict):
            return [(key, batch) for key, batches in rows.items() for batch in batches]
        return rows or []

    async def xautoclaim(
        self, name: str, groupname: str, consumername: str, min_idle_time: int,
        start_id: str = "0-0", count: int = 50,
    ) -> list[tuple[str, dict[str, str] | None]]:
        result = await self.client.xautoclaim(
            name, groupname, consumername, min_idle_time, start_id=start_id, count=count
        )
        return result[1]

    async def xack(self, name: str, groupname: str, *ids: str) -> int:
        return await self.client.xack(name, groupname, *ids)

    async def xlen(self, name: str) -> int:
        return await self.client.xlen(name)

    async def xpending(self, name: str, groupname: str) -> dict:
        return await self.client.xpending(name, groupname)

    async def xinfo_groups(self, name: str) -> list[dict[str, Any]]:
        try:
            return await self.client.xinfo_groups(name)
        except ResponseError:
            return []

    async def xrange(self, name: str, count: int | None = None) -> list:
        return await self.client.xrange(name, count=count)

    async def aclose(self) -> None:
        await self.client.aclose()
