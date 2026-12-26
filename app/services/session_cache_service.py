import asyncio
import random
from collections import OrderedDict
from time import monotonic

from app.core.config import Settings
from app.core.exceptions import AppError
from app.repositories.session_cache_repo import SessionCacheRepository
from app.repositories.session_repo import SessionRepository, TicketSessionRecord
from app.schemas.session import CacheMetricsResponse, TicketSessionResponse


def _not_found() -> AppError:
    return AppError(404, "SESSION_NOT_FOUND", "预约场次不存在")


class SessionCacheService:
    def __init__(
        self,
        session_repo: SessionRepository | None,
        cache_repo: SessionCacheRepository | None,
        settings: Settings,
    ):
        self.session_repo = session_repo
        self.cache_repo = cache_repo
        self.settings = settings
        self.mode = settings.session_cache_mode
        self._local: OrderedDict[int, tuple[float, TicketSessionRecord]] = OrderedDict()
        self._inflight: dict[int, asyncio.Future[TicketSessionRecord]] = {}
        self.requests = self.local_hits = self.redis_hits = self.null_hits = 0
        self.db_fetches = self.singleflight_coalesced = 0

    def get_metrics(self) -> CacheMetricsResponse:
        hits = self.local_hits + self.redis_hits + self.null_hits
        return CacheMetricsResponse(
            mode=self.mode,
            requests=self.requests,
            local_hits=self.local_hits,
            redis_hits=self.redis_hits,
            null_hits=self.null_hits,
            db_fetches=self.db_fetches,
            singleflight_coalesced=self.singleflight_coalesced,
            cache_hit_rate=hits / self.requests if self.requests else 0.0,
        )

    async def get_session(self, session_id: int) -> TicketSessionResponse:
        self.requests += 1
        if self.session_repo is None:
            raise AppError(503, "DB_UNAVAILABLE", "数据库连接不可用")
        record = await self._lookup(session_id)
        return TicketSessionResponse.model_validate(record, from_attributes=True)

    async def _lookup(self, session_id: int) -> TicketSessionRecord:
        if self.cache_repo is None:
            return await self._fetch(session_id)
        if self.mode == "local_hot":
            entry = self._local.get(session_id)
            if entry is not None:
                expires, record = entry
                if expires > monotonic():
                    self.local_hits += 1
                    self._local.move_to_end(session_id)
                    return record
                del self._local[session_id]

        record = await self._read_cache(session_id)
        if record is None:
            if self.mode in ("cache_aside", "null_cache"):
                return await self._fetch(session_id)
            record = await self._singleflight(session_id)

        if self.mode == "local_hot":
            expires = monotonic() + self.settings.session_local_cache_ttl_seconds
            self._local[session_id] = (expires, record)
            self._local.move_to_end(session_id)
            if len(self._local) > self.settings.session_local_cache_max_size:
                self._local.popitem(last=False)
        return record

    async def _read_cache(self, session_id: int) -> TicketSessionRecord | None:
        assert self.cache_repo is not None
        status, record = await self.cache_repo.get_session(session_id)
        if status == "hit":
            self.redis_hits += 1
            return record
        if status == "null" and self.mode != "cache_aside":
            self.null_hits += 1
            raise _not_found()
        return None

    async def _fetch(self, session_id: int) -> TicketSessionRecord:
        assert self.session_repo is not None
        self.db_fetches += 1
        record = await self.session_repo.get_session_with_spot(session_id)
        if record is None:
            if self.cache_repo is not None and self.mode != "cache_aside":
                await self.cache_repo.set_null(
                    session_id, self.settings.session_null_cache_ttl_seconds
                )
            raise _not_found()
        if self.cache_repo is not None:
            jitter = random.randint(0, self.settings.session_cache_jitter_seconds)
            await self.cache_repo.set_session(
                record, self.settings.session_cache_ttl_seconds + jitter
            )
        return record

    async def _singleflight(self, session_id: int) -> TicketSessionRecord:
        future = self._inflight.get(session_id)
        if future is not None:
            self.singleflight_coalesced += 1
            # 单个等待者取消时，其余请求仍可取得共享结果。
            return await asyncio.shield(future)

        future = asyncio.get_running_loop().create_future()
        self._inflight[session_id] = future
        try:
            record = await self._fetch(session_id)
            future.set_result(record)
            return record
        except asyncio.CancelledError:
            future.cancel()
            raise
        except Exception as exc:
            future.set_exception(exc)
            future.exception()  # 没有等待者时也要取出异常。
            raise
        finally:
            self._inflight.pop(session_id, None)
