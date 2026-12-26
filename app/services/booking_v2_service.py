import asyncio
import logging
from dataclasses import asdict
from datetime import UTC, datetime, timedelta
from time import time_ns
from uuid import uuid4
from weakref import WeakValueDictionary

from app.core.config import Settings
from app.core.exceptions import AppError
from app.repositories.booking_stream_repo import BookingStreamRepository
from app.repositories.session_cache_repo import SessionCacheRepository
from app.repositories.session_repo import SessionRepository
from app.repositories.stock_lua_repo import StockLuaRepository
from app.schemas.booking import BookingAcceptedResponse, BookingCreateRequest, StreamStatsResponse

logger = logging.getLogger(__name__)

_ERRORS = {
    "IDEMPOTENCY_CONFLICT": "幂等键对应请求参数不一致",
    "SESSION_NOT_ON_SALE": "该场次暂未开售",
    "SALE_NOT_ACTIVE": "不在售卖时间窗口内",
    "LIMIT_EXCEEDED": "超出单人限购数量",
    "OUT_OF_STOCK": "余票不足",
}


class BookingV2Service:
    def __init__(
        self,
        session_repo: SessionRepository | None,
        stock_lua_repo: StockLuaRepository,
        stream_repo: BookingStreamRepository,
        cache_repo: SessionCacheRepository | None,
        settings: Settings,
    ):
        self.session_repo = session_repo
        self.stock_lua_repo = stock_lua_repo
        self.stream_repo = stream_repo
        self.cache_repo = cache_repo
        self.settings = settings
        self._locks: WeakValueDictionary[int, asyncio.Lock] = WeakValueDictionary()

    async def warm_if_absent(self, session_id: int) -> None:
        async with self._locks.setdefault(session_id, asyncio.Lock()):
            if await self.stock_lua_repo.get_snapshot(session_id) is not None:
                return
            if self.session_repo is None:
                raise AppError(503, "DB_UNAVAILABLE", "数据库连接不可用")
            record = await self.session_repo.get_session_with_spot(session_id)
            if record is None:
                raise AppError(404, "SESSION_NOT_FOUND", "预约场次不存在")
            quotas = await self.session_repo.get_session_quotas(session_id)
            await self.stock_lua_repo.warm_session(record, quotas, only_if_missing=True)

    async def submit_booking(
        self, payload: BookingCreateRequest
    ) -> tuple[BookingAcceptedResponse, bool]:
        order_no = f"BK{datetime.now(UTC):%Y%m%d%H%M%S}{uuid4().hex[:10].upper()}"
        params = payload.model_dump()

        async def reserve():
            now_ms = time_ns() // 1_000_000
            now = datetime.fromtimestamp(now_ms / 1000, UTC).replace(tzinfo=None)
            return await self.stock_lua_repo.reserve_atomic(
                **params,
                order_no=order_no,
                now_ms=now_ms,
                idem_ttl_seconds=self.settings.booking_idem_ttl_seconds,
                stream_key=self.stream_repo.stream_key,
                created_at=now,
                expire_at=now + timedelta(seconds=self.settings.order_expire_seconds),
            )

        try:
            result = await reserve()
            if result.code == "NOT_WARMED":
                await self.warm_if_absent(payload.session_id)
                result = await reserve()
        except AppError:
            raise
        except Exception as exc:
            raise AppError(503, "QUEUE_UNAVAILABLE", "下单服务暂不可用") from exc

        if result.code == "REPLAY":
            return BookingAcceptedResponse(order_no=result.order_no, **params), False
        if result.code in _ERRORS:
            raise AppError(409, result.code, _ERRORS[result.code])
        if result.code != "OK":
            raise AppError(503, "STOCK_UNAVAILABLE", "库存服务暂不可用")

        if self.cache_repo is not None:
            try:
                await self.cache_repo.invalidate(payload.session_id)
            except Exception:
                logger.warning("场次缓存失效失败，场次 %s", payload.session_id, exc_info=True)
        return BookingAcceptedResponse(order_no=order_no, **params), True

    async def get_stream_stats(self) -> StreamStatsResponse:
        return StreamStatsResponse(**asdict(await self.stream_repo.get_stats()))
