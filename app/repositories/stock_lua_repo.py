from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, datetime

from app.repositories.cache_gateway import CacheGateway
from app.repositories.session_repo import TicketSessionRecord

RESERVE_STOCK_LUA = """
local meta, quota, idem, stream = unpack(KEYS)
local uid, sid, qty, now, order, ttl = unpack(ARGV)
local old = redis.call('GET', idem)
if old then
    -- 重试时沿用首次订单号，只比较用户、场次和数量。
    local old_order, old_uid, old_sid, old_qty =
        string.match(old, '^([^|]+)|([^|]+)|([^|]+)|([^|]+)$')
    if old_uid == uid and old_sid == sid and old_qty == qty then
        return {'REPLAY', old_order}
    end
    return {'IDEMPOTENCY_CONFLICT', ''}
end
if redis.call('EXISTS', meta) == 0 then
    return {'NOT_WARMED', ''}
end
local status, start_ms, end_ms, limit, avail, spot, price = unpack(redis.call(
    'HMGET', meta, 'status', 'sale_start_ms', 'sale_end_ms', 'per_user_limit',
    'available_stock', 'spot_id', 'price_cents'))
if status ~= '1' then
    return {'SESSION_NOT_ON_SALE', ''}
end
if tonumber(now) < tonumber(start_ms) or tonumber(now) > tonumber(end_ms) then
    return {'SALE_NOT_ACTIVE', ''}
end
local previous = redis.call('HGET', quota, uid)
local booked = tonumber(previous or '0')
local n = tonumber(qty)
if booked + n > tonumber(limit) then
    return {'LIMIT_EXCEEDED', ''}
end
if tonumber(avail) < n then
    return {'OUT_OF_STOCK', ''}
end
local amount
if stream then
    amount = tostring(tonumber(price) * n)
end
local remaining = redis.call('HINCRBY', meta, 'available_stock', -n)
redis.call('HINCRBY', quota, uid, n)
redis.call('SET', idem, table.concat({order, uid, sid, qty}, '|'), 'EX', ttl)
if stream then
    local req_id, created_at, expire_at = ARGV[7], ARGV[8], ARGV[9]
    local stream_id = redis.pcall('XADD', stream, '*',
        'order_no', order, 'request_id', req_id, 'user_id', uid, 'spot_id', spot,
        'session_id', sid, 'quantity', qty, 'amount_cents', amount,
        'expire_at', expire_at, 'created_at', created_at, 'attempt', '0')
    -- 脚本报错不会自动回滚，入队失败时在其他请求可见前恢复预扣。
    if type(stream_id) == 'table' and stream_id.err then
        redis.call('DEL', idem)
        redis.call('HSET', meta, 'available_stock', avail)
        if previous then
            redis.call('HSET', quota, uid, previous)
        else
            redis.call('HDEL', quota, uid)
        end
        return stream_id
    end
    return {'OK', order, tostring(remaining), spot, price, stream_id}
end
return {'OK', order, tostring(remaining), spot, price}
"""

RELEASE_STOCK_LUA = """
local meta, quota, released = unpack(KEYS)
local uid, qty, ttl = unpack(ARGV)
-- 投递失败时仅回补当前订单，避免误删同一请求后续预扣的幂等键。
if KEYS[4] and redis.call('GET', KEYS[4]) ~= ARGV[4] then
    return 0
end
if not redis.call('SET', released, '1', 'NX', 'EX', ttl) then
    return 0
end
if redis.call('EXISTS', meta) == 1 then
    local n = tonumber(qty)
    local booked = tonumber(redis.call('HGET', quota, uid) or '0')
    -- 配额不足时跳过回补。
    if booked >= n then
        local avail, total = unpack(redis.call('HMGET', meta, 'available_stock', 'total_stock'))
        local delta = math.min(n, tonumber(total) - tonumber(avail))
        redis.call('HINCRBY', meta, 'available_stock', delta)
        redis.call('HINCRBY', quota, uid, -n)
    end
end
if KEYS[4] then
    redis.call('DEL', KEYS[4])
end
return 1
"""

_WARM_LUA = """
redis.call('DEL', KEYS[1], KEYS[2])
redis.call('HSET', KEYS[1], 'spot_id', ARGV[1], 'price_cents', ARGV[2],
    'total_stock', ARGV[3], 'available_stock', ARGV[4], 'per_user_limit', ARGV[5],
    'status', ARGV[6], 'sale_start_ms', ARGV[7], 'sale_end_ms', ARGV[8])
-- 分批展开参数，避免大场次超出 Lua 栈限制。
for i = 9, #ARGV, 1000 do
    redis.call('HSET', KEYS[2], unpack(ARGV, i, math.min(i + 999, #ARGV)))
end
return 1
"""

_SNAPSHOT_LUA = """
return {redis.call('HGETALL', KEYS[1]), redis.call('HGETALL', KEYS[2])}
"""

_DELETE_IF_MATCH_LUA = """
local deleted = 0
for i = 1, #KEYS do
    if redis.call('GET', KEYS[i]) == ARGV[i] then
        deleted = deleted + redis.call('DEL', KEYS[i])
    end
end
return deleted
"""


@dataclass(frozen=True)
class LuaReserveResult:
    code: str
    order_no: str
    available_stock: int | None = None
    spot_id: int | None = None
    price_cents: int | None = None
    stream_entry_id: str | None = None


@dataclass(frozen=True)
class RedisStockSnapshot:
    session_id: int
    total_stock: int
    available_stock: int
    quotas: dict[int, int]


def _milliseconds(value: datetime) -> int:
    if value.tzinfo is None:
        value = value.replace(tzinfo=UTC)
    return round(value.timestamp() * 1000)


def _utc_iso(value: datetime) -> str:
    if value.tzinfo is not None:
        value = value.astimezone(UTC).replace(tzinfo=None)
    return value.isoformat(timespec="milliseconds")


def _validate(order_no: str, quantity: int, ttl: int) -> None:
    # Lua 执行错误不会回滚之前的写入，先校验数量和过期参数。
    if not order_no or "|" in order_no:
        raise ValueError("订单号不能为空或包含分隔符")
    if type(quantity) is not int or quantity <= 0:
        raise ValueError("数量必须是正整数")
    if type(ttl) is not int or not 0 < ttl <= 2**53 - 1:
        raise ValueError("无效的过期秒数")


class StockLuaRepository:
    def __init__(self, cache_gateway: CacheGateway, *, prefix: str = "ticket"):
        self.cache = cache_gateway
        self.prefix = prefix

    def _stock_keys(self, session_id: int) -> tuple[str, str]:
        return (
            f"{self.prefix}:stock:meta:{session_id}",
            f"{self.prefix}:stock:quota:{session_id}",
        )

    def _idem_key(self, request_id: str) -> str:
        return f"{self.prefix}:booking:idem:{request_id}"

    def _released_key(self, order_no: str) -> str:
        return f"{self.prefix}:booking:released:{order_no}"

    async def warm_session(
        self, record: TicketSessionRecord, user_quotas: dict[int, int], *,
        only_if_missing: bool = False,
    ) -> None:
        script = _WARM_LUA
        if only_if_missing:
            script = "if redis.call('EXISTS', KEYS[1]) == 1 then return 0 end\n" + script
        await self.cache.eval(
            script, 2, *self._stock_keys(record.session_id),
            record.spot_id, record.price_cents, record.total_stock, record.available_stock,
            record.per_user_limit, record.status,
            _milliseconds(record.sale_start_at), _milliseconds(record.sale_end_at),
            *(value for pair in user_quotas.items() for value in pair),
        )

    async def clear_session(
        self, session_id: int, request_ids: Sequence[str] = (), order_nos: Sequence[str] = ()
    ) -> None:
        await self.cache.delete(
            *self._stock_keys(session_id),
            *(self._idem_key(rid) for rid in request_ids),
            *(self._released_key(order) for order in order_nos),
        )

    async def cleanup_orphan_idems(self, session_id: int, existing_order_nos: set[str]) -> int:
        keys = await self.cache.scan_keys(f"{self.prefix}:booking:idem:*")
        values = await self.cache.mget(keys)
        orphans = []
        for key, value in zip(keys, values, strict=True):
            if not value:
                continue
            parts = value.split("|")
            if len(parts) != 4 or not all(parts):
                continue
            order_no, _, sid, _ = parts
            if sid == str(session_id) and order_no not in existing_order_nos:
                orphans.append((key, value))
        deleted = 0
        for start in range(0, len(orphans), 500):
            chunk_keys, chunk_vals = zip(*orphans[start : start + 500], strict=True)
            count = await self.cache.eval(
                _DELETE_IF_MATCH_LUA, len(chunk_keys), *chunk_keys, *chunk_vals
            )
            deleted += int(count)
        return deleted

    async def reserve_atomic(
        self,
        request_id: str,
        user_id: int,
        session_id: int,
        quantity: int,
        now_ms: int,
        order_no: str,
        idem_ttl_seconds: int = 86400,
        *,
        stream_key: str | None = None,
        created_at: datetime | None = None,
        expire_at: datetime | None = None,
    ) -> LuaReserveResult:
        _validate(order_no, quantity, idem_ttl_seconds)
        keys = [*self._stock_keys(session_id), self._idem_key(request_id)]
        extra = []
        if stream_key is not None:
            if not stream_key:
                raise ValueError("消息队列键名不能为空")
            if created_at is None or expire_at is None:
                raise ValueError("入队时必须提供创建时间和过期时间")
            keys.append(stream_key)
            extra = [request_id, _utc_iso(created_at), _utc_iso(expire_at)]
        code, order, *details = await self.cache.eval(
            RESERVE_STOCK_LUA, len(keys), *keys,
            user_id, session_id, quantity, now_ms, order_no, idem_ttl_seconds, *extra,
        )
        return LuaReserveResult(
            code, order, *map(int, details[:3]),
            stream_entry_id=str(details[3]) if len(details) > 3 else None,
        )

    async def release_atomic(
        self,
        order_no: str,
        user_id: int,
        session_id: int,
        quantity: int,
        release_ttl_seconds: int = 86400,
        *,
        request_id: str | None = None,
    ) -> bool:
        _validate(order_no, quantity, release_ttl_seconds)
        keys = [*self._stock_keys(session_id), self._released_key(order_no)]
        if request_id is not None:
            keys.append(self._idem_key(request_id))
        return bool(await self.cache.eval(
            RELEASE_STOCK_LUA, len(keys), *keys,
            user_id, quantity, release_ttl_seconds, f"{order_no}|{user_id}|{session_id}|{quantity}",
        ))

    async def get_snapshot(self, session_id: int) -> RedisStockSnapshot | None:
        meta, quota = await self.cache.eval(_SNAPSHOT_LUA, 2, *self._stock_keys(session_id))
        if not meta:
            return None
        fields = dict(zip(meta[::2], meta[1::2], strict=True))
        quotas = {int(k): int(v) for k, v in zip(quota[::2], quota[1::2], strict=True)}
        return RedisStockSnapshot(
            session_id, int(fields["total_stock"]), int(fields["available_stock"]), quotas
        )
