from collections.abc import Iterable
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from typing import Annotated

from pydantic import Field, TypeAdapter, ValidationError

from app.repositories.cache_gateway import CacheGateway


@dataclass(frozen=True)
class BookingStreamMessage:
    order_no: str
    request_id: str
    user_id: int
    spot_id: int
    session_id: int
    quantity: Annotated[int, Field(gt=0)]
    amount_cents: int
    expire_at: datetime
    created_at: datetime
    attempt: Annotated[int, Field(ge=0)] = 0


@dataclass(frozen=True)
class StreamEntry:
    entry_id: str
    message: BookingStreamMessage


@dataclass(frozen=True)
class StreamStats:
    stream_len: int
    pending_count: int
    dlq_len: int
    lag: int = 0


_codec = TypeAdapter(BookingStreamMessage)


def _fields(message: BookingStreamMessage) -> dict[str, str]:
    return {key: str(value) for key, value in _codec.dump_python(message, mode="json").items()}


class BookingStreamRepository:
    def __init__(
        self, cache_gateway: CacheGateway, stream_key: str, dlq_key: str, group_name: str,
        claim_idle_ms: int = 30000,
    ):
        self.cache = cache_gateway
        self.stream_key = stream_key
        self.dlq_key = dlq_key
        self.group_name = group_name
        self.claim_idle_ms = claim_idle_ms

    async def ensure_group(self) -> None:
        await self.cache.xgroup_create(self.stream_key, self.group_name)

    async def publish(self, message: BookingStreamMessage) -> str:
        return await self.cache.xadd(self.stream_key, _fields(message))

    async def read_batch(
        self, consumer_name: str, count: int = 50, block_ms: int | None = 200
    ) -> list[StreamEntry]:
        # 优先恢复自己的待确认消息，再接管超时消息，最后读取新消息。
        rows = await self.cache.xreadgroup(
            self.group_name, consumer_name, {self.stream_key: "0"}, count=count, block=None,
        )
        entries = await self._parse_entries(item for _, batch in rows for item in batch)
        if entries:
            return entries

        claimed = await self.cache.xautoclaim(
            self.stream_key, self.group_name, consumer_name, self.claim_idle_ms,
            start_id="0-0", count=count,
        )
        entries = await self._parse_entries(claimed)
        if entries:
            return entries

        rows = await self.cache.xreadgroup(
            self.group_name, consumer_name, {self.stream_key: ">"}, count=count, block=block_ms,
        )
        return await self._parse_entries(item for _, batch in rows for item in batch)

    async def _parse_entries(
        self, batch: Iterable[tuple[str, dict[str, str] | None]]
    ) -> list[StreamEntry]:
        entries = []
        for entry_id, fields in batch:
            if fields is None:
                await self.ack(entry_id)
                continue
            try:
                message = _codec.validate_python(fields)
            except ValidationError as exc:
                await self._dead_letter(entry_id, fields, str(exc))
                continue
            entries.append(StreamEntry(entry_id, message))
        return entries

    async def ack(self, entry_id: str) -> None:
        await self.cache.xack(self.stream_key, self.group_name, entry_id)

    async def republish_retry(self, entry: StreamEntry, error: str) -> str:
        message = replace(entry.message, attempt=entry.message.attempt + 1)
        new_id = await self.cache.xadd(self.stream_key, {**_fields(message), "error": error})
        await self.ack(entry.entry_id)
        return new_id

    async def _dead_letter(self, entry_id: str, fields: dict[str, str], error: str) -> str:
        dlq_id = await self.cache.xadd(self.dlq_key, {
            **fields,
            "origin_entry_id": entry_id,
            "error": error,
            "failed_at": datetime.now(UTC).isoformat(),
        })
        await self.ack(entry_id)
        return dlq_id

    async def send_to_dlq(self, entry: StreamEntry, error: str) -> str:
        return await self._dead_letter(entry.entry_id, _fields(entry.message), error)

    async def get_stats(self) -> StreamStats:
        await self.ensure_group()
        groups = await self.cache.xinfo_groups(self.stream_key)
        group = next((g for g in groups if g["name"] == self.group_name), {})
        # 同次读取待确认数和未投递数，避免漏掉刚被消费者取走的消息。
        pending = group.get("pending")
        if pending is None:
            pending = (await self.cache.xpending(self.stream_key, self.group_name))["pending"]
        stream_len = await self.cache.xlen(self.stream_key)
        lag = group.get("lag")
        return StreamStats(
            stream_len=stream_len,
            pending_count=pending,
            dlq_len=await self.cache.xlen(self.dlq_key),
            lag=int(lag) if isinstance(lag, int) else stream_len,
        )

    async def read_dlq(self, count: int = 50) -> list[dict[str, str]]:
        return [fields for _, fields in await self.cache.xrange(self.dlq_key, count=count)]
