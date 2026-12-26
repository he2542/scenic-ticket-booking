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


_codec = TypeAdapter(BookingStreamMessage)


def _fields(message: BookingStreamMessage) -> dict[str, str]:
    return {key: str(value) for key, value in _codec.dump_python(message, mode="json").items()}


class BookingStreamRepository:
    def __init__(
        self, cache_gateway: CacheGateway, stream_key: str, dlq_key: str, group_name: str
    ):
        self.cache = cache_gateway
        self.stream_key = stream_key
        self.dlq_key = dlq_key
        self.group_name = group_name

    async def ensure_group(self) -> None:
        await self.cache.xgroup_create(self.stream_key, self.group_name)

    async def publish(self, message: BookingStreamMessage) -> str:
        return await self.cache.xadd(self.stream_key, _fields(message))

    async def read_batch(
        self, consumer_name: str, count: int = 50, block_ms: int | None = 200
    ) -> list[StreamEntry]:
        # 同名消费者重启后先恢复上次尚未确认的消息。
        entries = []
        for cursor in ("0", ">"):
            rows = await self.cache.xreadgroup(
                self.group_name, consumer_name, {self.stream_key: cursor},
                count=count, block=block_ms if cursor == ">" else None,
            )
            for _, batch in rows:
                for entry_id, fields in batch:
                    try:
                        message = _codec.validate_python(fields)
                    except ValidationError as exc:
                        # 无法反序列化的消息保留原文，避免阻塞后续订单。
                        await self._dead_letter(entry_id, fields or {}, str(exc))
                        continue
                    entries.append(StreamEntry(entry_id, message))
            if entries:
                break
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
        pending = await self.cache.xpending(self.stream_key, self.group_name)
        return StreamStats(
            stream_len=await self.cache.xlen(self.stream_key),
            pending_count=pending["pending"],
            dlq_len=await self.cache.xlen(self.dlq_key),
        )

    async def read_dlq(self, count: int = 50) -> list[dict[str, str]]:
        return [fields for _, fields in await self.cache.xrange(self.dlq_key, count=count)]
