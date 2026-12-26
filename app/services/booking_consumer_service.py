from app.repositories.booking_repo import BookingRepository
from app.repositories.booking_stream_repo import BookingStreamRepository


def _counters() -> dict[str, int]:
    return dict.fromkeys(("processed", "created", "deduplicated", "retried", "dlq"), 0)


class BookingConsumerService:
    def __init__(
        self, booking_repo: BookingRepository, stream_repo: BookingStreamRepository,
        max_retries: int = 3,
    ):
        self.booking_repo = booking_repo
        self.stream_repo = stream_repo
        self.max_retries = max_retries

    async def process_batch(
        self, consumer_name: str, count: int = 50, block_ms: int | None = 100
    ) -> dict[str, int]:
        stats = _counters()
        await self.stream_repo.ensure_group()
        entries = await self.stream_repo.read_batch(consumer_name, count, block_ms)
        for entry in entries:
            try:
                _, created = await self.booking_repo.persist_async_order(entry.message)
            except Exception as exc:
                error = str(exc) or type(exc).__name__
                if entry.message.attempt + 1 < self.max_retries:
                    await self.stream_repo.republish_retry(entry, error)
                    stats["retried"] += 1
                else:
                    await self.stream_repo.send_to_dlq(entry, error)
                    stats["dlq"] += 1
            else:
                # 确认失败时保留待处理记录，避免把已提交订单误送到死信队列。
                await self.stream_repo.ack(entry.entry_id)
                stats["created" if created else "deduplicated"] += 1
            stats["processed"] += 1
        return stats

    async def drain_until_empty(
        self, consumer_name: str, batch_size: int = 50, max_rounds: int = 200
    ) -> dict[str, int]:
        totals = _counters()
        for _ in range(max_rounds):
            batch = await self.process_batch(consumer_name, batch_size, block_ms=None)
            if not batch["processed"]:
                break
            for key, value in batch.items():
                totals[key] += value
        return totals
