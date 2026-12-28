"""消费异步预约订单。每个并行进程使用独立名称，重启时沿用原名称。"""

import argparse
import asyncio
import logging
import signal
import socket
import sys
from contextlib import AsyncExitStack
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from app.core.config import get_settings
from app.db.redis import RedisManager
from app.db.session import DatabaseManager
from app.repositories.booking_repo import BookingRepository
from app.repositories.booking_stream_repo import BookingStreamRepository
from app.services.booking_consumer_service import BookingConsumerService


async def main() -> None:
    settings = get_settings()
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--consumer-name", default=socket.gethostname())
    parser.add_argument("--batch-size", type=int, default=settings.booking_consumer_batch_size)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--once", action="store_true", help="只消费一个批次后退出")
    mode.add_argument("--drain", action="store_true", help="循环消费直到队列排空后退出")
    args = parser.parse_args()
    if args.batch_size < 1:
        parser.error("--batch-size 必须为正整数")
    logging.basicConfig(level=settings.log_level)
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    async with AsyncExitStack() as stack:
        db = DatabaseManager(settings)
        stack.push_async_callback(db.dispose)
        redis = RedisManager(settings)
        stack.push_async_callback(redis.aclose)
        stream = BookingStreamRepository(
            redis, settings.booking_stream_key, settings.booking_dlq_stream_key,
            settings.booking_stream_group,
            claim_idle_ms=settings.booking_stream_claim_idle_ms,
        )
        worker = BookingConsumerService(
            BookingRepository(db), stream, settings.booking_stream_max_retries
        )
        # 收到中断信号后完成当前批次，再关闭连接池。
        previous = signal.signal(signal.SIGINT, lambda *_: loop.call_soon_threadsafe(stop.set))
        stack.callback(signal.signal, signal.SIGINT, previous)
        if args.drain:
            totals = await worker.drain_until_empty(args.consumer_name, args.batch_size)
            logging.info("排空消费汇总 %s", totals)
            return
        while not stop.is_set():
            try:
                stats = await worker.process_batch(
                    args.consumer_name, args.batch_size, block_ms=None if args.once else 1000
                )
            except Exception:
                if args.once:
                    raise
                logging.exception("消费失败，稍后重试")
                await asyncio.sleep(1)
                continue
            if stats["processed"] or args.once:
                logging.info("消费结果 %s", stats)
            if args.once:
                break


if __name__ == "__main__":
    asyncio.run(main())
