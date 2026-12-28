"""按场次核对库存。修复前请暂停场次写入并排空消息。"""

import argparse
import asyncio
import json
import sys
from contextlib import AsyncExitStack
from dataclasses import asdict
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from app.core.config import get_settings
from app.core.exceptions import AppError
from app.db.redis import RedisManager
from app.db.session import DatabaseManager
from app.repositories.booking_repo import BookingRepository
from app.repositories.booking_stream_repo import BookingStreamRepository
from app.repositories.session_cache_repo import SessionCacheRepository
from app.repositories.session_repo import SessionRepository
from app.repositories.stock_lua_repo import StockLuaRepository
from app.services.booking_consumer_service import BookingConsumerService
from app.services.reconciliation_service import ReconciliationService


async def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--session-id", required=True, type=int)
    parser.add_argument("--drain-stream", action="store_true", help="先消费整个预约消息流")
    parser.add_argument("--close-expired", action="store_true", help="关闭当前场次超时订单")
    parser.add_argument("--repair", action="store_true", help="校准库存和配额并清理孤立幂等键")
    parser.add_argument("--expect-no-pending", action="store_true", help="要求无待支付订单")
    parser.add_argument("--consumer-name", default="reconcile-cli")
    parser.add_argument("--claim-idle-ms", type=int, default=0, help="接管等待毫秒数，默认立即接管")
    args = parser.parse_args()
    if args.claim_idle_ms < 0:
        parser.error("--claim-idle-ms 不能为负数")

    try:
        settings = get_settings().model_copy(update={"db_echo": False})
        async with AsyncExitStack() as stack:
            db = DatabaseManager(settings)
            stack.push_async_callback(db.dispose)
            redis = RedisManager(settings)
            stack.push_async_callback(redis.aclose)
            bookings = BookingRepository(db)
            stream = BookingStreamRepository(
                redis,
                settings.booking_stream_key,
                settings.booking_dlq_stream_key,
                settings.booking_stream_group,
                claim_idle_ms=args.claim_idle_ms,
            )
            service = ReconciliationService(
                SessionRepository(db),
                bookings,
                StockLuaRepository(redis),
                BookingConsumerService(bookings, stream, settings.booking_stream_max_retries),
                SessionCacheRepository(redis),
            )
            report = await service.reconcile_session(
                args.session_id,
                drain_first=args.drain_stream,
                close_expired=args.close_expired,
                repair=args.repair,
                expect_no_pending=args.expect_no_pending,
                consumer_name=args.consumer_name,
            )
    except Exception as exc:
        reason = exc.message if isinstance(exc, AppError) else f"对账执行失败，{type(exc).__name__}"
        result = {"session_id": args.session_id, "ok": False, "failures": [reason]}
        print(json.dumps(result, ensure_ascii=False))
        return 1
    print(json.dumps(asdict(report), ensure_ascii=False))
    return int(not report.ok)


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
