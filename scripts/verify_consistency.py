"""核验单场次的库存、订单和限购记录。"""

import argparse
import asyncio
import json
import sys
from contextlib import AsyncExitStack
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from app.core.config import get_settings
from app.db.redis import RedisManager
from app.db.session import DatabaseManager
from app.repositories.booking_repo import BookingRepository
from app.repositories.session_repo import SessionRepository
from app.repositories.stock_lua_repo import StockLuaRepository
from app.services.reconciliation_service import mysql_summary, quota_mismatch_count, redis_failures


async def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--session-id", required=True, type=int)
    parser.add_argument("--expect-no-pending", action="store_true")
    parser.add_argument("--check-redis", action="store_true", help="同时核验 Redis 余票和用户配额")
    args = parser.parse_args()
    sid = args.session_id
    settings = get_settings().model_copy(update={"db_echo": False})
    async with AsyncExitStack() as stack:
        db = DatabaseManager(settings)
        stack.push_async_callback(db.dispose)
        record = await SessionRepository(db).get_session_with_spot(sid)
        if record is None:
            result = {"session_id": sid, "failures": ["预约场次不存在"]}
        else:
            state = await BookingRepository(db).get_session_reconcile_state(sid)
            result = mysql_summary(record, state, args.expect_no_pending)
            if args.check_redis:
                try:
                    redis = RedisManager(settings)
                    stack.push_async_callback(redis.aclose)
                    snap = await StockLuaRepository(redis).get_snapshot(sid)
                except Exception as exc:
                    result["failures"].append(f"读取 Redis 库存失败，{type(exc).__name__}")
                    result.update(redis_available_stock=None, redis_quota_mismatch_count=None)
                else:
                    count = quota_mismatch_count(snap.quotas if snap else {}, state.active_by_user)
                    result["redis_available_stock"] = snap.available_stock if snap else None
                    result["redis_quota_mismatch_count"] = count
                    result["failures"].extend(
                        redis_failures(
                            snap,
                            record,
                            count,
                            result["paid_qty"] if args.expect_no_pending else None,
                        )
                    )
    result["ok"] = not result["failures"]
    print(json.dumps(result, ensure_ascii=False))
    return int(not result["ok"])


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
