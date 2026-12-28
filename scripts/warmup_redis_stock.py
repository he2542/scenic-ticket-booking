"""从 MySQL 覆盖预热场次库存与限购额度。请在暂停该场次写入后执行。"""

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
from app.repositories.session_repo import SessionRepository
from app.repositories.stock_lua_repo import StockLuaRepository


async def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--session-id", required=True, type=int)
    sid = parser.parse_args().session_id
    settings = get_settings().model_copy(update={"db_echo": False})
    async with AsyncExitStack() as stack:
        db = DatabaseManager(settings)
        stack.push_async_callback(db.dispose)
        sessions = SessionRepository(db)
        record = await sessions.get_session_with_spot(sid)
        if record is None:
            raise SystemExit(f"场次 {sid} 不存在")
        quotas = await sessions.get_session_quotas(sid)
        redis = RedisManager(settings)
        stack.push_async_callback(redis.aclose)
        await StockLuaRepository(redis).warm_session(record, quotas)
        summary = {
            "session_id": sid,
            "total_stock": record.total_stock,
            "available_stock": record.available_stock,
            "quota_users": len(quotas),
        }
        print(json.dumps(summary))


if __name__ == "__main__":
    asyncio.run(main())
