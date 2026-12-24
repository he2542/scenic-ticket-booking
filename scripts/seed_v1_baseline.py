"""初始化 V1 压测场次，重跑会清空该场次的订单和限购记录。"""

import argparse
import asyncio
import json
import sys
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

from sqlalchemy import delete, select

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from app.core.config import get_settings
from app.db.models import BookingOrder, ScenicSpot, TicketSession, UserSessionQuota
from app.db.session import DatabaseManager


async def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--spot-code", default="SPOT_BENCH_V1")
    parser.add_argument("--time-slot", default="09:00-12:00")
    parser.add_argument("--stock", type=int, default=1000)
    parser.add_argument("--limit", type=int, default=1)
    parser.add_argument("--price-cents", type=int, default=8800)
    args = parser.parse_args()
    if args.stock < 0 or args.limit < 1 or args.price_cents < 0:
        parser.error("库存和价格须非负，限购数量须至少为 1")

    db = DatabaseManager(get_settings().model_copy(update={"db_echo": False}))
    try:
        async with db.session() as conn, conn.begin():
            spot = await conn.scalar(select(ScenicSpot).filter_by(code=args.spot_code))
            if spot is None:
                spot = ScenicSpot(code=args.spot_code, name="V1 压测景区")
                conn.add(spot)
                await conn.flush()

            # 日期属于场次唯一键，固定日期以便跨天复用。
            key = dict(spot_id=spot.id, session_date=date(2099, 1, 1), time_slot=args.time_slot)
            slot = await conn.scalar(select(TicketSession).filter_by(**key).with_for_update())
            if slot is None:
                slot = TicketSession(**key, ticket_name="V1 压测票")
                conn.add(slot)
            else:
                for model in (BookingOrder, UserSessionQuota):
                    await conn.execute(delete(model).where(model.session_id == slot.id))

            now = datetime.now(UTC).replace(tzinfo=None)
            slot.total_stock = slot.available_stock = args.stock
            slot.per_user_limit = args.limit
            slot.price_cents = args.price_cents
            slot.sale_start_at = now - timedelta(hours=1)
            slot.sale_end_at = now + timedelta(hours=24)
            slot.status = 1
        result = {
            "spot_id": spot.id,
            "session_id": slot.id,
            "total_stock": slot.total_stock,
            "available_stock": slot.available_stock,
            "per_user_limit": slot.per_user_limit,
        }
        print(json.dumps(result))
    finally:
        await db.dispose()


if __name__ == "__main__":
    asyncio.run(main())
