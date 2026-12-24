"""核验单场次的库存、订单和限购记录。"""

import argparse
import asyncio
import json
import sys
from pathlib import Path

from sqlalchemy import func, select

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from app.core.config import get_settings
from app.core.order_status import OrderStatus
from app.db.models import BookingOrder, TicketSession, UserSessionQuota
from app.db.session import DatabaseManager


async def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--session-id", required=True, type=int)
    parser.add_argument("--expect-no-pending", action="store_true")
    args = parser.parse_args()
    sid = args.session_id
    db = DatabaseManager(get_settings().model_copy(update={"db_echo": False}))
    try:
        async with db.session() as conn:
            slot = await conn.get(TicketSession, sid)
            if slot is None:
                print(json.dumps({"session_id": sid, "ok": False, "failures": ["session_missing"]}))
                return 1
            rows = await conn.execute(
                select(BookingOrder.status, func.count(), func.sum(BookingOrder.quantity))
                .where(BookingOrder.session_id == sid)
                .group_by(BookingOrder.status)
            )
            orders = {
                OrderStatus(status).name: {"count": count, "qty": int(qty)}
                for status, count, qty in rows
            }
            quota = UserSessionQuota.booked_qty
            sums = await conn.execute(
                select(func.sum(quota), func.max(quota)).where(UserSessionQuota.session_id == sid)
            )
            booked, maximum = (int(value or 0) for value in sums.one())
    finally:
        await db.dispose()

    # 已关闭和已取消的订单不占库存。
    pending = orders.get("PENDING_PAY", {}).get("qty", 0)
    paid = orders.get("PAID", {}).get("qty", 0)
    active = pending + paid
    total, available = slot.total_stock, slot.available_stock
    checks = {
        "available_stock >= 0": available >= 0,
        "total_stock == available_stock + active_qty": total == available + active,
        "active_qty == sum_booked_qty": active == booked,
        "max_booked_qty <= per_user_limit": maximum <= slot.per_user_limit,
    }
    if args.expect_no_pending:
        checks["pending_qty == 0"] = pending == 0
        checks["pending_count == 0"] = "PENDING_PAY" not in orders
        checks["total_stock == available_stock + paid_qty"] = total == available + paid
    failures = [name for name, passed in checks.items() if not passed]
    result = {
        "session_id": sid,
        "total_stock": total,
        "available_stock": available,
        "per_user_limit": slot.per_user_limit,
        "orders": orders,
        "pending_qty": pending,
        "paid_qty": paid,
        "active_qty": active,
        "sum_booked_qty": booked,
        "max_booked_qty": maximum,
        "ok": not failures,
        "failures": failures,
    }
    print(json.dumps(result))
    return int(bool(failures))


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
