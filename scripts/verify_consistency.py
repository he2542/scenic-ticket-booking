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
            active_rows = await conn.execute(
                select(BookingOrder.user_id, func.sum(BookingOrder.quantity))
                .where(
                    BookingOrder.session_id == sid,
                    BookingOrder.status.in_([OrderStatus.PENDING_PAY, OrderStatus.PAID]),
                )
                .group_by(BookingOrder.user_id)
            )
            active_by_user = {uid: int(qty) for uid, qty in active_rows}
            quota_rows = await conn.execute(
                select(UserSessionQuota.user_id, UserSessionQuota.booked_qty).where(
                    UserSessionQuota.session_id == sid
                )
            )
            quota_by_user = dict(quota_rows.all())
    finally:
        await db.dispose()

    # 已关闭和已取消的订单不占库存。
    pending = orders.get("PENDING_PAY", {}).get("qty", 0)
    paid = orders.get("PAID", {}).get("qty", 0)
    active = pending + paid
    total, available = slot.total_stock, slot.available_stock
    booked = sum(quota_by_user.values())
    maximum = max(quota_by_user.values(), default=0)
    user_quota_mismatch_count = 0
    user_over_limit_count = 0
    for uid in active_by_user.keys() | quota_by_user.keys():
        qty = active_by_user.get(uid, 0)
        if qty != quota_by_user.get(uid, 0):
            user_quota_mismatch_count += 1
        if qty > slot.per_user_limit:
            user_over_limit_count += 1
    checks = {
        "available_stock >= 0": available >= 0,
        "total_stock == available_stock + active_qty": total == available + active,
        "active_qty == sum_booked_qty": active == booked,
        "max_booked_qty <= per_user_limit": maximum <= slot.per_user_limit,
        "user_quota_mismatch_count == 0": user_quota_mismatch_count == 0,
        "user_over_limit_count == 0": user_over_limit_count == 0,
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
        "user_quota_mismatch_count": user_quota_mismatch_count,
        "user_over_limit_count": user_over_limit_count,
        "ok": not failures,
        "failures": failures,
    }
    print(json.dumps(result))
    return int(bool(failures))


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
