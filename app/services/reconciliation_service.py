from dataclasses import dataclass
from datetime import datetime

from app.core.exceptions import AppError
from app.repositories.booking_repo import BookingRepository, SessionReconcileState
from app.repositories.session_cache_repo import SessionCacheRepository
from app.repositories.session_repo import SessionRepository, TicketSessionRecord
from app.repositories.stock_lua_repo import RedisStockSnapshot, StockLuaRepository
from app.services.booking_consumer_service import BookingConsumerService
from app.services.booking_service import close_expired_orders, invalidate_session_cache


@dataclass(frozen=True)
class ReconcileReport:
    session_id: int
    drained_orders: int
    expired_closed: int
    mysql_total_stock: int
    mysql_available_stock: int
    mysql_pending_qty: int
    mysql_paid_qty: int
    mysql_ok: bool
    redis_present_before: bool
    redis_stock_diff_before: int | None
    redis_quota_mismatch_before: int
    repaired: bool
    orphan_idems_cleaned: int
    redis_available_stock_after: int | None
    ok: bool
    failures: list[str]


def quota_mismatch_count(actual: dict[int, int], expected: dict[int, int]) -> int:
    users = actual.keys() | expected.keys()
    return sum(actual.get(uid, 0) != expected.get(uid, 0) for uid in users)


def mysql_summary(
    record: TicketSessionRecord, state: SessionReconcileState, expect_no_pending: bool
) -> dict:
    pending = state.orders.get("PENDING_PAY", {}).get("qty", 0)
    paid = state.orders.get("PAID", {}).get("qty", 0)
    active = pending + paid
    available, total = record.available_stock, record.total_stock
    booked = sum(state.quota_by_user.values())
    maximum = max(state.quota_by_user.values(), default=0)
    mismatches = quota_mismatch_count(state.quota_by_user, state.active_by_user)
    over_limit = sum(qty > record.per_user_limit for qty in state.active_by_user.values())
    checks = {
        "MySQL 余票为负数": available >= 0,
        "MySQL 总库存与余票、待支付和已支付票数之和不符": total == available + active,
        "MySQL 有效票数与配额总数不符": active == booked,
        "MySQL 用户配额超过限购数量": maximum <= record.per_user_limit,
        "MySQL 用户配额与有效订单不符": mismatches == 0,
        "MySQL 用户有效票数超过限购数量": over_limit == 0,
    }
    if expect_no_pending:
        checks["仍有待支付订单"] = pending == 0 and "PENDING_PAY" not in state.orders
        checks["MySQL 总库存与余票、已支付票数之和不符"] = total == available + paid
    return {
        "session_id": record.session_id,
        "total_stock": total,
        "available_stock": available,
        "per_user_limit": record.per_user_limit,
        "orders": state.orders,
        "pending_qty": pending,
        "paid_qty": paid,
        "active_qty": active,
        "sum_booked_qty": booked,
        "max_booked_qty": maximum,
        "user_quota_mismatch_count": mismatches,
        "user_over_limit_count": over_limit,
        "failures": [reason for reason, passed in checks.items() if not passed],
    }


def redis_failures(
    snap: RedisStockSnapshot | None,
    record: TicketSessionRecord,
    quota_mismatches: int,
    paid_qty: int | None = None,
) -> list[str]:
    if snap is None:
        return ["Redis 场次库存未预热"]
    failures = []
    if snap.total_stock != record.total_stock:
        failures.append("Redis 与 MySQL 总库存不符")
    if snap.available_stock != record.available_stock:
        failures.append(
            f"Redis 余票 {snap.available_stock} 与 MySQL 余票 {record.available_stock} 不符"
        )
    if quota_mismatches:
        failures.append(f"Redis 与 MySQL 有 {quota_mismatches} 位用户配额不符")
    if paid_qty is not None and snap.total_stock != snap.available_stock + paid_qty:
        failures.append("Redis 总库存与余票、已支付票数之和不符")
    return failures


class ReconciliationService:
    def __init__(
        self,
        session_repo: SessionRepository,
        booking_repo: BookingRepository,
        stock_lua_repo: StockLuaRepository | None = None,
        consumer_service: BookingConsumerService | None = None,
        cache_repo: SessionCacheRepository | None = None,
    ):
        self.session_repo = session_repo
        self.booking_repo = booking_repo
        self.stock_lua_repo = stock_lua_repo
        self.consumer_service = consumer_service
        self.cache_repo = cache_repo

    async def reconcile_session(
        self,
        session_id: int,
        *,
        drain_first: bool = False,
        close_expired: bool = False,
        repair: bool = False,
        expect_no_pending: bool = False,
        consumer_name: str = "reconcile-worker",
        now: datetime | None = None,
    ) -> ReconcileReport:
        """修复前暂停场次写入并排空消息，避免把待落库的预扣当作孤立订单。"""
        drained_orders = expired_closed = 0
        if drain_first and self.consumer_service is not None:
            stats = await self.consumer_service.drain_until_empty(consumer_name)
            drained_orders = stats["created"]
        if close_expired:
            while True:
                closed = await close_expired_orders(
                    self.booking_repo,
                    stock_lua_repo=self.stock_lua_repo,
                    cache_repo=self.cache_repo,
                    now=now,
                    session_id=session_id,
                )
                expired_closed += closed
                if closed < 100:
                    break

        # 先确认消费组已排空，再读取用于校准的数据库快照。
        failures = []
        if repair and self.consumer_service is not None:
            stream_stats = await self.consumer_service.stream_repo.get_stats()
            if stream_stats.pending_count > 0 or stream_stats.lag > 0:
                failures.append(
                    f"预约消息消费组未排空，禁止修复：pending={stream_stats.pending_count}，"
                    f"lag={stream_stats.lag}"
                )

        record = await self.session_repo.get_session_with_spot(session_id)
        if record is None:
            raise AppError(404, "SESSION_NOT_FOUND", "预约场次不存在")
        state = await self.booking_repo.get_session_reconcile_state(session_id)
        summary = mysql_summary(record, state, expect_no_pending)
        mysql_ok = not summary["failures"]
        failures.extend(summary["failures"])

        stock = self.stock_lua_repo
        before = after = None
        diff = None
        mismatches = cleaned = 0
        repaired = False
        if stock is not None:
            before = after = await stock.get_snapshot(session_id)
            if before is not None:
                diff = before.available_stock - record.available_stock
            mismatches = quota_mismatch_count(before.quotas if before else {}, state.active_by_user)
            final_mismatches = mismatches
            if repair and not failures:
                if before is None or diff or mismatches or before.total_stock != record.total_stock:
                    await stock.warm_session(record, state.active_by_user, only_if_missing=False)
                    repaired = True
                cleaned = await stock.cleanup_orphan_idems(session_id, state.existing_order_nos)
                repaired = repaired or cleaned > 0
                if repaired and self.cache_repo is not None:
                    await invalidate_session_cache(self.cache_repo, session_id)
                after = await stock.get_snapshot(session_id)
                final_mismatches = quota_mismatch_count(
                    after.quotas if after else {}, state.active_by_user
                )
            failures.extend(
                redis_failures(
                    after,
                    record,
                    final_mismatches,
                    summary["paid_qty"] if expect_no_pending else None,
                )
            )

        return ReconcileReport(
            session_id=session_id,
            drained_orders=drained_orders,
            expired_closed=expired_closed,
            mysql_total_stock=record.total_stock,
            mysql_available_stock=record.available_stock,
            mysql_pending_qty=summary["pending_qty"],
            mysql_paid_qty=summary["paid_qty"],
            mysql_ok=mysql_ok,
            redis_present_before=before is not None,
            redis_stock_diff_before=diff,
            redis_quota_mismatch_before=mismatches,
            repaired=repaired,
            orphan_idems_cleaned=cleaned,
            redis_available_stock_after=after.available_stock if after else None,
            ok=not failures,
            failures=failures,
        )
