"""在真实 MySQL 8.4 + Redis 7.4 上验证 V2 异步削峰、积压恢复、消费幂等与 DLQ。"""

import asyncio
import os
from collections import Counter
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from uuid import uuid4

import pytest
from httpx import ASGITransport, AsyncClient
from sqlalchemy import delete, func, select

from app.core.config import Settings
from app.db.models import BookingOrder, ScenicSpot, TicketSession, UserSessionQuota
from app.main import create_app
from app.repositories.booking_stream_repo import BookingStreamMessage
from app.services.booking_consumer_service import BookingConsumerService

pytestmark = [
    pytest.mark.skipif(os.getenv("RUN_DB_TESTS") != "1", reason="需设置 RUN_DB_TESTS=1"),
    pytest.mark.asyncio,
]


@asynccontextmanager
async def _booking_case(claim_idle_ms: int = 30000):
    tag = uuid4().hex[:8]
    stream_key = f"stream:test:booking:{tag}"
    dlq_key = f"stream:test:dlq:{tag}"
    group_name = f"group-{tag}"
    settings = Settings(
        order_sweep_enabled=False,
        booking_stream_key=stream_key,
        booking_dlq_stream_key=dlq_key,
        booking_stream_group=group_name,
        booking_stream_max_retries=3,
        booking_stream_claim_idle_ms=claim_idle_ms,
    )
    app = create_app(settings)
    request_ids: list[str] = []
    order_nos: list[str] = []

    async with app.router.lifespan_context(app):
        gateway = app.state.db_gateway
        cache = app.state.cache_gateway
        assert gateway is not None and cache is not None
        now = datetime.now(UTC).replace(tzinfo=None)
        async with gateway.session() as db, db.begin():
            spot = ScenicSpot(code=f"v2-async-{tag}", name="异步削峰测试景区")
            db.add(spot)
            await db.flush()
            ticket = TicketSession(
                spot_id=spot.id,
                session_date=now.date(),
                time_slot="全天",
                ticket_name="异步压测票",
                price_cents=8800,
                total_stock=20,
                available_stock=20,
                per_user_limit=1,
                sale_start_at=now - timedelta(hours=1),
                sale_end_at=now + timedelta(hours=1),
            )
            db.add(ticket)
            await db.flush()
            spot_id, session_id = spot.id, ticket.id

        try:
            yield app, tag, spot_id, session_id, request_ids, order_nos
        finally:
            await app.state.stock_lua_repo.clear_session(session_id, request_ids, order_nos)
            await cache.delete(stream_key, dlq_key, f"ticket:session:{session_id}")
            async with gateway.session() as db, db.begin():
                for model in (BookingOrder, UserSessionQuota):
                    await db.execute(delete(model).where(model.session_id == session_id))
                await db.execute(delete(TicketSession).where(TicketSession.id == session_id))
                await db.execute(delete(ScenicSpot).where(ScenicSpot.id == spot_id))


async def test_v2_async_peak_shaving_backlog_idempotency_and_dlq():
    async with _booking_case() as case:
        app, tag, spot_id, session_id, request_ids, order_nos = case
        gateway = app.state.db_gateway
        # 1. 不启动 Consumer，100 并发抢 20 张票：验证 202 异步受理与真实积压。
        payloads = []
        for uid in range(1, 101):
            rid = f"v2-req-{tag}-{uid}"
            request_ids.append(rid)
            payloads.append(
                {"request_id": rid, "user_id": uid, "session_id": session_id, "quantity": 1}
            )

        transport = ASGITransport(app=app, raise_app_exceptions=False)
        async with AsyncClient(transport=transport, base_url="http://test") as client:
            responses = await asyncio.gather(
                *(client.post("/api/v2/bookings", json=body) for body in payloads)
            )
            assert Counter(r.status_code for r in responses) == {202: 20, 409: 80}
            accepted = [r.json() for r in responses if r.status_code == 202]
            order_nos.extend(item["order_no"] for item in accepted)
            assert all(item["status"] == "QUEUED" for item in accepted)
            assert all(
                r.json()["code"] == "OUT_OF_STOCK" for r in responses if r.status_code == 409
            )

            # Consumer 未启动前，MySQL 尚无订单落库，Redis Stream 精准积压 20 条。
            async with gateway.session() as db:
                before_db_count = await db.scalar(
                    select(func.count())
                    .select_from(BookingOrder)
                    .where(BookingOrder.session_id == session_id)
                )
                assert before_db_count == 0
            stats_before = (await client.get("/api/v2/stream/stats")).json()
            assert stats_before["stream_len"] == 20
            assert stats_before["dlq_len"] == 0

        # 2. 启动 Consumer 消化积压并核验 MySQL 与 Redis 双端守恒。
        consumer = BookingConsumerService(
            app.state.booking_repo, app.state.booking_stream_repo, max_retries=3
        )
        drained = await consumer.drain_until_empty(f"worker-{tag}")
        assert drained["created"] == 20
        assert drained["dlq"] == 0

        async with gateway.session() as db:
            saved_session = await db.get(TicketSession, session_id)
            count, sold = (
                await db.execute(
                    select(func.count(), func.sum(BookingOrder.quantity)).where(
                        BookingOrder.session_id == session_id
                    )
                )
            ).one()
            assert count == sold == 20
            assert saved_session.available_stock == 0
            quotas = dict(
                (
                    await db.execute(
                        select(UserSessionQuota.user_id, UserSessionQuota.booked_qty).where(
                            UserSessionQuota.session_id == session_id
                        )
                    )
                ).all()
            )
            assert sum(quotas.values()) == 20
        redis_snap = await app.state.stock_lua_repo.get_snapshot(session_id)
        assert redis_snap is not None
        assert redis_snap.available_stock == 0
        assert sum(redis_snap.quotas.values()) == 20

        # 3. 同一已落库订单消息重复投递 3 次，验证 Consumer 绝对幂等（不重复扣减）。
        first_order = await app.state.booking_repo.get_order_by_order_no(order_nos[0])
        assert first_order is not None
        dup_msg = BookingStreamMessage(
            order_no=first_order.order_no,
            request_id=first_order.request_id,
            user_id=first_order.user_id,
            spot_id=first_order.spot_id,
            session_id=first_order.session_id,
            quantity=first_order.quantity,
            amount_cents=first_order.amount_cents,
            expire_at=first_order.expire_at,
            created_at=first_order.created_at,
        )
        for _ in range(3):
            await app.state.booking_stream_repo.publish(dup_msg)
        dup_result = await consumer.drain_until_empty(f"worker-{tag}")
        assert dup_result["deduplicated"] == 3
        assert dup_result["created"] == 0
        assert dup_result["dlq"] == 0

        # 4. 投递 1 条指向不存在场次的坏消息，验证经 max_retries=3 次重试后精准进 DLQ。
        bad_order_no = f"BKBAD{tag.upper()}00001"
        now = datetime.now(UTC).replace(tzinfo=None)
        bad_msg = BookingStreamMessage(
            order_no=bad_order_no,
            request_id=f"bad-req-{tag}",
            user_id=999999,
            spot_id=spot_id,
            session_id=session_id + 999999,
            quantity=1,
            amount_cents=8800,
            expire_at=now + timedelta(minutes=5),
            created_at=now,
        )
        await app.state.booking_stream_repo.publish(bad_msg)
        dlq_result = await consumer.drain_until_empty(f"worker-{tag}")
        assert dlq_result["retried"] == 2
        assert dlq_result["dlq"] == 1

        dlq_entries = await app.state.booking_stream_repo.read_dlq()
        assert len(dlq_entries) == 1
        assert dlq_entries[0]["order_no"] == bad_order_no
        assert dlq_entries[0]["attempt"] == "2"
        assert dlq_entries[0]["error"]
        final_stats = await app.state.booking_stream_repo.get_stats()
        assert final_stats.pending_count == 0
        assert final_stats.dlq_len == 1


async def test_v2_cross_worker_xautoclaim_takeover():
    async with _booking_case(claim_idle_ms=0) as case:
        app, tag, spot_id, session_id, request_ids, order_nos = case
        stream = app.state.booking_stream_repo
        request_id = f"takeover-{tag}"
        request_ids.append(request_id)
        payload = {"request_id": request_id, "user_id": 7, "session_id": session_id, "quantity": 1}
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            response = await client.post("/api/v2/bookings", json=payload)
            assert response.status_code == 202
            order_no = response.json()["order_no"]
            order_nos.append(order_no)

        # 模拟原消费者拉取后崩溃，消息留在待确认列表。
        await stream.ensure_group()
        entries = await stream.read_batch("worker-dead", block_ms=None)
        assert len(entries) == 1
        message = entries[0].message
        assert message.order_no == order_no and message.request_id == request_id
        assert message.spot_id == spot_id and message.amount_cents == 8800
        assert (await stream.get_stats()).pending_count == 1
        assert await app.state.booking_repo.get_order_by_order_no(order_no) is None

        consumer = BookingConsumerService(app.state.booking_repo, stream)
        result = await consumer.drain_until_empty("worker-live")
        assert result["processed"] == result["created"] == 1
        stats = await stream.get_stats()
        assert stats.pending_count == stats.dlq_len == 0

        async with app.state.db_gateway.session() as db:
            order = (await db.scalars(
                select(BookingOrder).where(BookingOrder.session_id == session_id)
            )).one()
            assert order.order_no == order_no and order.request_id == request_id
            assert order.user_id == 7 and order.quantity == 1
            ticket = await db.get(TicketSession, session_id)
            assert ticket.available_stock + order.quantity == ticket.total_stock == 20
            quota = await db.scalar(
                select(UserSessionQuota.booked_qty).where(
                    UserSessionQuota.session_id == session_id, UserSessionQuota.user_id == 7
                )
            )
            assert quota == 1
        snapshot = await app.state.stock_lua_repo.get_snapshot(session_id)
        assert snapshot is not None and snapshot.quotas == {7: 1}
        assert snapshot.available_stock == 19 and snapshot.total_stock == 20


async def test_v2_failed_xadd_allows_same_request_retry():
    async with _booking_case() as case:
        app, tag, _, session_id, request_ids, order_nos = case
        cache = app.state.cache_gateway
        stream = app.state.booking_stream_repo
        request_id = f"retry-{tag}"
        request_ids.append(request_id)
        payload = {"request_id": request_id, "user_id": 8, "session_id": session_id, "quantity": 1}
        # 用错误的键类型触发入队失败。
        await cache.set(stream.stream_key, "wrong-type", ex=60)
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            failed = await client.post("/api/v2/bookings", json=payload)
            assert failed.status_code == 503
            assert failed.json()["code"] == "QUEUE_UNAVAILABLE"
            snapshot = await app.state.stock_lua_repo.get_snapshot(session_id)
            assert snapshot is not None and snapshot.available_stock == 20
            assert snapshot.quotas == {}

            await cache.delete(stream.stream_key)
            accepted = await client.post("/api/v2/bookings", json=payload)
            assert accepted.status_code == 202
            order_nos.append(accepted.json()["order_no"])
            replay = await client.post("/api/v2/bookings", json=payload)
            assert replay.status_code == 200 and replay.json() == accepted.json()
            assert (await stream.get_stats()).stream_len == 1
