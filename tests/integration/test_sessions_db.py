"""在已执行 Alembic 初始迁移的 MySQL 8.4 测试库上运行。"""

import os
from datetime import date, datetime
from uuid import uuid4

import pytest
from httpx import ASGITransport, AsyncClient
from sqlalchemy import delete, text, update
from sqlalchemy.exc import DBAPIError

from app.core.config import Settings
from app.db.models import ScenicSpot, TicketSession
from app.main import create_app

pytestmark = [
    pytest.mark.skipif(os.getenv("RUN_DB_TESTS") != "1", reason="需设置 RUN_DB_TESTS=1"),
    pytest.mark.asyncio,
]


async def test_sessions_db():
    app = create_app(Settings(order_sweep_enabled=False))
    async with app.router.lifespan_context(app):
        gateway = app.state.db_gateway
        assert gateway is not None, "请配置测试库 DATABASE_URL"
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            health = await client.get("/health")
            assert health.status_code == 200
            assert health.json()["database"] == "ok"

            # 提交后，接口使用的独立会话才能读取测试数据。
            async with gateway.session() as db, db.begin():
                version = await db.scalar(text("SELECT VERSION()"))
                assert version.startswith("8.4."), version
                spot = ScenicSpot(code=f"test-{uuid4().hex}", name="测试景区")
                db.add(spot)
                await db.flush()
                ticket = TicketSession(
                    spot_id=spot.id,
                    session_date=date(2027, 1, 2),
                    time_slot="上午",
                    ticket_name="成人票",
                    price_cents=5000,
                    total_stock=100,
                    available_stock=37,
                    sale_start_at=datetime(2027, 1, 1, 8, 0, 0, 123000),
                    sale_end_at=datetime(2027, 1, 2, 10),
                )
                db.add(ticket)
                await db.flush()
                spot_id, session_id = spot.id, ticket.id

            try:
                response = await client.get(f"/api/v1/sessions/{session_id}")
                assert response.status_code == 200
                body = response.json()
                assert body["session_id"] == session_id
                assert body["spot_id"] == spot_id
                assert body["spot_code"] == spot.code
                assert body["spot_name"] == spot.name
                assert body["total_stock"] == 100
                assert body["available_stock"] == 37
                assert datetime.fromisoformat(body["sale_start_at"]) == ticket.sale_start_at

                async with gateway.session() as db:
                    with pytest.raises(DBAPIError) as error:
                        await db.execute(
                            update(TicketSession)
                            .where(TicketSession.id == session_id)
                            .values(available_stock=-1)
                        )
                    assert error.value.orig.args[0] == 3819
                    assert "ck_ticket_session_available_stock" in str(error.value.orig)
            finally:
                async with gateway.session() as db, db.begin():
                    await db.execute(delete(TicketSession).where(TicketSession.id == session_id))
                    await db.execute(delete(ScenicSpot).where(ScenicSpot.id == spot_id))
