from datetime import date, datetime

import pytest
from fastapi.testclient import TestClient

from app.core.config import Settings
from app.main import create_app
from app.repositories.session_repo import TicketSessionRecord


class FakeSessionRepository:
    def __init__(self, record: TicketSessionRecord):
        self.records = {record.session_id: record}

    async def get_session_with_spot(self, session_id: int) -> TicketSessionRecord | None:
        return self.records.get(session_id)


@pytest.fixture
def client():
    record = TicketSessionRecord(
        session_id=42,
        spot_id=7,
        spot_code="LAKE",
        spot_name="湖畔公园",
        session_date=date(2027, 1, 2),
        time_slot="上午",
        ticket_name="成人票",
        price_cents=5000,
        total_stock=100,
        available_stock=23,
        per_user_limit=2,
        sale_start_at=datetime(2027, 1, 1, 8),
        sale_end_at=datetime(2027, 1, 2, 10),
        status=1,
    )
    app = create_app(Settings(database_url=None))
    with TestClient(app) as http:
        app.state.session_repo = FakeSessionRepository(record)
        yield http


def test_session_available_stock(client):
    response = client.get("/api/v1/sessions/42")
    assert response.status_code == 200
    assert response.json() == {
        "session_id": 42,
        "spot_id": 7,
        "spot_code": "LAKE",
        "spot_name": "湖畔公园",
        "session_date": "2027-01-02",
        "time_slot": "上午",
        "ticket_name": "成人票",
        "price_cents": 5000,
        "total_stock": 100,
        "available_stock": 23,
        "per_user_limit": 2,
        "sale_start_at": "2027-01-01T08:00:00",
        "sale_end_at": "2027-01-02T10:00:00",
        "status": 1,
    }


def test_session_not_found(client):
    response = client.get("/api/v1/sessions/43")
    assert response.status_code == 404
    assert response.json() == {"code": "SESSION_NOT_FOUND", "message": "预约场次不存在"}
