from datetime import datetime, timedelta

import pytest
from fastapi.testclient import TestClient

from app.core.config import Settings
from app.core.exceptions import AppError
from app.main import create_app
from app.repositories.booking_repo import BookingOrderRecord

PAYLOAD = {"request_id": "req-1", "user_id": 8, "session_id": 42}


class FakeBookingRepository:
    def __init__(self):
        self.order = None
        self.error = None

    async def create_booking_sync(self, request_id, user_id, session_id, quantity, expire_seconds):
        if self.error:
            raise self.error
        if self.order and self.order.request_id == request_id:
            return self.order, False
        now = datetime(2027, 1, 1, 8)
        self.order = BookingOrderRecord(
            order_no="BK001",
            request_id=request_id,
            user_id=user_id,
            spot_id=7,
            session_id=session_id,
            quantity=quantity,
            amount_cents=5000 * quantity,
            status=0,
            expire_at=now + timedelta(seconds=expire_seconds),
            paid_at=None,
            closed_at=None,
            created_at=now,
        )
        return self.order, True

    async def get_order_by_order_no(self, order_no):
        if self.order and self.order.order_no == order_no:
            return self.order
        return None


@pytest.fixture
def client():
    app = create_app(Settings(database_url=None, order_expire_seconds=5))
    with TestClient(app) as http:
        app.state.booking_repo = FakeBookingRepository()
        yield http


def test_create_and_read_order(client):
    response = client.post("/api/v1/bookings", json={**PAYLOAD, "quantity": 2})
    assert response.status_code == 201
    assert response.json() == {
        **PAYLOAD,
        "order_no": "BK001",
        "spot_id": 7,
        "quantity": 2,
        "amount_cents": 10000,
        "status": "PENDING_PAY",
        "expire_at": "2027-01-01T08:00:05",
        "paid_at": None,
        "closed_at": None,
        "created_at": "2027-01-01T08:00:00",
    }
    detail = client.get("/api/v1/orders/BK001")
    assert detail.status_code == 200
    assert detail.json() == response.json()


def test_replay(client):
    first = client.post("/api/v1/bookings", json=PAYLOAD)
    retry = client.post("/api/v1/bookings", json=PAYLOAD)
    assert first.status_code == 201
    assert first.json()["quantity"] == 1
    assert retry.status_code == 200
    assert retry.json() == first.json()


@pytest.mark.parametrize(
    ("code", "message"),
    [
        ("OUT_OF_STOCK", "余票不足"),
        ("LIMIT_EXCEEDED", "超出单人限购数量"),
        ("IDEMPOTENCY_CONFLICT", "幂等键对应请求参数不一致"),
    ],
)
def test_booking_conflict(client, code, message):
    client.app.state.booking_repo.error = AppError(409, code, message)
    response = client.post("/api/v1/bookings", json=PAYLOAD)
    assert response.status_code == 409
    assert response.json() == {"code": code, "message": message}


def test_order_not_found(client):
    response = client.get("/api/v1/orders/missing")
    assert response.status_code == 404
    assert response.json() == {"code": "ORDER_NOT_FOUND", "message": "订单不存在"}


@pytest.mark.parametrize("quantity", [0, -1, 21])
def test_invalid_quantity(client, quantity):
    response = client.post("/api/v1/bookings", json={**PAYLOAD, "quantity": quantity})
    assert response.status_code == 422
    assert response.json()["code"] == "VALIDATION_ERROR"
