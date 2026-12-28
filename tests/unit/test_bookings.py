from dataclasses import replace
from datetime import datetime, timedelta
from unittest.mock import AsyncMock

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


@pytest.mark.parametrize("request_id", ["   ", "\t\n", " req-1", "req-1 ", " req-1 "])
def test_invalid_request_id(client, request_id):
    response = client.post("/api/v1/bookings", json={**PAYLOAD, "request_id": request_id})
    assert response.status_code == 422
    assert response.json()["code"] == "VALIDATION_ERROR"


@pytest.mark.parametrize("quantity", [0, -1, 21])
def test_invalid_quantity(client, quantity):
    response = client.post("/api/v1/bookings", json={**PAYLOAD, "quantity": quantity})
    assert response.status_code == 422
    assert response.json()["code"] == "VALIDATION_ERROR"


@pytest.mark.parametrize(
    ("action", "code", "status", "field"),
    [("pay", 1, "PAID", "paid_at"), ("cancel", 3, "CANCELLED", "closed_at")],
)
def test_order_action(client, action, code, status, field):
    original = client.post("/api/v1/bookings", json=PAYLOAD).json()
    repo = client.app.state.booking_repo
    when = repo.order.created_at + timedelta(seconds=1)
    record = replace(repo.order, status=code, **{field: when})
    method = AsyncMock(return_value=(record, True) if action == "cancel" else record)
    setattr(repo, "cancel_order_with_status" if action == "cancel" else "pay_order", method)
    response = client.post(f"/api/v1/orders/BK001/{action}")
    assert response.status_code == 200
    assert response.json() == {**original, "status": status, field: when.isoformat()}
    method.assert_awaited_once_with("BK001")


@pytest.mark.parametrize(
    ("action", "code", "message"),
    [
        ("pay", "ORDER_EXPIRED", "订单已过期"),
        ("pay", "INVALID_ORDER_STATE", "当前订单状态不允许支付"),
        ("cancel", "INVALID_ORDER_STATE", "当前订单状态不允许取消"),
    ],
)
def test_order_action_conflict(client, action, code, message):
    method = AsyncMock(side_effect=AppError(409, code, message))
    name = "cancel_order_with_status" if action == "cancel" else "pay_order"
    setattr(client.app.state.booking_repo, name, method)
    response = client.post(f"/api/v1/orders/BK001/{action}")
    assert response.status_code == 409
    assert response.json() == {"code": code, "message": message}


def test_order_cursor_pages(client):
    original = client.post("/api/v1/bookings", json=PAYLOAD).json()
    repo = client.app.state.booking_repo
    newer = replace(repo.order, order_no="BK002", request_id="req-2")
    repo.list_orders_cursor = AsyncMock(return_value=([newer], 42, True))
    path = "/api/v1/orders/cursor?user_id=8&status=PENDING_PAY&limit=1"
    first = client.get(path)
    assert first.status_code == 200
    assert first.json() == {
        "items": [{**original, "order_no": "BK002", "request_id": "req-2"}],
        "limit": 1,
        "next_cursor_id": 42,
        "has_more": True,
    }
    repo.list_orders_cursor.assert_awaited_once_with(8, 0, None, 1)
    repo.list_orders_cursor.return_value = ([repo.order], None, False)
    last = client.get(f"{path}&cursor_id=42")
    assert last.status_code == 200
    assert last.json() == {
        "items": [original],
        "limit": 1,
        "next_cursor_id": None,
        "has_more": False,
    }
    repo.list_orders_cursor.assert_awaited_with(8, 0, 42, 1)
    repo.list_orders_cursor.return_value = ([], None, False)
    empty = client.get("/api/v1/orders/cursor?user_id=999")
    assert empty.status_code == 200
    assert empty.json() == {"items": [], "limit": 20, "next_cursor_id": None, "has_more": False}
    detail = client.get("/api/v1/orders/BK001")
    assert detail.status_code == 200
    assert detail.json() == original


@pytest.mark.parametrize("query", ["cursor_id=0", "limit=101", "status=UNKNOWN"])
def test_invalid_order_cursor_query(client, query):
    response = client.get(f"/api/v1/orders/cursor?user_id=8&{query}")
    assert response.status_code == 422
    assert response.json()["code"] == "VALIDATION_ERROR"


def test_order_pages(client):
    original = client.post("/api/v1/bookings", json=PAYLOAD).json()
    repo = client.app.state.booking_repo
    repo.list_orders_offset = AsyncMock(return_value=([repo.order], 3))
    response = client.get("/api/v1/orders?user_id=8&status=PENDING_PAY&page=2&page_size=2")
    assert response.status_code == 200
    assert response.json() == {"items": [original], "total": 3, "page": 2, "page_size": 2}
    repo.list_orders_offset.assert_awaited_once_with(8, 0, 2, 2)
    repo.list_orders_offset.reset_mock()
    repo.list_orders_offset.return_value = ([], 0)
    response = client.get("/api/v1/orders?user_id=9")
    assert response.json() == {"items": [], "total": 0, "page": 1, "page_size": 20}
    repo.list_orders_offset.assert_awaited_once_with(9, None, 1, 20)


@pytest.mark.parametrize(
    "params",
    [{"status": "UNKNOWN"}, {"user_id": 0}, {"page": 0}, {"page_size": 0}, {"page_size": 101}],
)
def test_invalid_order_query(client, params):
    response = client.get("/api/v1/orders", params={"user_id": 8, **params})
    assert response.status_code == 422
    assert response.json()["code"] == "VALIDATION_ERROR"
