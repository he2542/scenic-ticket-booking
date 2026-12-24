from datetime import datetime

from pydantic import BaseModel, Field


class BookingCreateRequest(BaseModel):
    request_id: str = Field(min_length=1, max_length=64)
    user_id: int = Field(gt=0)
    session_id: int = Field(gt=0)
    quantity: int = Field(default=1, ge=1, le=20)


class OrderResponse(BaseModel):
    order_no: str
    request_id: str
    user_id: int
    spot_id: int
    session_id: int
    quantity: int
    amount_cents: int
    status: str
    expire_at: datetime
    paid_at: datetime | None
    closed_at: datetime | None
    created_at: datetime


class OrderListResponse(BaseModel):
    items: list[OrderResponse]
    total: int
    page: int
    page_size: int
