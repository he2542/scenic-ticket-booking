from datetime import datetime

from pydantic import BaseModel, Field, field_validator


class BookingCreateRequest(BaseModel):
    request_id: str = Field(min_length=1, max_length=64)
    user_id: int = Field(gt=0)
    session_id: int = Field(gt=0)
    quantity: int = Field(default=1, ge=1, le=20)

    @field_validator("request_id")
    @classmethod
    def validate_request_id(cls, value: str) -> str:
        if value != value.strip():
            raise ValueError("幂等键不得为纯空白或含首尾空白")
        return value


class BookingAcceptedResponse(BaseModel):
    order_no: str
    request_id: str
    user_id: int
    session_id: int
    quantity: int
    status: str = "QUEUED"


class StreamStatsResponse(BaseModel):
    stream_len: int
    pending_count: int
    dlq_len: int
    lag: int = 0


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


class OrderCursorListResponse(BaseModel):
    items: list[OrderResponse]
    limit: int
    next_cursor_id: int | None
    has_more: bool
