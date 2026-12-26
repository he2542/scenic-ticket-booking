from datetime import date, datetime

from pydantic import BaseModel


class TicketSessionResponse(BaseModel):
    session_id: int
    spot_id: int
    spot_code: str
    spot_name: str
    session_date: date
    time_slot: str
    ticket_name: str
    price_cents: int
    total_stock: int
    available_stock: int
    per_user_limit: int
    sale_start_at: datetime
    sale_end_at: datetime
    status: int


class CacheMetricsResponse(BaseModel):
    mode: str
    requests: int
    local_hits: int
    redis_hits: int
    null_hits: int
    db_fetches: int
    singleflight_coalesced: int
    cache_hit_rate: float
