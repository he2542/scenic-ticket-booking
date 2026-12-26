from dataclasses import dataclass
from datetime import date, datetime

from sqlalchemy import select

from app.db.models import ScenicSpot, TicketSession, UserSessionQuota
from app.repositories.database import DatabaseGateway


@dataclass(frozen=True)
class TicketSessionRecord:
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


class SessionRepository:
    def __init__(self, gateway: DatabaseGateway):
        self.gateway = gateway

    async def get_session_quotas(self, session_id: int) -> dict[int, int]:
        stmt = select(UserSessionQuota.user_id, UserSessionQuota.booked_qty).where(
            UserSessionQuota.session_id == session_id,
            UserSessionQuota.booked_qty > 0,
        )
        async with self.gateway.session() as session:
            return {uid: qty for uid, qty in await session.execute(stmt)}

    async def get_session_with_spot(self, session_id: int) -> TicketSessionRecord | None:
        stmt = (
            select(
                TicketSession.id.label("session_id"),
                TicketSession.spot_id,
                ScenicSpot.code.label("spot_code"),
                ScenicSpot.name.label("spot_name"),
                TicketSession.session_date,
                TicketSession.time_slot,
                TicketSession.ticket_name,
                TicketSession.price_cents,
                TicketSession.total_stock,
                TicketSession.available_stock,
                TicketSession.per_user_limit,
                TicketSession.sale_start_at,
                TicketSession.sale_end_at,
                TicketSession.status,
            )
            .join(ScenicSpot, TicketSession.spot_id == ScenicSpot.id)
            .where(TicketSession.id == session_id)
        )
        async with self.gateway.session() as session:
            row = (await session.execute(stmt)).mappings().one_or_none()
        return TicketSessionRecord(**row) if row is not None else None
