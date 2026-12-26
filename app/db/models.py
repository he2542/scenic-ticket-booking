from datetime import date, datetime

from sqlalchemy import (
    BigInteger,
    CheckConstraint,
    Date,
    ForeignKey,
    Index,
    Integer,
    SmallInteger,
    String,
    UniqueConstraint,
    text,
)
from sqlalchemy.dialects import mysql
from sqlalchemy.orm import Mapped, mapped_column

from app.db.base import DATETIME_MS, Base

_CREATED = text("CURRENT_TIMESTAMP(3)")
_UPDATED = text("CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3)")


class ScenicSpot(Base):
    __tablename__ = "scenic_spot"
    __table_args__ = (UniqueConstraint("code", name="uk_scenic_spot_code"),)

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    code: Mapped[str] = mapped_column(String(64))
    name: Mapped[str] = mapped_column(String(120))
    status: Mapped[int] = mapped_column(SmallInteger, default=1, server_default="1")
    created_at: Mapped[datetime] = mapped_column(DATETIME_MS, server_default=_CREATED)


class TicketSession(Base):
    __tablename__ = "ticket_session"
    __table_args__ = (
        UniqueConstraint("spot_id", "session_date", "time_slot", name="uk_ticket_session_slot"),
        CheckConstraint("available_stock >= 0", name="ck_ticket_session_available_stock"),
        CheckConstraint(
            "available_stock <= total_stock", name="ck_ticket_session_available_le_total"
        ),
        CheckConstraint("total_stock >= 0", name="ck_ticket_session_total_stock"),
        CheckConstraint("per_user_limit >= 1", name="ck_ticket_session_per_user_limit"),
    )

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    spot_id: Mapped[int] = mapped_column(BigInteger, ForeignKey("scenic_spot.id"))
    session_date: Mapped[date] = mapped_column(Date)
    time_slot: Mapped[str] = mapped_column(String(32))
    ticket_name: Mapped[str] = mapped_column(String(120))
    price_cents: Mapped[int] = mapped_column(Integer)
    total_stock: Mapped[int] = mapped_column(Integer)
    available_stock: Mapped[int] = mapped_column(Integer)
    per_user_limit: Mapped[int] = mapped_column(Integer, default=1, server_default="1")
    sale_start_at: Mapped[datetime] = mapped_column(DATETIME_MS)
    sale_end_at: Mapped[datetime] = mapped_column(DATETIME_MS)
    status: Mapped[int] = mapped_column(SmallInteger, default=1, server_default="1")
    created_at: Mapped[datetime] = mapped_column(DATETIME_MS, server_default=_CREATED)
    updated_at: Mapped[datetime] = mapped_column(DATETIME_MS, server_default=_UPDATED)


class BookingOrder(Base):
    __tablename__ = "booking_order"
    __table_args__ = (
        UniqueConstraint("order_no", name="uk_booking_order_order_no"),
        UniqueConstraint("request_id", name="uk_booking_order_request_id"),
        CheckConstraint("quantity > 0", name="ck_booking_order_quantity_positive"),
        CheckConstraint("amount_cents >= 0", name="ck_booking_order_amount_non_negative"),
        CheckConstraint("status IN (0, 1, 2, 3)", name="ck_booking_order_status_valid"),
        Index("idx_booking_order_user_id", "user_id"),
        Index("idx_booking_order_status_expire", "status", "expire_at"),
        Index("idx_booking_order_user_status_id", "user_id", "status", "id"),
        Index("idx_booking_order_session_status_qty", "session_id", "status", "quantity"),
    )

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    order_no: Mapped[str] = mapped_column(
        String(32).with_variant(mysql.VARCHAR(32, collation="utf8mb4_0900_bin"), "mysql")
    )
    request_id: Mapped[str] = mapped_column(
        String(64).with_variant(mysql.VARCHAR(64, collation="utf8mb4_0900_bin"), "mysql")
    )
    user_id: Mapped[int] = mapped_column(BigInteger)
    spot_id: Mapped[int] = mapped_column(BigInteger)
    session_id: Mapped[int] = mapped_column(BigInteger, ForeignKey("ticket_session.id"))
    quantity: Mapped[int] = mapped_column(Integer)
    amount_cents: Mapped[int] = mapped_column(Integer)
    status: Mapped[int] = mapped_column(SmallInteger, default=0, server_default="0")
    expire_at: Mapped[datetime] = mapped_column(DATETIME_MS)
    paid_at: Mapped[datetime | None] = mapped_column(DATETIME_MS)
    closed_at: Mapped[datetime | None] = mapped_column(DATETIME_MS)
    created_at: Mapped[datetime] = mapped_column(DATETIME_MS, server_default=_CREATED)
    updated_at: Mapped[datetime] = mapped_column(DATETIME_MS, server_default=_UPDATED)


class UserSessionQuota(Base):
    __tablename__ = "user_session_quota"
    __table_args__ = (
        UniqueConstraint("user_id", "session_id", name="uk_user_session_quota_user_session"),
        CheckConstraint("booked_qty >= 0", name="ck_user_session_quota_booked_qty"),
    )

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    user_id: Mapped[int] = mapped_column(BigInteger)
    session_id: Mapped[int] = mapped_column(BigInteger, ForeignKey("ticket_session.id"))
    booked_qty: Mapped[int] = mapped_column(Integer, default=0, server_default="0")
    updated_at: Mapped[datetime] = mapped_column(DATETIME_MS, server_default=_UPDATED)
