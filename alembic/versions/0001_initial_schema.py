"""创建景区、预约场次、订单和用户场次配额表。"""

import sqlalchemy as sa
from sqlalchemy.dialects import mysql

from alembic import op

revision = "0001_initial_schema"
down_revision = None
branch_labels = None
depends_on = None


def created_at() -> sa.Column:
    return sa.Column(
        "created_at",
        mysql.DATETIME(fsp=3),
        nullable=False,
        server_default=sa.text("CURRENT_TIMESTAMP(3)"),
    )


def updated_at() -> sa.Column:
    return sa.Column(
        "updated_at",
        mysql.DATETIME(fsp=3),
        nullable=False,
        server_default=sa.text("CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3)"),
    )


def upgrade() -> None:
    op.create_table(
        "scenic_spot",
        sa.Column("id", sa.BigInteger(), primary_key=True, autoincrement=True),
        sa.Column("code", sa.String(64), nullable=False),
        sa.Column("name", sa.String(120), nullable=False),
        sa.Column("status", sa.SmallInteger(), nullable=False, server_default="1"),
        created_at(),
        sa.UniqueConstraint("code", name="uk_scenic_spot_code"),
    )
    op.create_table(
        "ticket_session",
        sa.Column("id", sa.BigInteger(), primary_key=True, autoincrement=True),
        sa.Column("spot_id", sa.BigInteger(), sa.ForeignKey("scenic_spot.id"), nullable=False),
        sa.Column("session_date", sa.Date(), nullable=False),
        sa.Column("time_slot", sa.String(32), nullable=False),
        sa.Column("ticket_name", sa.String(120), nullable=False),
        sa.Column("price_cents", sa.Integer(), nullable=False),
        sa.Column("total_stock", sa.Integer(), nullable=False),
        sa.Column("available_stock", sa.Integer(), nullable=False),
        sa.Column("per_user_limit", sa.Integer(), nullable=False, server_default="1"),
        sa.Column("sale_start_at", mysql.DATETIME(fsp=3), nullable=False),
        sa.Column("sale_end_at", mysql.DATETIME(fsp=3), nullable=False),
        sa.Column("status", sa.SmallInteger(), nullable=False, server_default="1"),
        created_at(),
        updated_at(),
        sa.UniqueConstraint("spot_id", "session_date", "time_slot", name="uk_ticket_session_slot"),
        sa.CheckConstraint("available_stock >= 0", name="ck_ticket_session_available_stock"),
        sa.CheckConstraint("total_stock >= 0", name="ck_ticket_session_total_stock"),
        sa.CheckConstraint("per_user_limit >= 1", name="ck_ticket_session_per_user_limit"),
    )
    op.create_table(
        "booking_order",
        sa.Column("id", sa.BigInteger(), primary_key=True, autoincrement=True),
        sa.Column("order_no", sa.String(32), nullable=False),
        sa.Column("request_id", sa.String(64), nullable=False),
        sa.Column("user_id", sa.BigInteger(), nullable=False),
        sa.Column("spot_id", sa.BigInteger(), nullable=False),
        sa.Column(
            "session_id", sa.BigInteger(), sa.ForeignKey("ticket_session.id"), nullable=False
        ),
        sa.Column("quantity", sa.Integer(), nullable=False),
        sa.Column("amount_cents", sa.Integer(), nullable=False),
        sa.Column("status", sa.SmallInteger(), nullable=False, server_default="0"),
        sa.Column("expire_at", mysql.DATETIME(fsp=3), nullable=False),
        sa.Column("paid_at", mysql.DATETIME(fsp=3), nullable=True),
        sa.Column("closed_at", mysql.DATETIME(fsp=3), nullable=True),
        created_at(),
        updated_at(),
        sa.UniqueConstraint("order_no", name="uk_booking_order_order_no"),
        sa.UniqueConstraint("request_id", name="uk_booking_order_request_id"),
    )
    op.create_index("idx_booking_order_user_id", "booking_order", ["user_id"])
    op.create_index("idx_booking_order_status_expire", "booking_order", ["status", "expire_at"])
    op.create_table(
        "user_session_quota",
        sa.Column("id", sa.BigInteger(), primary_key=True, autoincrement=True),
        sa.Column("user_id", sa.BigInteger(), nullable=False),
        sa.Column(
            "session_id", sa.BigInteger(), sa.ForeignKey("ticket_session.id"), nullable=False
        ),
        sa.Column("booked_qty", sa.Integer(), nullable=False, server_default="0"),
        updated_at(),
        sa.UniqueConstraint("user_id", "session_id", name="uk_user_session_quota_user_session"),
        sa.CheckConstraint("booked_qty >= 0", name="ck_user_session_quota_booked_qty"),
    )


def downgrade() -> None:
    op.drop_table("user_session_quota")
    op.drop_table("booking_order")
    op.drop_table("ticket_session")
    op.drop_table("scenic_spot")
