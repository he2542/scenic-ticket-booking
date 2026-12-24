"""区分订单号与幂等键的大小写，并约束库存和订单字段。"""

from sqlalchemy.dialects import mysql

from alembic import op

revision = "0002_hardening_constraints"
down_revision = "0001_initial_schema"
branch_labels = None
depends_on = None

_CHECKS = (
    ("ck_ticket_session_available_le_total", "ticket_session", "available_stock <= total_stock"),
    ("ck_booking_order_quantity_positive", "booking_order", "quantity > 0"),
    ("ck_booking_order_amount_non_negative", "booking_order", "amount_cents >= 0"),
    ("ck_booking_order_status_valid", "booking_order", "status IN (0, 1, 2, 3)"),
)


def _alter_keys(old: str, new: str) -> None:
    for column, length in (("order_no", 32), ("request_id", 64)):
        op.alter_column(
            "booking_order",
            column,
            existing_type=mysql.VARCHAR(length, collation=old),
            type_=mysql.VARCHAR(length, collation=new),
            existing_nullable=False,
        )


def upgrade() -> None:
    _alter_keys("utf8mb4_0900_ai_ci", "utf8mb4_0900_bin")
    for name, table, condition in _CHECKS:
        op.create_check_constraint(name, table, condition)


def downgrade() -> None:
    for name, table, _ in reversed(_CHECKS):
        op.drop_constraint(name, table, type_="check")
    _alter_keys("utf8mb4_0900_bin", "utf8mb4_0900_ai_ci")
